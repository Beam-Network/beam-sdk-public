//! How the client reaches the agent: its Unix socket, or its loopback app listener.
//!
//! One connection per call: a change is never sent on a connection the agent already closed.
//! No proxy is ever used: the app token stays on the loopback.

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;

use bytes::Bytes;
use http_body_util::Full;
use hyper::client::conn::http1::SendRequest;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::task::JoinHandle;

use super::error::AgentApiError;

/// The environment variable that names the agent's socket.
pub const AGENT_SOCKET_ENV: &str = "BEAM_AGENT_SOCKET";

/// The `Host` the client sends over the agent's socket.
#[cfg(unix)]
const SOCKET_HOST: &str = "beam-agent";

/// The agent socket the Beam CLI uses: `BEAM_AGENT_SOCKET`, or `~/.beam/agent.sock`.
///
/// Without `BEAM_AGENT_SOCKET`, the socket is in the user's home directory (`HOME`, else the
/// account's home on Unix; `USERPROFILE` on Windows). When no home directory is known, this is
/// `LocalAgentUnavailable`: name the socket with `BEAM_AGENT_SOCKET` or `socket_path`.
pub fn default_socket_path() -> Result<PathBuf, AgentApiError> {
    #[allow(deprecated)] // `home_dir` carries a deprecation on older toolchains.
    let home = std::env::home_dir();
    socket_path_from(std::env::var(AGENT_SOCKET_ENV).ok(), home)
}

/// The agent's socket from `BEAM_AGENT_SOCKET` (`configured`) and the home directory.
fn socket_path_from(
    configured: Option<String>,
    home: Option<PathBuf>,
) -> Result<PathBuf, AgentApiError> {
    if let Some(configured) = configured {
        let configured = configured.trim();
        if !configured.is_empty() {
            return Ok(PathBuf::from(configured));
        }
    }
    match home.filter(|home| !home.as_os_str().is_empty()) {
        Some(home) => Ok(home.join(".beam").join("agent.sock")),
        None => Err(AgentApiError::LocalAgentUnavailable {
            address: "~/.beam/agent.sock".to_string(),
            message: format!(
                "No home directory is known here, so the agent's socket cannot be found: set {AGENT_SOCKET_ENV} or socket_path to the agent's socket."
            ),
        }),
    }
}

/// Whether `host` is a loopback host: 127.0.0.0/8, `::1` (also as an IPv4-mapped address) or
/// `localhost`.
///
/// Brackets are accepted only as the enclosing pair of an IPv6 literal (`[::1]`).
pub fn is_loopback_host(host: &str) -> bool {
    if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
    {
        return literal
            .parse::<Ipv6Addr>()
            .is_ok_and(|address| is_loopback_address(IpAddr::V6(address)));
    }
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(is_loopback_address)
}

fn is_loopback_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback(),
        IpAddr::V6(address) => match address.to_ipv4_mapped() {
            Some(mapped) => mapped.is_loopback(),
            None => address.is_loopback(),
        },
    }
}

/// The origin of the agent's app listener: plain `http` on a loopback host, nothing else.
///
/// The listener has no TLS: an app token sent anywhere else could be read on the way.
pub fn loopback_url(url: &str) -> Result<String, AgentApiError> {
    Ok(LoopbackOrigin::parse(url)?.url)
}

/// A checked app listener origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LoopbackOrigin {
    /// `http://host[:port]`.
    pub(crate) url: String,
    /// The host, without brackets, lowercase.
    pub(crate) host: String,
    /// The port (80 when the URL names none).
    pub(crate) port: u16,
    /// `host[:port]`, as sent in `Host`.
    pub(crate) authority: String,
}

impl LoopbackOrigin {
    pub(crate) fn parse(url: &str) -> Result<Self, AgentApiError> {
        let invalid = |message: &str| AgentApiError::InvalidArgument(message.to_string());
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| invalid("The app listener is plain http on a loopback host."))?;
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(invalid(
                "The app listener is plain http on a loopback host.",
            ));
        }
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        if authority.contains('@') {
            return Err(invalid(
                "The app listener URL carries no credentials: pass app_token.",
            ));
        }
        if !tail.is_empty() && tail != "/" {
            return Err(invalid(
                "The app listener URL is an origin, such as http://127.0.0.1:8640.",
            ));
        }
        let not_loopback =
            || invalid("The app listener must be on a loopback host (127.0.0.1, ::1, localhost).");
        // Brackets enclose an IPv6 literal, and appear nowhere else.
        let (literal, host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
            let (host, after) = bracketed.split_once(']').ok_or_else(not_loopback)?;
            let port = match after {
                "" => None,
                _ => Some(
                    after
                        .strip_prefix(':')
                        .ok_or_else(|| invalid("The app listener URL has an invalid port."))?,
                ),
            };
            (&authority[..host.len() + 2], host, port)
        } else {
            match authority.split_once(':') {
                Some((host, port)) => (host, host, Some(port)),
                None => (authority, authority, None),
            }
        };
        if host.is_empty() || host.contains(['[', ']']) || !is_loopback_host(literal) {
            return Err(not_loopback());
        }
        let host = host.to_ascii_lowercase();
        let port = match port {
            None | Some("") => None,
            Some(digits) if digits.bytes().all(|byte| byte.is_ascii_digit()) => Some(
                digits
                    .parse::<u16>()
                    .map_err(|_| invalid("The app listener URL has an invalid port."))?,
            ),
            Some(_) => return Err(invalid("The app listener URL has an invalid port.")),
        };
        let netloc = if host.contains(':') {
            format!("[{host}]")
        } else {
            host.clone()
        };
        let authority = match port {
            Some(port) if port != 0 => format!("{netloc}:{port}"),
            _ => netloc,
        };
        Ok(LoopbackOrigin {
            url: format!("http://{authority}"),
            host,
            port: port.filter(|port| *port != 0).unwrap_or(80),
            authority,
        })
    }
}

/// A byte stream to the agent.
pub(crate) trait Socket: AsyncRead + AsyncWrite + Send + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Socket for T {}

/// Where the agent listens.
#[derive(Debug, Clone)]
pub(crate) enum Transport {
    /// The agent's Unix socket.
    #[cfg(unix)]
    Unix(PathBuf),
    /// The agent's loopback app listener (with an app token).
    Loopback(LoopbackOrigin),
}

impl Transport {
    /// The socket path, or the listener's URL.
    pub(crate) fn address(&self) -> String {
        match self {
            #[cfg(unix)]
            Transport::Unix(path) => path.display().to_string(),
            Transport::Loopback(origin) => origin.url.clone(),
        }
    }

    pub(crate) fn host(&self) -> &str {
        match self {
            #[cfg(unix)]
            Transport::Unix(_) => SOCKET_HOST,
            Transport::Loopback(origin) => &origin.authority,
        }
    }

    /// A fresh connection to the agent.
    pub(crate) async fn connect(&self) -> Result<Box<dyn Socket>, AgentApiError> {
        match self {
            #[cfg(unix)]
            Transport::Unix(path) => match tokio::net::UnixStream::connect(path).await {
                Ok(stream) => Ok(Box::new(stream)),
                Err(error) => Err(socket_unavailable(path, &error)),
            },
            Transport::Loopback(origin) => {
                let addresses = if origin.host == "localhost" {
                    resolved_loopback(origin).await?
                } else {
                    let address: IpAddr = origin.host.parse().map_err(|_| {
                        AgentApiError::InvalidArgument(
                            "The app listener must be on a loopback host (127.0.0.1, ::1, localhost)."
                                .to_string(),
                        )
                    })?;
                    vec![SocketAddr::new(address, origin.port)]
                };
                match tokio::net::TcpStream::connect(&addresses[..]).await {
                    Ok(stream) => {
                        let _ = stream.set_nodelay(true);
                        Ok(Box::new(stream))
                    }
                    Err(_) => Err(unavailable_at(&origin.url)),
                }
            }
        }
    }
}

/// The addresses `localhost` resolves to, all loopback: checked before each call, and the
/// connection goes to these very addresses.
async fn resolved_loopback(origin: &LoopbackOrigin) -> Result<Vec<SocketAddr>, AgentApiError> {
    let addresses: Vec<SocketAddr> = match tokio::net::lookup_host(("localhost", origin.port)).await
    {
        Ok(addresses) => addresses.collect(),
        Err(error) => {
            return Err(AgentApiError::LocalAgentUnavailable {
                address: origin.url.clone(),
                message: format!(
                    "localhost does not resolve here ({error}): put 127.0.0.1 in the URL."
                ),
            })
        }
    };
    checked_loopback(&origin.url, addresses)
}

/// `addresses` when every one is a loopback address.
pub(crate) fn checked_loopback(
    url: &str,
    addresses: Vec<SocketAddr>,
) -> Result<Vec<SocketAddr>, AgentApiError> {
    if addresses.is_empty()
        || !addresses
            .iter()
            .all(|address| is_loopback_host(&address.ip().to_string()))
    {
        return Err(AgentApiError::LocalAgentUnavailable {
            address: url.to_string(),
            message: "localhost resolves to an address outside loopback here: the app token is not sent there. Put 127.0.0.1 in the URL.".to_string(),
        });
    }
    Ok(addresses)
}

/// Why the agent's socket could not be opened: nothing there or nothing listening is an agent
/// to start; anything else names its cause.
#[cfg(unix)]
fn socket_unavailable(path: &std::path::Path, error: &std::io::Error) -> AgentApiError {
    let address = path.display().to_string();
    let message = match error.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
            return unavailable_at(&address)
        }
        std::io::ErrorKind::PermissionDenied => format!(
            "The agent's socket {address} is there, but this user may not open it ({error}): the socket is owner-only. Run as the user who started the agent, or point {AGENT_SOCKET_ENV} at this user's agent socket."
        ),
        _ => format!("The agent's socket {address} cannot be opened: {error}."),
    };
    AgentApiError::LocalAgentUnavailable { address, message }
}

pub(crate) fn unavailable_at(address: &str) -> AgentApiError {
    AgentApiError::LocalAgentUnavailable {
        address: address.to_string(),
        message: format!(
            "No Beam agent answers on {address}: start it (beam agent start), or point BEAM_AGENT_SOCKET at its socket."
        ),
    }
}

/// The connection of one call: its task stops when the answer (or the stream) is dropped.
pub(crate) struct Connection {
    task: JoinHandle<()>,
    pub(crate) sender: SendRequest<Full<Bytes>>,
}

impl Connection {
    pub(crate) fn new(task: JoinHandle<()>, sender: SendRequest<Full<Bytes>>) -> Self {
        Connection { task, sender }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hosts() {
        for host in [
            "127.0.0.1",
            "127.9.8.7",
            "::1",
            "[::1]",
            "localhost",
            "LOCALHOST",
            "::ffff:127.0.0.1",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(is_loopback_host(host), "{host}");
        }
        for host in [
            "10.0.0.5",
            "::ffff:10.0.0.5",
            "agent.example",
            "",
            "0.0.0.0",
            "127.0.0.1]",
            "[127.0.0.1",
            "]localhost[",
            "[localhost]",
            "[127.0.0.1]",
            "[[::1]]",
            "[::1",
            "::1]",
        ] {
            assert!(!is_loopback_host(host), "{host}");
        }
    }

    #[test]
    fn a_loopback_url_is_an_origin() {
        assert_eq!(
            loopback_url("http://127.0.0.1:8640").unwrap(),
            "http://127.0.0.1:8640"
        );
        assert_eq!(
            loopback_url("http://[::1]:8640").unwrap(),
            "http://[::1]:8640"
        );
        assert_eq!(
            loopback_url("http://LOCALHOST:8640/").unwrap(),
            "http://localhost:8640"
        );
        assert_eq!(
            loopback_url("http://127.0.0.1").unwrap(),
            "http://127.0.0.1"
        );
        let origin = LoopbackOrigin::parse("http://[::1]:8640").unwrap();
        assert_eq!((origin.host.as_str(), origin.port), ("::1", 8640));
        assert_eq!(origin.authority, "[::1]:8640");
        for url in [
            "https://127.0.0.1:8640",
            "http://10.0.0.5:8640",
            "http://agent.example:8640",
            "http://user:pass@127.0.0.1:8640",
            "http://127.0.0.1:8640/v1",
            "http://127.0.0.1:8640?x=1",
            "http://127.0.0.1:8640#top",
            "http://127.0.0.1:99999",
            "http://127.0.0.1:80a",
            "127.0.0.1:8640",
            "http://127.0.0.1]:8640",
            "http://]localhost[:8640",
            "http://[localhost]:8640",
            "http://[127.0.0.1]:8640",
            "http://[[::1]]:8640",
            "http://[::1:8640",
            "http://[::1]x:8640",
            "http://::1:8640",
        ] {
            assert!(
                matches!(loopback_url(url), Err(AgentApiError::InvalidArgument(_))),
                "{url}"
            );
        }
        let mapped = LoopbackOrigin::parse("http://[::FFFF:127.0.0.1]:8640").unwrap();
        assert_eq!(mapped.authority, "[::ffff:127.0.0.1]:8640");
    }

    #[test]
    fn the_socket_is_the_configured_one_or_in_the_home_directory() {
        let home = Some(PathBuf::from("/home/ada"));
        assert_eq!(
            socket_path_from(Some(" /run/beam/agent.sock ".to_string()), None).unwrap(),
            PathBuf::from("/run/beam/agent.sock")
        );
        assert_eq!(
            socket_path_from(Some("  ".to_string()), home.clone()).unwrap(),
            PathBuf::from("/home/ada/.beam/agent.sock")
        );
        assert_eq!(
            socket_path_from(None, home).unwrap(),
            PathBuf::from("/home/ada/.beam/agent.sock")
        );
        for home in [None, Some(PathBuf::new())] {
            match socket_path_from(None, home) {
                Err(AgentApiError::LocalAgentUnavailable { message, .. }) => {
                    assert!(message.contains("No home directory"), "{message}");
                    assert!(message.contains(AGENT_SOCKET_ENV), "{message}");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_socket_error_names_its_cause() {
        use std::io::{Error, ErrorKind};
        let path = std::path::Path::new("/run/beam/agent.sock");
        let message = |kind: ErrorKind| match socket_unavailable(path, &Error::from(kind)) {
            AgentApiError::LocalAgentUnavailable { address, message } => {
                assert_eq!(address, "/run/beam/agent.sock");
                message
            }
            other => panic!("{other:?}"),
        };
        for kind in [ErrorKind::NotFound, ErrorKind::ConnectionRefused] {
            assert!(message(kind).starts_with("No Beam agent answers on /run/beam/agent.sock"));
        }
        let denied = message(ErrorKind::PermissionDenied);
        assert!(denied.contains("this user may not open it"), "{denied}");
        assert!(!denied.contains("start it"), "{denied}");
        let other = message(ErrorKind::InvalidInput);
        assert!(
            other.starts_with("The agent's socket /run/beam/agent.sock cannot be opened"),
            "{other}"
        );
    }

    #[test]
    fn localhost_must_resolve_to_loopback_only() {
        let loopback: SocketAddr = "127.0.0.1:8640".parse().unwrap();
        let outside: SocketAddr = "192.0.2.7:8640".parse().unwrap();
        assert!(checked_loopback("http://localhost:8640", vec![loopback]).is_ok());
        for addresses in [vec![], vec![loopback, outside]] {
            let error = checked_loopback("http://localhost:8640", addresses).unwrap_err();
            assert!(error.to_string().contains("outside loopback"), "{error}");
        }
    }
}
