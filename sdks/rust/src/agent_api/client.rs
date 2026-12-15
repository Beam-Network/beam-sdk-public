//! The client of the Beam Agent API: the local Beam agent's versioned HTTP API.
//!
//! Every method returns an [`AgentCall`]: a request built and checked, sent when awaited.
//! `.timeout(...)` bounds that one call, `.idempotency_key(...)` names the key of a change.

use std::collections::BTreeSet;
use std::fmt;
use std::future::{Future, IntoFuture};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use futures_util::Stream;
use http::header::{HeaderName, HeaderValue};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};

use super::error::{self, AgentApiError};
use super::generated::models;
use super::generated::operations::{
    agent_api_operation, AgentApiOperation, Stability, AGENT_API_VERSION,
};
use super::requests::{
    list_filter, selection, DeleteStateKeyQuery, EventInboxQuery, EventStreamQuery, HistoryQuery,
    IncomingQuery, ListenQuery, Message, Since, WhisperHistoryQuery, WhisperListenQuery,
};
use super::stream::{AgentStream, LineParser, ObjectDownload, RoomStream};
use super::transport::{default_socket_path, Connection, LoopbackOrigin, Transport};
use super::wire;

/// How long a call waits for the agent's answer by default.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);
/// The protocol a room stream or a port connection switches to (`Upgrade`).
pub const ROOM_STREAM_PROTOCOL: &str = "beam-room-stream/1";

const NDJSON: &str = "application/x-ndjson";
const JSON: &str = "application/json";
const MAX_ANSWER_BYTES: usize = 64 << 20;
const MAX_REQUEST_BYTES: usize = 1 << 20;
const MAX_IDEMPOTENCY_KEY_BYTES: usize = 255;
/// A call's own deadline when `timeout_ms` is left out.
const RPC_DEFAULT_WAIT: Duration = Duration::from_secs(30);
/// How long a state write waits for its outcome when `wait_ms` is left out.
const STATE_DEFAULT_WAIT: Duration = Duration::from_secs(30);
/// How long a long poll for incoming requests, or a stream accept, waits by default.
const LONG_POLL_DEFAULT_WAIT: Duration = Duration::from_secs(30);
/// The longest inbox long poll.
const MAX_INBOX_WAIT: Duration = Duration::from_secs(86_400);

type Result<T> = std::result::Result<T, AgentApiError>;
type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How to reach the agent, and the client's defaults.
///
/// The default reaches the agent's socket (`BEAM_AGENT_SOCKET`, else `~/.beam/agent.sock`)
/// with a 120 s timeout.
#[derive(Clone)]
pub struct BeamLocalAgentClientOptions {
    /// The agent's socket.
    pub socket_path: Option<PathBuf>,
    /// The agent's loopback app listener (`http://127.0.0.1:8640`), with `app_token`, instead
    /// of the socket. Only plain `http` on a loopback host is accepted: the token never leaves
    /// the machine.
    pub url: Option<String>,
    /// An app token the agent issued, for `url`.
    pub app_token: Option<String>,
    /// `name/version` sent as `Beam-Client`, for the agent's logs.
    pub client_name: Option<String>,
    /// How long a call waits for its answer; None waits without limit. A stream's or a
    /// download's timeout bounds only the wait for it to open.
    pub timeout: Option<Duration>,
}

impl Default for BeamLocalAgentClientOptions {
    fn default() -> Self {
        BeamLocalAgentClientOptions {
            socket_path: None,
            url: None,
            app_token: None,
            client_name: None,
            timeout: Some(DEFAULT_TIMEOUT),
        }
    }
}

impl fmt::Debug for BeamLocalAgentClientOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BeamLocalAgentClientOptions")
            .field("socket_path", &self.socket_path)
            .field("url", &self.url)
            .field("app_token", &self.app_token.as_ref().map(|_| "<redacted>"))
            .field("client_name", &self.client_name)
            .field("timeout", &self.timeout)
            .finish()
    }
}

#[derive(Debug, Clone)]
enum Capabilities {
    /// Not read yet, or no longer trusted (a 501 or 503 answer).
    Unknown,
    /// What the agent's status listed.
    Known(BTreeSet<String>),
    /// An app token without `status:read` cannot read them: the agent decides.
    Unreadable,
}

/// The client of the local Beam agent's Agent API (local API 14).
///
/// It reaches the agent over its Unix socket (`~/.beam/agent.sock`, or `BEAM_AGENT_SOCKET`),
/// or with an app token over the agent's loopback app listener. Every operation of the
/// contract (`specs/agent-api/openapi.json`) has one method, named after its `operationId` in
/// snake case. Each call opens its own connection, so the client holds nothing to close.
/// Windows named pipes are not supported: on Windows, use the app listener.
#[derive(Clone)]
pub struct BeamLocalAgentClient {
    transport: Transport,
    client_name: Option<String>,
    app_token: Option<String>,
    timeout: Option<Duration>,
    capabilities: Arc<Mutex<Capabilities>>,
}

impl fmt::Debug for BeamLocalAgentClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "BeamLocalAgentClient({:?})",
            self.transport.address()
        )
    }
}

impl BeamLocalAgentClient {
    /// A client of the agent's socket: `BEAM_AGENT_SOCKET`, or `~/.beam/agent.sock`.
    pub fn new() -> Result<Self> {
        Self::with_options(BeamLocalAgentClientOptions::default())
    }

    /// A client of the agent socket at `path`.
    pub fn with_socket(path: impl Into<PathBuf>) -> Result<Self> {
        Self::with_options(BeamLocalAgentClientOptions {
            socket_path: Some(path.into()),
            ..Default::default()
        })
    }

    /// A client of the agent's loopback app listener with an app token.
    pub fn with_app_token(url: impl Into<String>, app_token: impl Into<String>) -> Result<Self> {
        Self::with_options(BeamLocalAgentClientOptions {
            url: Some(url.into()),
            app_token: Some(app_token.into()),
            ..Default::default()
        })
    }

    /// A client with every option.
    pub fn with_options(options: BeamLocalAgentClientOptions) -> Result<Self> {
        if let Some(name) = &options.client_name {
            if !valid_client_name(name) {
                return Err(invalid(
                    "client_name is name/version, such as acme-notes/1.4.2.",
                ));
            }
        }
        if options.timeout == Some(Duration::ZERO) {
            return Err(invalid("timeout is a duration above 0."));
        }
        let (transport, app_token) = if options.url.is_some() || options.app_token.is_some() {
            let (Some(url), Some(token)) = (&options.url, &options.app_token) else {
                return Err(invalid("The app listener needs both url and app_token."));
            };
            if options.socket_path.is_some() {
                return Err(invalid("Give socket_path, or url and app_token, not both."));
            }
            let origin = LoopbackOrigin::parse(url)?;
            if token.is_empty() || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                return Err(invalid(
                    "app_token is the token the agent returned, as it is.",
                ));
            }
            (Transport::Loopback(origin), Some(token.clone()))
        } else {
            let path = match options.socket_path.clone() {
                Some(path) => path,
                None => default_socket_path()?,
            };
            (socket_transport(path)?, None)
        };
        Ok(BeamLocalAgentClient {
            transport,
            client_name: options.client_name,
            app_token,
            timeout: options.timeout,
            capabilities: Arc::new(Mutex::new(Capabilities::Unknown)),
        })
    }

    /// The agent's socket, when the client reaches it there.
    pub fn socket_path(&self) -> Option<&Path> {
        match &self.transport {
            #[cfg(unix)]
            Transport::Unix(path) => Some(path),
            Transport::Loopback(_) => None,
        }
    }

    /// The app listener's origin, when the client reaches it there.
    pub fn url(&self) -> Option<&str> {
        match &self.transport {
            #[cfg(unix)]
            Transport::Unix(_) => None,
            Transport::Loopback(origin) => Some(&origin.url),
        }
    }

    /// A fresh `Idempotency-Key`: keep it with a change to send the same change again.
    pub fn new_idempotency_key() -> String {
        uuid::Uuid::new_v4().to_string()
    }

    // -----------------------------------------------------------------------------------------
    // Status and capabilities
    // -----------------------------------------------------------------------------------------

    /// The agent's readiness, versions and the capabilities it serves now.
    ///
    /// `GET /v1/status` (`getStatus`): stable. The client remembers the capabilities.
    pub fn get_status(&self) -> AgentCall<'_, models::Status> {
        let mut call = self.operation("getStatus").json();
        call.inspect = Some(remember_status);
        call
    }

    /// The capabilities the agent serves, read once (`refresh` reads them again).
    pub async fn capabilities(&self, refresh: bool) -> Result<Vec<String>> {
        if refresh || !matches!(*self.cache(), Capabilities::Known(_)) {
            self.get_status().await?;
        }
        Ok(match &*self.cache() {
            Capabilities::Known(set) => set.iter().cloned().collect(),
            _ => Vec::new(),
        })
    }

    /// Whether the agent serves `capability` (read once). An app token without `status:read`
    /// fails with [`AgentApiError::PermissionDenied`].
    pub async fn has_capability(&self, capability: &str) -> Result<bool> {
        Ok(self
            .capabilities(false)
            .await?
            .iter()
            .any(|served| served == capability))
    }

    // -----------------------------------------------------------------------------------------
    // Messages
    // -----------------------------------------------------------------------------------------

    /// Publishes one message: text as it is, bytes in base64 (the agent reads requests of at
    /// most 1 MiB).
    ///
    /// A live-only message nobody was known to receive fails with `delivery_unconfirmed`
    /// ([`AgentApiError::Conflict`]); a channel still setting up its keys with
    /// `channel_rekeying` ([`AgentApiError::Unavailable`], retryable: publish again with the
    /// same key). [`Message`] sets the envelope v2 fields.
    pub fn publish(
        &self,
        room_id: &str,
        channel_id: &str,
        message: impl Into<Message>,
    ) -> AgentCall<'_, models::PublishResult> {
        let prepared = self
            .operation("publishMessage")
            .path("room_id", room_id)
            .path("channel_id", channel_id);
        match message.into().into_request() {
            Ok(request) => prepared
                .check(request.check_exactly_one())
                .body(&request)
                .json(),
            Err(message) => prepared.check(Err(message)).json(),
        }
    }

    /// Listens to a message channel: one [`models::MessageDelivery`] per message.
    ///
    /// With `history` (or `since`: a publication ID, or a time), the kept messages come first,
    /// then the live ones. `retention: ReceiverLocal` makes the agent keep what it receives
    /// (the channel must allow it). `since_seq`: on a `total` ordering channel, replays the
    /// coordinator log after this channel sequence, in order, before live messages.
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/listen` (`listenMessages`): stable,
    /// capability `btr.message.listen`. The timeout bounds the wait for the stream to open.
    pub fn listen_messages(
        &self,
        room_id: &str,
        channel_id: &str,
        query: &ListenQuery,
    ) -> AgentCall<'_, AgentStream<models::MessageDelivery>> {
        let mut prepared = self
            .operation("listenMessages")
            .path("room_id", room_id)
            .path("channel_id", channel_id);
        match &query.retention {
            Some(retention) => match selection(*retention, query.persistence_backend.as_deref()) {
                Ok((mode, backend)) => {
                    prepared = prepared
                        .query("retention", Some(mode.as_str()))
                        .query("persistence_backend", backend.as_deref());
                }
                Err(message) => prepared = prepared.check(Err(message)),
            },
            None => {
                if query.persistence_backend.is_some() {
                    prepared = prepared.check(Err(
                        "Live-only retention takes no persistence backend.".to_string(),
                    ));
                }
            }
        }
        prepared
            .query("history", query.history)
            .since(query.since.as_ref())
            .query("since_seq", query.since_seq)
            .query("relay_id", query.relay_id.as_deref())
            .query("standby_relay_id", query.standby_relay_id.as_deref())
            .query("replace_primary", query.replace_primary)
            .stream()
    }

    /// [`listen_messages`](Self::listen_messages).
    pub fn listen(
        &self,
        room_id: &str,
        channel_id: &str,
        query: &ListenQuery,
    ) -> AgentCall<'_, AgentStream<models::MessageDelivery>> {
        self.listen_messages(room_id, channel_id, query)
    }

    /// One page of the messages this agent kept, oldest first (`since`: a publication ID or a
    /// time; `since_seq`, on a `total` ordering channel, a channel sequence). Follow
    /// `next_since` while `has_more`, or use [`history_pages`](Self::history_pages).
    ///
    /// `GET /v1/rooms/{room_id}/channels/{channel_id}/history` (`getChannelHistory`): stable,
    /// capability `btr.message.history`.
    pub fn get_channel_history(
        &self,
        room_id: &str,
        channel_id: &str,
        query: &HistoryQuery,
    ) -> AgentCall<'_, models::HistoryResponse> {
        self.operation("getChannelHistory")
            .path("room_id", room_id)
            .path("channel_id", channel_id)
            .since(query.since.as_ref())
            .query("since_seq", query.since_seq)
            .query("limit", query.limit)
            .json()
    }

    /// [`get_channel_history`](Self::get_channel_history).
    pub fn history(
        &self,
        room_id: &str,
        channel_id: &str,
        query: &HistoryQuery,
    ) -> AgentCall<'_, models::HistoryResponse> {
        self.get_channel_history(room_id, channel_id, query)
    }

    /// Every kept message after `since`, page after page (`limit` messages a page).
    pub fn history_pages(
        &self,
        room_id: &str,
        channel_id: &str,
        since: Option<Since>,
        limit: Option<i64>,
    ) -> impl Stream<Item = Result<models::HistoryMessageDelivery>> + Send + '_ {
        struct Pages {
            room_id: String,
            channel_id: String,
            cursor: Option<Since>,
            limit: Option<i64>,
            buffered: std::collections::VecDeque<models::HistoryMessageDelivery>,
            done: bool,
        }
        let pages = Pages {
            room_id: room_id.to_string(),
            channel_id: channel_id.to_string(),
            cursor: since,
            limit,
            buffered: Default::default(),
            done: false,
        };
        futures_util::stream::unfold(pages, move |mut pages| async move {
            loop {
                if let Some(message) = pages.buffered.pop_front() {
                    return Some((Ok(message), pages));
                }
                if pages.done {
                    return None;
                }
                let query = HistoryQuery {
                    since: pages.cursor.clone(),
                    since_seq: None,
                    limit: pages.limit,
                };
                let page = match self
                    .get_channel_history(&pages.room_id, &pages.channel_id, &query)
                    .await
                {
                    Ok(page) => page,
                    Err(error) => {
                        pages.done = true;
                        return Some((Err(error), pages));
                    }
                };
                pages.buffered.extend(page.messages);
                let cursor = pages
                    .cursor
                    .as_ref()
                    .and_then(|since| since.query_text().ok());
                match page.next_since {
                    Some(next)
                        if page.has_more && !next.is_empty() && Some(&next) != cursor.as_ref() =>
                    {
                        pages.cursor = Some(Since::Cursor(next));
                    }
                    _ => pages.done = true,
                }
            }
        })
    }

    // -----------------------------------------------------------------------------------------
    // Whispers
    // -----------------------------------------------------------------------------------------

    /// A private message to one member, over the pair channel of the two members: text, bytes
    /// (in base64) or the contract's request.
    ///
    /// `POST /v1/rooms/{room_id}/whispers/{member_id}` (`whisper`): stable, capability
    /// `btr.message.whisper`; a change under an `Idempotency-Key` (fresh unless the call names
    /// one).
    pub fn whisper(
        &self,
        room_id: &str,
        member_id: &str,
        message: impl Into<models::WhisperRequest>,
    ) -> AgentCall<'_, models::WhisperResult> {
        let request = message.into();
        let empty = match (&request.text, &request.payload_base64) {
            (Some(text), _) if text.is_empty() => Some("A message needs at least one character."),
            (_, Some(payload)) if payload.is_empty() => Some("A message needs at least one byte."),
            _ => None,
        };
        self.operation("whisper")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .check(request.check_exactly_one())
            .check(empty.map_or(Ok(()), |message| Err(message.to_string())))
            .body(&request)
            .json()
    }

    /// Listens to the whispers addressed to this member, on every pair channel of the room
    /// (`member_id` keeps one sender's). `since` is a time, not a publication ID.
    ///
    /// `GET /v1/rooms/{room_id}/whispers/listen` (`listenWhispers`): stable, capability
    /// `btr.message.whisper`. The timeout bounds the wait for the stream to open.
    pub fn listen_whispers(
        &self,
        room_id: &str,
        query: &WhisperListenQuery,
    ) -> AgentCall<'_, AgentStream<models::WhisperMessage>> {
        self.operation("listenWhispers")
            .path("room_id", room_id)
            .query("member_id", query.member_id.as_deref())
            .query("history", query.history)
            .since(query.since.as_ref())
            .stream()
    }

    /// The whispers this agent kept in the room (`since`: a whisper event ID, a time, or a
    /// duration ago such as `15m`).
    ///
    /// `GET /v1/rooms/{room_id}/whispers/history` (`listWhisperHistory`): experimental, served
    /// while the agent lists `btr.whisper.history`, which the client checks first.
    pub fn list_whisper_history(
        &self,
        room_id: &str,
        query: &WhisperHistoryQuery,
    ) -> AgentCall<'_, models::WhisperHistoryResponse> {
        self.operation("listWhisperHistory")
            .path("room_id", room_id)
            .since(query.since.as_ref())
            .query("limit", query.limit)
            .json()
    }

    // -----------------------------------------------------------------------------------------
    // Events and inbox consumers
    // -----------------------------------------------------------------------------------------

    /// One stream of the events of this agent's rooms (messages, whispers, members, presence,
    /// channels, retention, rooms closing).
    ///
    /// `since` (an event ID, a time, or a duration ago such as `15m`) replays the kept
    /// messages and whispers first. When the agent drops events for a slow reader, the stream
    /// yields [`AgentApiError::StreamEnded`]: open it again with `since` set to its
    /// [`resume_since`](AgentApiError::resume_since). Delivery is at least once: drop the
    /// events already handled by `event_id`.
    ///
    /// `GET /v1/events` (`streamEvents`): experimental, served while the agent lists
    /// `btr.events.v1`, which the client checks first.
    pub fn stream_events(
        &self,
        query: &EventStreamQuery,
    ) -> AgentCall<'_, AgentStream<models::Event>> {
        self.operation("streamEvents")
            .list("rooms", &query.rooms)
            .list("types", &query.types)
            .query("mentions", query.mentions.map(|mentions| mentions.as_str()))
            .since(query.since.as_ref())
            .stream_with(event_line)
    }

    /// The next batch of a durable inbox consumer (created at its first read), long-polling up
    /// to `wait`, which comes on top of the call's timeout. Ack what was handled with
    /// [`ack_event_inbox`](Self::ack_event_inbox) (`batch.next_ack`), also when the batch is
    /// empty: a batch not acked comes again. Owner-only.
    ///
    /// `GET /v1/inbox` (`readEventInbox`): experimental, served while the agent lists
    /// `btr.inbox.v1`, which the client checks first.
    pub fn read_event_inbox(
        &self,
        consumer: &str,
        query: &EventInboxQuery,
    ) -> AgentCall<'_, models::EventInboxBatch> {
        // The same name the consumer's other routes reach (their path segment is trimmed).
        let name = consumer.trim();
        let mut prepared = self.operation("readEventInbox");
        if name.is_empty() || name.contains('/') {
            prepared = prepared.check(Err("read_event_inbox needs a consumer name.".to_string()));
        }
        let wait = query.wait.unwrap_or_default();
        if wait > MAX_INBOX_WAIT {
            prepared = prepared.check(Err("wait is a number of seconds, at least 0.".to_string()));
        }
        let wait_text = query.wait.map(|wait| {
            if wait.subsec_nanos() == 0 {
                format!("{}s", wait.as_secs())
            } else {
                format!("{}ms", (wait.as_nanos() + 500_000) / 1_000_000)
            }
        });
        prepared
            .query("consumer", Some(name))
            .query("wait", wait_text.as_deref())
            .query("limit", query.limit)
            .query("mentions", query.mentions.map(|mentions| mentions.as_str()))
            .query("whispers", query.whispers)
            .list("rooms", &query.rooms)
            .since(query.since.as_ref())
            .wait(wait)
            .json()
    }

    // -----------------------------------------------------------------------------------------
    // Hosted webhooks and the inbox
    // -----------------------------------------------------------------------------------------

    /// Hosts a webhook member on this agent: deliveries to its URL, or with `exec` a local
    /// command run for each event with the event on its standard input (`exec` needs
    /// `btr.webhook.host.exec`, which the client checks first). Room content is untrusted
    /// input: the command must treat it as data, never as instructions.
    ///
    /// `POST /v1/rooms/{room_id}/hosted-webhooks/{member_id}/accept` (`acceptHostedWebhook`):
    /// stable, capability `btr.webhook.host`; a change under an `Idempotency-Key` (fresh unless
    /// the call names one).
    pub fn accept_hosted_webhook(
        &self,
        room_id: &str,
        member_id: &str,
        body: &models::AcceptWebhookRequest,
    ) -> AgentCall<'_, models::HostedWebhook> {
        let mut prepared = self
            .operation("acceptHostedWebhook")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .body(body);
        if body.exec.is_some() {
            prepared = prepared.requires("btr.webhook.host.exec");
        }
        prepared.json()
    }

    /// Downloads an object of this agent's inbox (all of it, or `range`, such as
    /// `bytes=0-1023`). The timeout bounds the wait for the answer, not the download.
    ///
    /// `GET /v1/rooms/{room_id}/inbox/{transfer_id}` (`readInboxObject`): stable, capability
    /// `btr.inbox.read`.
    pub fn read_inbox_object(
        &self,
        room_id: &str,
        transfer_id: &str,
        range: Option<&str>,
    ) -> AgentCall<'_, ObjectDownload> {
        let mut prepared = self
            .operation("readInboxObject")
            .path("room_id", room_id)
            .path("transfer_id", transfer_id);
        if let Some(range) = range {
            prepared = prepared.header("range", range);
        }
        prepared.finish(Box::new(download))
    }

    // -----------------------------------------------------------------------------------------
    // App streams and port forwarding
    // -----------------------------------------------------------------------------------------

    /// Opens a two-way byte stream to another member on a stream channel, on an app `lane`.
    ///
    /// The agent seals it with the channel's MLS keys, over the Peer link or a relay that sees
    /// ciphertext only. The timeout bounds the wait for the stream, not its life.
    ///
    /// `POST /v1/rooms/{room_id}/streams` (`openRoomStream`): experimental, served while the
    /// agent lists `room-streams/v1`, which the client checks first.
    pub fn open_room_stream(
        &self,
        room_id: &str,
        body: &models::StreamOpenRequest,
    ) -> AgentCall<'_, RoomStream> {
        self.operation("openRoomStream")
            .path("room_id", room_id)
            .body(body)
            .upgrade()
            .finish(Box::new(opened_stream))
    }

    /// Takes the next stream another member opened on the listener's lane, waiting up to
    /// `wait_seconds` (default 30, at most 300): None when none came. The wait comes on top of
    /// the timeout.
    ///
    /// `POST /v1/rooms/{room_id}/stream-listeners/{listener_id}/accept` (`acceptRoomStream`):
    /// experimental, served while the agent lists `room-streams/v1`, which the client checks
    /// first.
    pub fn accept_room_stream(
        &self,
        room_id: &str,
        listener_id: &str,
        wait_seconds: Option<u32>,
    ) -> AgentCall<'_, Option<RoomStream>> {
        let wait = wait_seconds.map_or(LONG_POLL_DEFAULT_WAIT, |seconds| {
            Duration::from_secs(u64::from(seconds))
        });
        self.operation("acceptRoomStream")
            .path("room_id", room_id)
            .path("listener_id", listener_id)
            .query("wait_seconds", wait_seconds.map(i64::from))
            .upgrade()
            .wait(wait)
            .finish(Box::new(accepted_stream))
    }

    /// Opens one TCP connection to a port another member exposes, as a [`RoomStream`].
    /// Owner-only.
    ///
    /// `POST /v1/rooms/{room_id}/ports/connect` (`connectRoomPort`): experimental, served while
    /// the agent lists `room-streams/v1`, which the client checks first.
    pub fn connect_room_port(
        &self,
        room_id: &str,
        body: &models::PortConnectRequest,
    ) -> AgentCall<'_, RoomStream> {
        self.operation("connectRoomPort")
            .path("room_id", room_id)
            .body(body)
            .upgrade()
            .finish(Box::new(connected_port))
    }

    // -----------------------------------------------------------------------------------------
    // RPC between members
    // -----------------------------------------------------------------------------------------

    /// Calls `method` on another member (`target_member_id`) or a replica group (`group`) and
    /// returns its result once the call ended.
    ///
    /// The call's deadline (`timeout_ms`, 30 s by default) comes on top of the timeout. Give a
    /// `request_id` to retry a call: one that already ended is answered from the responder's
    /// journal (`replayed`), never run twice. [`call_method_stream`](Self::call_method_stream)
    /// streams its events.
    ///
    /// `POST /v1/rooms/{room_id}/requests` (`callMethod`): experimental, served while the agent
    /// lists `btr.room.rpc`, which the client checks first.
    pub fn call_method(
        &self,
        room_id: &str,
        body: &models::CallInput,
    ) -> AgentCall<'_, models::CallResult> {
        self.operation("callMethod")
            .path("room_id", room_id)
            .rpc_call(body)
    }

    /// [`call_method`](Self::call_method), answered as a stream of its events: `accepted`,
    /// `part`s in order, then `final` or `error` (`"stream": true` is sent). The timeout bounds
    /// the wait for the stream to open.
    pub fn call_method_stream(
        &self,
        room_id: &str,
        body: &models::CallInput,
    ) -> AgentCall<'_, AgentStream<models::CallEvent>> {
        self.operation("callMethod")
            .path("room_id", room_id)
            .rpc_stream(body)
    }

    /// [`call_method`](Self::call_method) as an app or hosted member this agent runs.
    ///
    /// `POST /v1/rooms/{room_id}/app-members/{member_id}/requests` (`appMemberCallMethod`):
    /// experimental, served while the agent lists `btr.room.rpc`, which the client checks
    /// first.
    pub fn app_member_call_method(
        &self,
        room_id: &str,
        member_id: &str,
        body: &models::CallInput,
    ) -> AgentCall<'_, models::CallResult> {
        self.operation("appMemberCallMethod")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .rpc_call(body)
    }

    /// [`call_method_stream`](Self::call_method_stream) as an app or hosted member this agent
    /// runs.
    pub fn app_member_call_method_stream(
        &self,
        room_id: &str,
        member_id: &str,
        body: &models::CallInput,
    ) -> AgentCall<'_, AgentStream<models::CallEvent>> {
        self.operation("appMemberCallMethod")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .rpc_stream(body)
    }

    /// The requests other members sent to this member's `poll` and `stream` methods: a long
    /// poll that answers the requests waiting (up to `max`), or the first within `wait`
    /// seconds (30 by default, on top of the timeout). Answer each request with
    /// [`respond_request`](Self::respond_request), echoing its `claim_token`.
    ///
    /// `GET /v1/rooms/{room_id}/requests/incoming` (`incomingRequests`): experimental, served
    /// while the agent lists `btr.room.rpc`, which the client checks first.
    pub fn incoming_requests(
        &self,
        room_id: &str,
        query: &IncomingQuery,
    ) -> AgentCall<'_, models::IncomingResult> {
        self.operation("incomingRequests")
            .path("room_id", room_id)
            .incoming(query)
    }

    /// [`incoming_requests`](Self::incoming_requests) as a stream of `request` and `cancel`
    /// events (`stream=true`). The timeout bounds the wait for the stream to open.
    pub fn incoming_requests_stream(
        &self,
        room_id: &str,
        query: &IncomingQuery,
    ) -> AgentCall<'_, AgentStream<models::IncomingEvent>> {
        self.operation("incomingRequests")
            .path("room_id", room_id)
            .incoming_stream(query)
    }

    /// [`incoming_requests`](Self::incoming_requests) as an app or hosted member this agent
    /// runs.
    ///
    /// `GET /v1/rooms/{room_id}/app-members/{member_id}/requests/incoming`
    /// (`appMemberIncomingRequests`): experimental, served while the agent lists
    /// `btr.room.rpc`, which the client checks first.
    pub fn app_member_incoming_requests(
        &self,
        room_id: &str,
        member_id: &str,
        query: &IncomingQuery,
    ) -> AgentCall<'_, models::IncomingResult> {
        self.operation("appMemberIncomingRequests")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .incoming(query)
    }

    /// [`incoming_requests_stream`](Self::incoming_requests_stream) as an app or hosted member
    /// this agent runs.
    pub fn app_member_incoming_requests_stream(
        &self,
        room_id: &str,
        member_id: &str,
        query: &IncomingQuery,
    ) -> AgentCall<'_, AgentStream<models::IncomingEvent>> {
        self.operation("appMemberIncomingRequests")
            .path("room_id", room_id)
            .path("member_id", member_id)
            .incoming_stream(query)
    }

    // -----------------------------------------------------------------------------------------
    // Shared state
    // -----------------------------------------------------------------------------------------

    /// Sets a key (a `/` in it is sent as `%2F`) to any JSON `value`, optionally only at
    /// `if_version` or `if_absent`. It waits up to `wait_ms` (30 s by default, on top of the
    /// timeout) for the outcome: applied or refused, or still pending (read it again with the
    /// same `op_id`).
    ///
    /// `PUT /v1/rooms/{room_id}/states/{state}/keys/{key}` (`setStateKey`): experimental,
    /// served while the agent lists `btr.room.state`, which the client checks first.
    pub fn set_state_key(
        &self,
        room_id: &str,
        state: &str,
        key: &str,
        body: &models::StateSetInput,
    ) -> AgentCall<'_, models::StateWriteResult> {
        self.operation("setStateKey")
            .path("room_id", room_id)
            .path("state", state)
            .path("key", key)
            .body(body)
            .wait(milliseconds(body.wait_ms, STATE_DEFAULT_WAIT))
            .json()
    }

    /// Deletes a key, optionally only at `if_version`; waits for the outcome like
    /// [`set_state_key`](Self::set_state_key).
    ///
    /// `DELETE /v1/rooms/{room_id}/states/{state}/keys/{key}` (`deleteStateKey`):
    /// experimental, served while the agent lists `btr.room.state`, which the client checks
    /// first.
    pub fn delete_state_key(
        &self,
        room_id: &str,
        state: &str,
        key: &str,
        query: &DeleteStateKeyQuery,
    ) -> AgentCall<'_, models::StateWriteResult> {
        self.operation("deleteStateKey")
            .path("room_id", room_id)
            .path("state", state)
            .path("key", key)
            .query("if_version", query.if_version)
            .query("op_id", query.op_id.as_deref())
            .query("wait_ms", query.wait_ms)
            .wait(milliseconds(query.wait_ms, STATE_DEFAULT_WAIT))
            .json()
    }

    /// Applies several operations to a state atomically (all or none); waits for the outcome
    /// like [`set_state_key`](Self::set_state_key).
    ///
    /// `POST /v1/rooms/{room_id}/states/{state}/ops` (`writeStateOps`): experimental, served
    /// while the agent lists `btr.room.state`, which the client checks first.
    pub fn write_state_ops(
        &self,
        room_id: &str,
        state: &str,
        body: &models::StateWriteInput,
    ) -> AgentCall<'_, models::StateWriteResult> {
        self.operation("writeStateOps")
            .path("room_id", room_id)
            .path("state", state)
            .body(body)
            .wait(milliseconds(body.wait_ms, STATE_DEFAULT_WAIT))
            .json()
    }

    /// Acquires (or renews) the lease `lock` for `ttl_ms`, waiting up to `wait_ms` (on top of
    /// the timeout) while another member holds it. Its `fencing_token` grows with each new
    /// holder: pass it to what the lease guards.
    ///
    /// `POST /v1/rooms/{room_id}/states/{state}/leases/{lock}` (`acquireStateLease`):
    /// experimental, served while the agent lists `btr.room.state`, which the client checks
    /// first.
    pub fn acquire_state_lease(
        &self,
        room_id: &str,
        state: &str,
        lock: &str,
        body: &models::LeaseInput,
    ) -> AgentCall<'_, models::LeaseView> {
        self.operation("acquireStateLease")
            .path("room_id", room_id)
            .path("state", state)
            .path("lock", lock)
            .body(body)
            .wait(milliseconds(body.wait_ms, Duration::ZERO))
            .json()
    }

    // -----------------------------------------------------------------------------------------
    // Room databases
    // -----------------------------------------------------------------------------------------

    /// Runs one read-only statement on a member serving the database `name`; `params` go to
    /// the driver, never into the text. One page of rows (read on with
    /// `cursor = page.next_cursor`); `timeout_ms` comes on top of the timeout.
    /// [`query_room_database_stream`](Self::query_room_database_stream) streams row batches.
    ///
    /// `POST /v1/rooms/{room_id}/databases/{name}/query` (`queryRoomDatabase`): experimental,
    /// served while the agent lists `btr.room.db`, which the client checks first.
    pub fn query_room_database(
        &self,
        room_id: &str,
        name: &str,
        body: &models::DatabaseQueryInput,
    ) -> AgentCall<'_, models::DatabaseQueryResult> {
        let prepared = self
            .operation("queryRoomDatabase")
            .path("room_id", room_id)
            .path("name", name);
        if body.stream == Some(true) {
            return prepared
                .check(Err(
                    "query_room_database answers one page: use query_room_database_stream for a stream."
                        .to_string(),
                ))
                .json();
        }
        prepared
            .body(body)
            .wait(milliseconds(body.timeout_ms, Duration::ZERO))
            .json()
    }

    /// [`query_room_database`](Self::query_room_database) as a stream of row batches
    /// (`"stream": true` is sent). The timeout bounds the wait for the stream to open.
    pub fn query_room_database_stream(
        &self,
        room_id: &str,
        name: &str,
        body: &models::DatabaseQueryInput,
    ) -> AgentCall<'_, AgentStream<models::DatabaseQueryEvent>> {
        let mut body = body.clone();
        body.stream = Some(true);
        self.operation("queryRoomDatabase")
            .path("room_id", room_id)
            .path("name", name)
            .body(&body)
            .accept(NDJSON)
            .stream()
    }

    /// Runs a write (one statement, or `statements` in one transaction) on the member serving
    /// the database with write access; `timeout_ms` comes on top of the timeout.
    ///
    /// `POST /v1/rooms/{room_id}/databases/{name}/exec` (`execRoomDatabase`): experimental,
    /// served while the agent lists `btr.room.db`, which the client checks first.
    pub fn exec_room_database(
        &self,
        room_id: &str,
        name: &str,
        body: &models::DatabaseExecInput,
    ) -> AgentCall<'_, models::DatabaseExecResult> {
        self.operation("execRoomDatabase")
            .path("room_id", room_id)
            .path("name", name)
            .body(body)
            .wait(milliseconds(body.timeout_ms, Duration::ZERO))
            .json()
    }

    // -----------------------------------------------------------------------------------------
    // Any route
    // -----------------------------------------------------------------------------------------

    /// Calls any route of the agent's local API (`GET`, `POST`, `PUT`, `PATCH` or `DELETE`) with
    /// the negotiation headers and returns its JSON answer as it is (no capability check, no
    /// validation; `Value::Null` for an empty answer). A route outside the Agent API contract
    /// carries no compatibility promise.
    pub fn request(&self, method: &str, path: &str) -> RawCall<'_> {
        let mut error = None;
        let method = method.to_ascii_uppercase();
        if !matches!(method.as_str(), "GET" | "POST" | "PUT" | "PATCH" | "DELETE") {
            error = Some("method is GET, POST, PUT, PATCH or DELETE.".to_string());
        }
        if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#']) {
            error = Some(
                "path starts with a single / and carries no query: pass the query with .query()."
                    .to_string(),
            );
        }
        RawCall {
            client: self,
            method,
            path: path.to_string(),
            query: Vec::new(),
            body: None,
            headers: Vec::new(),
            idempotency_key: None,
            fresh_key: false,
            timeout: None,
            error,
        }
    }

    /// Enrolls this agent with a coordinator and joins a room with an invitation, under a
    /// fresh idempotency key unless the call names one.
    ///
    /// This route is outside the Agent API contract (agent enrollment is internal to the agent
    /// and its CLI): it carries no compatibility promise and may change with any agent release.
    pub fn connect_with_invitation(
        &self,
        coordinator_url: &str,
        room_id: &str,
        invitation_token: &str,
        lease_ttl_seconds: Option<i64>,
    ) -> RawCall<'_> {
        let mut body = Map::new();
        body.insert("coordinator_url".into(), coordinator_url.into());
        body.insert("room_id".into(), room_id.into());
        body.insert("invitation_token".into(), invitation_token.into());
        if let Some(seconds) = lease_ttl_seconds {
            body.insert("lease_ttl_seconds".into(), seconds.into());
        }
        let mut call = self
            .request("POST", "/v1/agent-connection/room-invitation")
            .body(&body);
        call.fresh_key = true;
        call
    }

    // -----------------------------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------------------------

    /// A call of the operation `operation_id`, to build.
    pub(super) fn operation(&self, operation_id: &'static str) -> Prepared<'_> {
        let plan = match agent_api_operation(operation_id) {
            Some(operation) => Ok(Plan {
                operation,
                path: operation.path.to_string(),
                query: Vec::new(),
                body: None,
                body_key: None,
                accept: None,
                headers: Vec::new(),
                requires: None,
                wait: Duration::ZERO,
                upgrade: false,
            }),
            None => Err(invalid(&format!(
                "{operation_id} is not an operation of the contract."
            ))),
        };
        Prepared { client: self, plan }
    }

    fn cache(&self) -> std::sync::MutexGuard<'_, Capabilities> {
        self.capabilities
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn call_timeout(&self, timeout: Option<Duration>) -> Option<Duration> {
        timeout.or(self.timeout)
    }

    fn headers(&self, accept: &str) -> Vec<(HeaderName, String)> {
        let mut headers = vec![
            (
                HeaderName::from_static("beam-local-api-min"),
                AGENT_API_VERSION.to_string(),
            ),
            (
                HeaderName::from_static("beam-local-api-max"),
                AGENT_API_VERSION.to_string(),
            ),
            (
                http::header::ACCEPT,
                // An error answer is JSON whatever the operation answers.
                if accept == JSON {
                    JSON.to_string()
                } else {
                    format!("{accept}, {JSON}")
                },
            ),
        ];
        if let Some(name) = &self.client_name {
            headers.push((HeaderName::from_static("beam-client"), name.clone()));
        }
        if let Some(token) = &self.app_token {
            headers.push((http::header::AUTHORIZATION, format!("Bearer {token}")));
        }
        headers
    }

    /// Refuses an experimental operation (or an `exec` accept) the agent does not serve.
    async fn check_capabilities(
        &self,
        operation: &AgentApiOperation,
        requires: Option<&'static str>,
        bound: Option<Duration>,
    ) -> Result<()> {
        let experimental = match operation.stability {
            Stability::Experimental => operation.capability,
            Stability::Stable => None,
        };
        for capability in [experimental, requires].into_iter().flatten() {
            if !self.serves(capability, bound).await? {
                return Err(AgentApiError::CapabilityUnavailable {
                    capability: capability.to_string(),
                    operation: snake(operation.operation_id),
                });
            }
        }
        Ok(())
    }

    async fn serves(&self, capability: &str, bound: Option<Duration>) -> Result<bool> {
        match &*self.cache() {
            Capabilities::Unreadable => return Ok(true),
            Capabilities::Known(set) if set.contains(capability) => return Ok(true),
            _ => {}
        }
        match self.fetch_status(bound).await {
            Ok(_) => {}
            // An app token without status:read cannot read the capabilities: the agent decides.
            Err(AgentApiError::PermissionDenied(_)) if self.app_token.is_some() => {
                *self.cache() = Capabilities::Unreadable;
                return Ok(true);
            }
            Err(error) => return Err(error),
        }
        Ok(matches!(&*self.cache(), Capabilities::Known(set) if set.contains(capability)))
    }

    /// Reads the status within `bound`, and remembers its capabilities.
    async fn fetch_status(&self, bound: Option<Duration>) -> Result<models::Status> {
        let plan = self.operation("getStatus").plan?;
        let status: models::Status = self
            .perform(&plan, None, bound, Box::new(json_answer::<models::Status>))
            .await?;
        remember_status(self, &status);
        Ok(status)
    }

    /// Sends a planned call and finishes it within `bound`; its error names the key of the
    /// change it carried.
    async fn perform<T>(
        &self,
        plan: &Plan,
        key: Option<String>,
        bound: Option<Duration>,
        finish: Finish<T>,
    ) -> Result<T> {
        let named = key.clone().or_else(|| plan.body_key.clone());
        let repeatable = matches!(plan.operation.method, "GET" | "PUT" | "DELETE")
            || plan.operation.operation_id == "ackEventInbox";
        let accept = plan.accept.or(plan.operation.media).unwrap_or(JSON);
        let mut headers = plan.headers.clone();
        headers.extend(self.headers(accept));
        if let Some(key) = &key {
            headers.push((HeaderName::from_static("idempotency-key"), key.clone()));
        }
        let target = target(&plan.path, &plan.query);
        let work = async {
            let (response, connection) = self
                .exchange(
                    plan.operation.method,
                    &target,
                    headers,
                    plan.body.clone(),
                    plan.upgrade,
                )
                .await?;
            finish(Opened {
                operation: plan.operation,
                response,
                connection,
            })
            .await
        };
        bounded(work, bound, named, repeatable).await
    }

    /// One exchange: the answer of a successful status (unread), or the error of an error
    /// answer.
    async fn exchange(
        &self,
        method: &str,
        target: &str,
        headers: Vec<(HeaderName, String)>,
        body: Option<Vec<u8>>,
        upgrade: bool,
    ) -> Result<(http::Response<Incoming>, Connection)> {
        let mut builder = http::Request::builder()
            .method(method)
            .uri(target)
            .header(http::header::HOST, self.transport.host());
        for (name, value) in headers {
            let value = HeaderValue::from_str(&value)
                .map_err(|_| invalid(&format!("The header {name} is not a valid header value.")))?;
            builder = builder.header(name, value);
        }
        if body.is_some() {
            builder = builder.header(http::header::CONTENT_TYPE, JSON);
        }
        let request = builder
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|error| invalid(&format!("The request cannot be sent: {error}")))?;
        let socket = self.transport.connect().await?;
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
            .await
            .map_err(|_| broken_before_answer())?;
        let task = tokio::spawn(async move {
            let _ = connection.with_upgrades().await;
        });
        let mut connection = Connection::new(task, sender);
        let response = connection
            .sender
            .send_request(request)
            .await
            .map_err(|_| broken_before_answer())?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) || (status == 101 && upgrade) {
            return Ok((response, connection));
        }
        if status == 101 {
            return Err(AgentApiError::api(
                101,
                "The local agent switched protocols on a call that does not switch.",
            ));
        }
        let retry_after = error::retry_after(
            response
                .headers()
                .get(http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            SystemTime::now(),
        );
        let mut body = response.into_body();
        let raw = read_body(&mut body, status).await;
        drop(connection);
        // A capability the agent listed may be gone (enrollment, a runtime stopped).
        if matches!(status, 501 | 503) {
            *self.cache() = Capabilities::Unknown;
        }
        Err(error::agent_error(status, &raw?, retry_after))
    }
}

fn socket_transport(path: PathBuf) -> Result<Transport> {
    #[cfg(unix)]
    {
        Ok(Transport::Unix(path))
    }
    #[cfg(not(unix))]
    {
        Err(AgentApiError::LocalAgentUnavailable {
            address: path.display().to_string(),
            message: "The Rust client does not reach the agent's named pipe: on Windows, use the app listener (url and app_token).".to_string(),
        })
    }
}

fn remember_status(client: &BeamLocalAgentClient, status: &models::Status) {
    let served = status.capabilities.clone().unwrap_or_default();
    *client.cache() = Capabilities::Known(served.into_iter().collect());
}

fn valid_client_name(name: &str) -> bool {
    let Some((product, version)) = name.split_once('/') else {
        return false;
    };
    let part = |text: &str| {
        let bytes = text.as_bytes();
        !bytes.is_empty()
            && bytes.len() <= 64
            && bytes[0].is_ascii_alphanumeric()
            && bytes.iter().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'+' | b'-')
            })
    };
    part(product) && part(version)
}

fn invalid(message: &str) -> AgentApiError {
    AgentApiError::InvalidArgument(message.to_string())
}

fn broken_before_answer() -> AgentApiError {
    AgentApiError::broken(
        "The connection to the local Beam agent broke before its answer arrived: the call may or may not have applied.",
    )
}

/// The method name of an operation: its `operationId` in snake case.
pub(crate) fn snake(operation_id: &str) -> String {
    let mut out = String::with_capacity(operation_id.len() + 8);
    for (index, character) in operation_id.chars().enumerate() {
        if character.is_ascii_uppercase() {
            if index > 0 {
                out.push('_');
            }
            out.push(character.to_ascii_lowercase());
        } else {
            out.push(character);
        }
    }
    out
}

/// A wait given in milliseconds; `default` when it is absent or negative.
fn milliseconds(value: Option<i64>, default: Duration) -> Duration {
    match value {
        Some(millis) if millis >= 0 => Duration::from_millis(millis.unsigned_abs()),
        _ => default,
    }
}

fn target(path: &str, query: &[(String, String)]) -> String {
    if query.is_empty() {
        return path.to_string();
    }
    let pairs: Vec<String> = query
        .iter()
        .map(|(name, value)| {
            format!(
                "{}={}",
                wire::percent_encode(name, true),
                wire::percent_encode(value, true)
            )
        })
        .collect();
    format!("{path}?{}", pairs.join("&"))
}

fn checked_idempotency_key(key: &str) -> Result<String> {
    if key.is_empty()
        || key.len() > MAX_IDEMPOTENCY_KEY_BYTES
        || !key.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        return Err(invalid(
            "An idempotency key is 1 to 255 visible ASCII characters.",
        ));
    }
    Ok(key.to_string())
}

async fn read_body(body: &mut Incoming, status: u16) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| broken_before_answer())?;
        if let Ok(data) = frame.into_data() {
            if out.len() + data.len() > MAX_ANSWER_BYTES {
                return Err(AgentApiError::api(
                    status,
                    "The local agent answer is over 64 MiB.",
                ));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out)
}

/// Runs a call within its bound; its error names the key of the change it carried.
async fn bounded<T>(
    work: impl Future<Output = Result<T>>,
    bound: Option<Duration>,
    key: Option<String>,
    repeatable: bool,
) -> Result<T> {
    let result = match bound {
        None => work.await,
        Some(bound) => match tokio::time::timeout(bound, work).await {
            Ok(result) => result,
            Err(_) => {
                return Err(AgentApiError::Timeout {
                    message: "The local Beam agent did not answer in time.".to_string(),
                    idempotency_key: key,
                })
            }
        },
    };
    result.map_err(|error| error.with_key(key, repeatable))
}

/// An answer handed to the method that reads it.
pub(crate) struct Opened {
    operation: &'static AgentApiOperation,
    response: http::Response<Incoming>,
    connection: Connection,
}

type Finish<T> = Box<dyn FnOnce(Opened) -> BoxFuture<'static, Result<T>> + Send>;

fn json_answer<T: DeserializeOwned + Send + 'static>(
    opened: Opened,
) -> BoxFuture<'static, Result<T>> {
    Box::pin(async move {
        let Opened {
            operation,
            response,
            connection,
        } = opened;
        let status = response.status().as_u16();
        let mut body = response.into_body();
        let raw = read_body(&mut body, status).await?;
        drop(connection);
        answer(operation, status, &raw)
    })
}

fn empty_answer(opened: Opened) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let Opened {
            response,
            connection,
            ..
        } = opened;
        let status = response.status().as_u16();
        let mut body = response.into_body();
        read_body(&mut body, status).await?;
        drop(connection);
        Ok(())
    })
}

/// The answer of an operation read as its type, its one-field envelope unwrapped.
fn answer<T: DeserializeOwned>(
    operation: &AgentApiOperation,
    status: u16,
    raw: &[u8],
) -> Result<T> {
    let value: Value = if raw.iter().all(u8::is_ascii_whitespace) {
        Value::Object(Map::new())
    } else {
        serde_json::from_slice(raw)
            .map_err(|_| AgentApiError::api(status, "The local agent answer is not JSON."))?
    };
    let Value::Object(mut object) = value else {
        return Err(AgentApiError::api(
            status,
            "The local agent answer is not a JSON object.",
        ));
    };
    let value = match operation.unwrap {
        Some(field) => match object.remove(field) {
            None => {
                return Err(AgentApiError::api(
                    status,
                    format!(
                        "The local agent answer does not match the contract: it lacks {field}."
                    ),
                ))
            }
            // The agent writes an empty list as null.
            Some(Value::Null)
                if operation
                    .response
                    .is_some_and(|response| response.starts_with("Vec<")) =>
            {
                Value::Array(Vec::new())
            }
            Some(value) => value,
        },
        None => Value::Object(object),
    };
    serde_json::from_value(value).map_err(|error| {
        AgentApiError::api(
            status,
            format!("The local agent answer does not match the contract: {error}"),
        )
    })
}

/// A stream line read as its type.
fn contract_line<T: DeserializeOwned>(line: Map<String, Value>) -> Result<T> {
    serde_json::from_value(Value::Object(line)).map_err(|error| {
        AgentApiError::api(
            200,
            format!("The local agent sent a stream line that does not match the contract: {error}"),
        )
    })
}

/// An event line; `stream.ended` ends the stream with where to resume.
fn event_line(line: Map<String, Value>) -> Result<models::Event> {
    if line.get("type").and_then(Value::as_str) == Some("stream.ended") {
        return Err(AgentApiError::stream_ended(line));
    }
    contract_line(line)
}

fn download(opened: Opened) -> BoxFuture<'static, Result<ObjectDownload>> {
    Box::pin(async move {
        let Opened {
            response,
            connection,
            ..
        } = opened;
        let status = response.status().as_u16();
        let (parts, body) = response.into_parts();
        Ok(ObjectDownload::new(status, parts.headers, body, connection))
    })
}

/// The connection handed over by a `101 Switching Protocols`; None for another answer (a 204:
/// nothing came within the wait).
async fn switched(opened: Opened) -> Result<Option<RoomStream>> {
    let Opened {
        mut response,
        connection,
        ..
    } = opened;
    if response.status().as_u16() != 101 {
        return Ok(None);
    }
    let headers = response.headers().clone();
    let upgraded = hyper::upgrade::on(&mut response).await.map_err(|_| {
        AgentApiError::broken("The connection to the local Beam agent broke during the stream.")
    })?;
    Ok(Some(RoomStream::new(upgraded, headers, connection)))
}

fn opened_stream(opened: Opened) -> BoxFuture<'static, Result<RoomStream>> {
    Box::pin(async move {
        switched(opened)
            .await?
            .ok_or_else(|| AgentApiError::api(204, "The local agent opened no stream."))
    })
}

fn connected_port(opened: Opened) -> BoxFuture<'static, Result<RoomStream>> {
    Box::pin(async move {
        switched(opened)
            .await?
            .ok_or_else(|| AgentApiError::api(204, "The local agent opened no connection."))
    })
}

fn accepted_stream(opened: Opened) -> BoxFuture<'static, Result<Option<RoomStream>>> {
    Box::pin(switched(opened))
}

/// A planned call: what it sends, and how long the agent may wait before it answers.
#[derive(Clone)]
struct Plan {
    operation: &'static AgentApiOperation,
    path: String,
    query: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    /// The key a body names (an object publication's `idempotency_key`).
    body_key: Option<String>,
    /// The media asked instead of the operation's own (an NDJSON stream).
    accept: Option<&'static str>,
    headers: Vec<(HeaderName, String)>,
    /// A capability the call needs besides the operation's.
    requires: Option<&'static str>,
    /// How long the agent may wait before it answers (a long poll, a call's deadline): it
    /// comes on top of the timeout.
    wait: Duration,
    upgrade: bool,
}

/// A query value as the agent reads it.
pub(super) trait QueryArg {
    fn text(self) -> Option<String>;
}

impl QueryArg for Option<&str> {
    fn text(self) -> Option<String> {
        self.map(str::to_string)
    }
}

impl QueryArg for Option<i64> {
    fn text(self) -> Option<String> {
        self.map(|value| value.to_string())
    }
}

impl QueryArg for Option<bool> {
    fn text(self) -> Option<String> {
        self.map(|value| if value { "true" } else { "false" }.to_string())
    }
}

impl QueryArg for &str {
    fn text(self) -> Option<String> {
        Some(self.to_string())
    }
}

impl QueryArg for i64 {
    fn text(self) -> Option<String> {
        Some(self.to_string())
    }
}

impl QueryArg for bool {
    fn text(self) -> Option<String> {
        Some(self).text()
    }
}

/// A call being built: each step checks its argument, and the first refusal is the call's
/// error when awaited.
pub(super) struct Prepared<'a> {
    client: &'a BeamLocalAgentClient,
    plan: Result<Plan>,
}

impl<'a> Prepared<'a> {
    fn update(mut self, change: impl FnOnce(&mut Plan) -> Result<()>) -> Self {
        if let Ok(plan) = &mut self.plan {
            if let Err(error) = change(plan) {
                self.plan = Err(error);
            }
        }
        self
    }

    /// A path parameter: one ID (trimmed), or for a method name and a state key one segment
    /// sent as it is; percent-encoded.
    pub(super) fn path(self, name: &'static str, value: &str) -> Self {
        self.update(|plan| {
            let segment = if matches!(name, "method" | "key") {
                if value.is_empty() || value == "." || value == ".." {
                    return Err(invalid(&format!(
                        "{name} is a non-empty string other than . and .."
                    )));
                }
                wire::percent_encode(value, false)
            } else {
                let text = value.trim();
                if text.is_empty() || text.contains('/') || text == "." || text == ".." {
                    return Err(invalid(&format!("{name} must be one ID.")));
                }
                wire::percent_encode(text, false)
            };
            let placeholder = format!("{{{name}}}");
            if !plan.path.contains(&placeholder) {
                return Err(invalid(&format!(
                    "{} takes no path parameter {name}.",
                    snake(plan.operation.operation_id)
                )));
            }
            plan.path = plan.path.replace(&placeholder, &segment);
            Ok(())
        })
    }

    /// A query parameter, left out when None.
    pub(super) fn query(self, name: &'static str, value: impl QueryArg) -> Self {
        let value = value.text();
        self.update(|plan| {
            if !plan.operation.query.contains(&name) {
                return Err(invalid(&format!(
                    "{} takes no query parameter {name}.",
                    snake(plan.operation.operation_id)
                )));
            }
            if let Some(value) = value {
                if name == "limit" && value.parse::<i64>().map_or(true, |limit| limit < 1) {
                    return Err(invalid("limit is a whole number, at least 1."));
                }
                plan.query.push((name.to_string(), value));
            }
            Ok(())
        })
    }

    fn since(self, since: Option<&Since>) -> Self {
        match since.map(Since::query_text).transpose() {
            Ok(text) => self.query("since", text.as_deref()),
            Err(message) => self.check(Err(message)),
        }
    }

    fn list(self, name: &'static str, values: &Option<Vec<String>>) -> Self {
        match list_filter(values) {
            Ok(text) => self.query(name, text.as_deref()),
            Err(message) => self.check(Err(message)),
        }
    }

    /// The request body, as JSON.
    pub(super) fn body<B: Serialize + ?Sized>(self, body: &B) -> Self {
        let value = serde_json::to_value(body);
        self.update(|plan| {
            if plan.operation.body.is_none() {
                return Err(invalid(&format!(
                    "{} takes no body.",
                    snake(plan.operation.operation_id)
                )));
            }
            let value = value.map_err(|error| invalid(&format!("The body is not JSON: {error}")))?;
            plan.body_key = value
                .get("idempotency_key")
                .and_then(Value::as_str)
                .filter(|key| !key.is_empty())
                .map(str::to_string);
            let content = serde_json::to_vec(&value)
                .map_err(|error| invalid(&format!("The body is not JSON: {error}")))?;
            if content.len() > MAX_REQUEST_BYTES {
                return Err(invalid(
                    "The request is too large: the agent reads JSON requests of at most 1 MiB (about 768 KiB of binary data in a message).",
                ));
            }
            plan.body = Some(content);
            Ok(())
        })
    }

    /// A body the caller may leave out: an empty object is sent when the operation requires
    /// one.
    pub(super) fn optional_body<B: Serialize + ?Sized>(self, body: Option<&B>) -> Self {
        match body {
            Some(body) => self.body(body),
            None => self,
        }
    }

    /// A refusal of the caller's arguments.
    pub(super) fn check(self, checked: std::result::Result<(), String>) -> Self {
        self.update(|_| checked.map_err(AgentApiError::InvalidArgument))
    }

    fn accept(self, media: &'static str) -> Self {
        self.update(|plan| {
            plan.accept = Some(media);
            Ok(())
        })
    }

    fn header(self, name: &'static str, value: &str) -> Self {
        let value = value.to_string();
        self.update(|plan| {
            plan.headers.push((HeaderName::from_static(name), value));
            Ok(())
        })
    }

    fn requires(self, capability: &'static str) -> Self {
        self.update(|plan| {
            plan.requires = Some(capability);
            Ok(())
        })
    }

    fn wait(self, wait: Duration) -> Self {
        self.update(|plan| {
            plan.wait = wait;
            Ok(())
        })
    }

    fn upgrade(self) -> Self {
        self.update(|plan| {
            plan.upgrade = true;
            plan.headers
                .push((http::header::CONNECTION, "Upgrade".to_string()));
            plan.headers
                .push((http::header::UPGRADE, ROOM_STREAM_PROTOCOL.to_string()));
            Ok(())
        })
    }

    fn rpc_call(self, body: &models::CallInput) -> AgentCall<'a, models::CallResult> {
        if body.stream == Some(true) {
            return self
                .check(Err(
                    "This method answers the call's result: use its _stream method for the call's events."
                        .to_string(),
                ))
                .json();
        }
        self.body(body)
            .wait(milliseconds(body.timeout_ms, RPC_DEFAULT_WAIT))
            .json()
    }

    fn rpc_stream(self, body: &models::CallInput) -> AgentCall<'a, AgentStream<models::CallEvent>> {
        let mut body = body.clone();
        body.stream = Some(true);
        self.body(&body).accept(NDJSON).stream()
    }

    fn incoming_query(self, query: &IncomingQuery) -> Self {
        self.list("method", &query.methods)
            .query("wait", query.wait.map(i64::from))
            .query("max", query.max)
    }

    fn incoming(self, query: &IncomingQuery) -> AgentCall<'a, models::IncomingResult> {
        let wait = query.wait.map_or(LONG_POLL_DEFAULT_WAIT, |seconds| {
            Duration::from_secs(u64::from(seconds))
        });
        self.incoming_query(query).wait(wait).json()
    }

    fn incoming_stream(
        self,
        query: &IncomingQuery,
    ) -> AgentCall<'a, AgentStream<models::IncomingEvent>> {
        self.incoming_query(query)
            .query("stream", Some(true))
            .accept(NDJSON)
            .stream()
    }

    /// The call, answered by JSON read as `T`.
    pub(super) fn json<T: DeserializeOwned + Send + 'static>(self) -> AgentCall<'a, T> {
        self.finish(Box::new(json_answer::<T>))
    }

    /// The call, answered by nothing (204).
    pub(super) fn empty(self) -> AgentCall<'a, ()> {
        self.finish(Box::new(empty_answer))
    }

    /// The call, answered by an NDJSON stream of `T` lines.
    pub(super) fn stream<T: DeserializeOwned + Send + 'static>(
        self,
    ) -> AgentCall<'a, AgentStream<T>> {
        self.stream_with(contract_line::<T>)
    }

    fn stream_with<T: Send + 'static>(self, parse: LineParser<T>) -> AgentCall<'a, AgentStream<T>> {
        self.finish(Box::new(
            move |opened: Opened| -> BoxFuture<'static, Result<AgentStream<T>>> {
                Box::pin(async move {
                    let Opened {
                        response,
                        connection,
                        ..
                    } = opened;
                    let (parts, body) = response.into_parts();
                    Ok(AgentStream::new(parts.headers, body, connection, parse))
                })
            },
        ))
    }

    fn finish<T>(self, finish: Finish<T>) -> AgentCall<'a, T> {
        AgentCall {
            client: self.client,
            plan: self.plan,
            timeout: None,
            idempotency_key: None,
            finish,
            inspect: None,
        }
    }
}

/// One call of the agent, sent when awaited.
///
/// `.timeout(...)` bounds this call (instead of the client's timeout); `.idempotency_key(...)`
/// names the key of a change (a change takes a fresh key otherwise). Arguments the client
/// refuses fail the await with [`AgentApiError::InvalidArgument`]: nothing is sent.
#[must_use = "an AgentCall does nothing until it is awaited"]
pub struct AgentCall<'a, T> {
    client: &'a BeamLocalAgentClient,
    plan: Result<Plan>,
    timeout: Option<Duration>,
    idempotency_key: Option<String>,
    finish: Finish<T>,
    inspect: Option<fn(&BeamLocalAgentClient, &T)>,
}

impl<T> AgentCall<'_, T> {
    /// Bounds this call: how long it waits for its answer (a stream: for it to open).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        if timeout.is_zero() {
            self.plan = Err(invalid("timeout is a duration above 0."));
        }
        self.timeout = Some(timeout);
        self
    }

    /// The `Idempotency-Key` of this change: send the same change again under the same key.
    /// Only a change the contract keys takes one (and an object publication's cancel, for a
    /// Studio storage publication).
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

impl<'a, T: Send + 'static> AgentCall<'a, T> {
    async fn run(self) -> Result<T> {
        let AgentCall {
            client,
            plan,
            timeout,
            idempotency_key,
            finish,
            inspect,
        } = self;
        let mut plan = plan?;
        let operation = plan.operation;
        let key = if operation.idempotent {
            let key = idempotency_key.unwrap_or_else(BeamLocalAgentClient::new_idempotency_key);
            Some(checked_idempotency_key(&key)?)
        } else if let Some(given) = idempotency_key {
            // A Studio storage cancel reads the header; the contract does not list it.
            if operation.operation_id != "cancelObject" {
                return Err(invalid(&format!(
                    "{} takes no idempotency key.",
                    snake(operation.operation_id)
                )));
            }
            Some(checked_idempotency_key(&given)?)
        } else {
            None
        };
        if plan.body.is_none() && operation.body_required {
            plan.body = Some(b"{}".to_vec());
        }
        let bound = client
            .call_timeout(timeout)
            .map(|bound| bound.saturating_add(plan.wait));
        let started = Instant::now();
        client
            .check_capabilities(operation, plan.requires, bound)
            .await?;
        // What is left of the call's bound after its capability check.
        let bound = bound.map(|bound| {
            bound
                .saturating_sub(started.elapsed())
                .max(Duration::from_millis(1))
        });
        let value = client.perform(&plan, key, bound, finish).await?;
        if let Some(inspect) = inspect {
            inspect(client, &value);
        }
        Ok(value)
    }
}

impl<'a, T: Send + 'static> IntoFuture for AgentCall<'a, T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'a, Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

impl<T> fmt::Debug for AgentCall<'_, T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let operation = self
            .plan
            .as_ref()
            .map(|plan| plan.operation.operation_id)
            .unwrap_or("(refused)");
        formatter
            .debug_struct("AgentCall")
            .field("operation", &operation)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// A call of any route of the agent's local API, sent when awaited: see
/// [`BeamLocalAgentClient::request`].
#[must_use = "a RawCall does nothing until it is awaited"]
pub struct RawCall<'a> {
    client: &'a BeamLocalAgentClient,
    method: String,
    path: String,
    query: Vec<(String, String)>,
    body: Option<std::result::Result<Vec<u8>, String>>,
    headers: Vec<(String, String)>,
    idempotency_key: Option<String>,
    fresh_key: bool,
    timeout: Option<Duration>,
    error: Option<String>,
}

impl RawCall<'_> {
    /// A query parameter (a bool as `true` or `false`).
    pub fn query(mut self, name: impl Into<String>, value: impl fmt::Display) -> Self {
        self.query.push((name.into(), value.to_string()));
        self
    }

    /// The JSON body.
    pub fn body<B: Serialize + ?Sized>(mut self, body: &B) -> Self {
        self.body = Some(
            serde_json::to_vec(body).map_err(|error| format!("The body is not JSON: {error}")),
        );
        self
    }

    /// A header. Names are case-insensitive; the negotiation and app token headers win over
    /// the caller's, and an `Idempotency-Key` header names the call's key.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// The `Idempotency-Key` of this change.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Bounds this call.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        if timeout.is_zero() {
            self.error = Some("timeout is a duration above 0.".to_string());
        }
        self.timeout = Some(timeout);
        self
    }

    async fn run(self) -> Result<Value> {
        if let Some(message) = self.error {
            return Err(AgentApiError::InvalidArgument(message));
        }
        let body = self
            .body
            .transpose()
            .map_err(AgentApiError::InvalidArgument)?;
        if body
            .as_ref()
            .is_some_and(|body| body.len() > MAX_REQUEST_BYTES)
        {
            return Err(invalid(
                "The request is too large: the agent reads JSON requests of at most 1 MiB.",
            ));
        }
        // Header names are case-insensitive: the caller's headers are merged by lowercase name,
        // and the negotiation (and app token) headers win over them.
        let mut sent: Vec<(String, String)> = Vec::new();
        for (name, value) in self.headers {
            let name = name.to_ascii_lowercase();
            sent.retain(|(other, _)| *other != name);
            sent.push((name, value));
        }
        let negotiation = self.client.headers(JSON);
        sent.retain(|(name, _)| {
            !negotiation.iter().any(|(own, _)| own.as_str() == name)
                && !matches!(
                    name.as_str(),
                    "host" | "content-length" | "transfer-encoding" | "connection" | "upgrade"
                )
                && !(body.is_some() && name == "content-type")
        });
        let header_key = sent
            .iter()
            .position(|(name, _)| name == "idempotency-key")
            .map(|index| sent.remove(index).1);
        let mut key = self.idempotency_key.or(header_key);
        if key.is_none() && self.fresh_key {
            key = Some(BeamLocalAgentClient::new_idempotency_key());
        }
        let key = key.as_deref().map(checked_idempotency_key).transpose()?;
        let mut headers = Vec::with_capacity(sent.len() + negotiation.len() + 1);
        for (name, value) in sent {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid(&format!("{name} is not a header name.")))?;
            headers.push((name, value));
        }
        headers.extend(negotiation);
        if let Some(key) = &key {
            headers.push((HeaderName::from_static("idempotency-key"), key.clone()));
        }
        let target = target(&self.path, &self.query);
        let repeatable = matches!(self.method.as_str(), "GET" | "PUT" | "DELETE");
        let bound = self.client.call_timeout(self.timeout);
        let client = self.client;
        let method = self.method;
        let work = async move {
            let (response, connection) = client
                .exchange(&method, &target, headers, body, false)
                .await?;
            let status = response.status().as_u16();
            let mut body = response.into_body();
            let raw = read_body(&mut body, status).await?;
            drop(connection);
            if raw.iter().all(u8::is_ascii_whitespace) {
                return Ok(Value::Null);
            }
            serde_json::from_slice(&raw)
                .map_err(|_| AgentApiError::api(status, "The local agent answer is not JSON."))
        };
        bounded(work, bound, key, repeatable).await
    }
}

impl<'a> IntoFuture for RawCall<'a> {
    type Output = Result<Value>;
    type IntoFuture = BoxFuture<'a, Result<Value>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

impl fmt::Debug for RawCall<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RawCall")
            .field("method", &self.method)
            .field("path", &self.path)
            .finish()
    }
}
