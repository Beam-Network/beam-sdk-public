//! The errors of the Agent API client.
//!
//! An error answer of the local agent is `{"error": {"code", "message", "retryable",
//! "details"}}`: it becomes an [`AgentApiError`] whose variant follows the code, then the HTTP
//! status.

use std::fmt;
use std::time::{Duration, SystemTime};

use serde_json::{Map, Value};

/// What the local agent said in an error answer, or what the client saw instead.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentErrorDetails {
    /// The HTTP status: 0 when no answer came (a broken connection), 200 for an error that ends
    /// a stream.
    pub status: u16,
    /// The agent's error code (`room_not_found`, `channel_rekeying`, …), when it gave one.
    pub code: Option<String>,
    /// The agent's message.
    pub message: String,
    /// Whether the same call may succeed later (for a change: under the same idempotency key).
    pub retryable: bool,
    /// The error's other fields (possibly empty).
    pub details: Map<String, Value>,
    /// The wait the agent asked for (`Retry-After`, or `details.retry_after_seconds`).
    pub retry_after: Option<Duration>,
    /// The `Idempotency-Key` the failed change carried, to send it again.
    pub idempotency_key: Option<String>,
    /// The answer's body as text, when one came.
    pub body: Option<String>,
}

impl AgentErrorDetails {
    pub(crate) fn new(status: u16, message: impl Into<String>, retryable: bool) -> Self {
        AgentErrorDetails {
            status,
            code: None,
            message: message.into(),
            retryable,
            details: Map::new(),
            retry_after: None,
            idempotency_key: None,
            body: None,
        }
    }
}

impl fmt::Display for AgentErrorDetails {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.code {
            Some(code) => write!(
                formatter,
                "Agent API {code} (HTTP {}): {}",
                self.status, self.message
            ),
            None => write!(
                formatter,
                "Agent API (HTTP {}): {}",
                self.status, self.message
            ),
        }
    }
}

/// An error of the Agent API client.
///
/// The variants that carry [`AgentErrorDetails`] follow the agent's error code, then the HTTP
/// status. The enum is `#[non_exhaustive]`: match the variants you handle and keep a wildcard
/// arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AgentApiError {
    /// 400, 413, 422: `invalid_argument`, `invalid_request`, `invalid_payload`, …
    #[error("{0}")]
    BadRequest(Box<AgentErrorDetails>),
    /// 401: with an app token, `app_token_required`, `app_token_invalid`, `app_token_expired`.
    #[error("{0}")]
    Authentication(Box<AgentErrorDetails>),
    /// 402: `insufficient_credits`, passed through from the coordinator (creating a room is
    /// billed): `details` carries the amounts when the coordinator gave them.
    #[error("{0}")]
    InsufficientCredits(Box<AgentErrorDetails>),
    /// 403: `permission_denied`, `organization_blocked`, `billing_account_not_linked`; with an
    /// app token `app_token_scope_denied` ([`AgentApiError::required_scope`] names the scope),
    /// `app_token_room_denied`, `app_token_route_not_allowed`.
    #[error("{0}")]
    PermissionDenied(Box<AgentErrorDetails>),
    /// 404: `not_found`, `room_not_found`, …
    #[error("{0}")]
    NotFound(Box<AgentErrorDetails>),
    /// 409: `conflict`, `idempotency_conflict`, `message_idempotency_conflict`,
    /// `delivery_unconfirmed`, `channel_retention_off`, …
    #[error("{0}")]
    Conflict(Box<AgentErrorDetails>),
    /// 410: `expired`.
    #[error("{0}")]
    Expired(Box<AgentErrorDetails>),
    /// 429: `resource_exhausted`; `retry_after` says when to retry.
    #[error("{0}")]
    RateLimit(Box<AgentErrorDetails>),
    /// 503, 504, or a connection that broke before the answer (`status` 0): `unavailable`,
    /// `channel_rekeying`, `daemon_stopping`, …
    #[error("{0}")]
    Unavailable(Box<AgentErrorDetails>),
    /// 426, 501, or a bare 404 or 405 from the agent (a route it does not know: update it):
    /// `protocol_incompatible`, `btr_protocol_incompatible`, `btr_capability_unavailable`.
    #[error("{0}")]
    Unsupported(Box<AgentErrorDetails>),
    /// 500 and other 5xx: `internal`.
    #[error("{0}")]
    Server(Box<AgentErrorDetails>),
    /// Another error of the agent's API: an unexpected status, or an answer or stream line off
    /// the contract.
    #[error("{0}")]
    Api(Box<AgentErrorDetails>),
    /// The agent's status does not list the capability an experimental operation needs:
    /// nothing was sent.
    #[error(
        "The local Beam agent does not serve {capability} ({operation}): update the agent or enable the feature."
    )]
    CapabilityUnavailable {
        /// The capability the operation needs.
        capability: String,
        /// The client method of the operation.
        operation: String,
    },
    /// The agent ended the event stream because it dropped events (`reason`: `lagging`,
    /// `replay_failed`). Open the stream again with `since` set to `resume_since`.
    #[error("The local Beam agent ended the event stream ({}).", .reason.as_deref().unwrap_or("no reason"))]
    StreamEnded {
        /// Why the agent ended the stream.
        reason: Option<String>,
        /// The last event written: where to read on.
        resume_since: Option<String>,
        /// The `stream.ended` line as the agent sent it.
        line: Map<String, Value>,
    },
    /// Nothing answers on the agent's socket (or its app listener): the agent is not running,
    /// or `address` is not its socket.
    #[error("{message}")]
    LocalAgentUnavailable {
        /// The socket path, or the app listener's URL.
        address: String,
        message: String,
    },
    /// The agent did not answer within the call's timeout. `idempotency_key` is the key of the
    /// change, to send it again.
    #[error("{message}")]
    Timeout {
        message: String,
        idempotency_key: Option<String>,
    },
    /// An argument the client refused before sending anything.
    #[error("{0}")]
    InvalidArgument(String),
}

impl AgentApiError {
    /// What the agent said, for the variants of an agent answer.
    pub fn details(&self) -> Option<&AgentErrorDetails> {
        match self {
            AgentApiError::BadRequest(details)
            | AgentApiError::Authentication(details)
            | AgentApiError::InsufficientCredits(details)
            | AgentApiError::PermissionDenied(details)
            | AgentApiError::NotFound(details)
            | AgentApiError::Conflict(details)
            | AgentApiError::Expired(details)
            | AgentApiError::RateLimit(details)
            | AgentApiError::Unavailable(details)
            | AgentApiError::Unsupported(details)
            | AgentApiError::Server(details)
            | AgentApiError::Api(details) => Some(details),
            _ => None,
        }
    }

    fn details_mut(&mut self) -> Option<&mut AgentErrorDetails> {
        match self {
            AgentApiError::BadRequest(details)
            | AgentApiError::Authentication(details)
            | AgentApiError::InsufficientCredits(details)
            | AgentApiError::PermissionDenied(details)
            | AgentApiError::NotFound(details)
            | AgentApiError::Conflict(details)
            | AgentApiError::Expired(details)
            | AgentApiError::RateLimit(details)
            | AgentApiError::Unavailable(details)
            | AgentApiError::Unsupported(details)
            | AgentApiError::Server(details)
            | AgentApiError::Api(details) => Some(details),
            _ => None,
        }
    }

    /// The HTTP status of an agent answer (0: no answer came; 200: an error that ends a
    /// stream).
    pub fn status(&self) -> Option<u16> {
        match self {
            AgentApiError::StreamEnded { .. } => Some(200),
            AgentApiError::CapabilityUnavailable { .. } => Some(0),
            _ => self.details().map(|details| details.status),
        }
    }

    /// The error code: the agent's, `capability_unavailable`, or a stream's end reason.
    pub fn code(&self) -> Option<&str> {
        match self {
            AgentApiError::CapabilityUnavailable { .. } => Some("capability_unavailable"),
            AgentApiError::StreamEnded { reason, .. } => reason.as_deref(),
            _ => self.details().and_then(|details| details.code.as_deref()),
        }
    }

    /// Whether the same call may succeed later (for a change: under the same idempotency key).
    pub fn retryable(&self) -> bool {
        match self {
            AgentApiError::StreamEnded { .. } => true,
            _ => self.details().is_some_and(|details| details.retryable),
        }
    }

    /// The `Idempotency-Key` the failed change carried, to send it again.
    pub fn idempotency_key(&self) -> Option<&str> {
        match self {
            AgentApiError::Timeout {
                idempotency_key, ..
            } => idempotency_key.as_deref(),
            _ => self
                .details()
                .and_then(|details| details.idempotency_key.as_deref()),
        }
    }

    /// The wait the agent asked for before a retry.
    pub fn retry_after(&self) -> Option<Duration> {
        self.details().and_then(|details| details.retry_after)
    }

    /// The scope an app token lacks (`app_token_scope_denied`).
    pub fn required_scope(&self) -> Option<&str> {
        match self {
            AgentApiError::PermissionDenied(details) => details
                .details
                .get("required_scope")
                .and_then(Value::as_str),
            _ => None,
        }
    }

    /// Where to read on after the agent ended the event stream.
    pub fn resume_since(&self) -> Option<&str> {
        match self {
            AgentApiError::StreamEnded { resume_since, .. } => resume_since.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn api(status: u16, message: impl Into<String>) -> Self {
        AgentApiError::Api(Box::new(AgentErrorDetails::new(
            status,
            message,
            default_retryable(status),
        )))
    }

    pub(crate) fn broken(message: &str) -> Self {
        AgentApiError::Unavailable(Box::new(AgentErrorDetails::new(0, message, true)))
    }

    pub(crate) fn stream_ended(line: Map<String, Value>) -> Self {
        let reason = line
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_string);
        let resume_since = line
            .get("resume_since")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        AgentApiError::StreamEnded {
            reason,
            resume_since,
            line,
        }
    }

    /// The error of a call that carried `key`: it names the key; a broken connection under a
    /// change that carried none and may not be sent again is not retryable.
    pub(crate) fn with_key(mut self, key: Option<String>, repeatable: bool) -> Self {
        if let AgentApiError::Unavailable(details) = &mut self {
            if details.status == 0 && details.retryable && key.is_none() && !repeatable {
                details.retryable = false;
                details.message = format!(
                    "{} This change carries no idempotency key: check its effect before sending it again.",
                    details.message
                );
                return self;
            }
        }
        if let Some(details) = self.details_mut() {
            details.idempotency_key = key;
        }
        self
    }
}

/// The error for an error answer of the agent: its variant follows the code, then the status.
pub(crate) fn agent_error(status: u16, raw: &[u8], retry_after: Option<Duration>) -> AgentApiError {
    let payload: Option<Value> = serde_json::from_slice(raw).ok();
    let nested = payload
        .as_ref()
        .and_then(|payload| payload.get("error"))
        .and_then(Value::as_object);
    let text_of = |name: &str| {
        nested
            .and_then(|nested| nested.get(name))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let code = text_of("code");
    let message = text_of("message");
    let retryable = nested
        .and_then(|nested| nested.get("retryable"))
        .and_then(Value::as_bool);
    let details = nested
        .and_then(|nested| nested.get("details"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let retry_after = retry_after.or_else(|| {
        details
            .get("retry_after_seconds")
            .and_then(Value::as_f64)
            .and_then(seconds_of)
    });
    // The agent answers every route it serves with a JSON error; a bare 404 or 405 comes from
    // its router: an agent too old to serve the route (or method) at all.
    let unserved = matches!(status, 404 | 405) && !payload.as_ref().is_some_and(Value::is_object);
    let message = message.unwrap_or_else(|| match &code {
        Some(code) => code.clone(),
        None if unserved => {
            "The local Beam agent does not serve this route; update the agent.".to_string()
        }
        None => format!("HTTP {status}"),
    });
    let details = AgentErrorDetails {
        status,
        code: code.clone(),
        message,
        retryable: retryable.unwrap_or_else(|| default_retryable(status)),
        details,
        retry_after,
        idempotency_key: None,
        body: Some(String::from_utf8_lossy(raw).into_owned()),
    };
    let by_code = code.as_deref().and_then(variant_of_code);
    let variant = by_code
        .or(if unserved {
            Some(AgentApiError::Unsupported as Variant)
        } else {
            None
        })
        .or_else(|| variant_of_status(status))
        .unwrap_or(if status >= 500 {
            AgentApiError::Server
        } else {
            AgentApiError::Api
        });
    variant(Box::new(details))
}

type Variant = fn(Box<AgentErrorDetails>) -> AgentApiError;

fn variant_of_code(code: &str) -> Option<Variant> {
    Some(match code {
        "invalid_argument" | "invalid_request" => AgentApiError::BadRequest,
        "unauthenticated" | "api_key_invalid" | "app_token_required" | "app_token_invalid"
        | "app_token_expired" => AgentApiError::Authentication,
        "insufficient_credits" => AgentApiError::InsufficientCredits,
        "permission_denied"
        | "organization_blocked"
        | "billing_account_not_linked"
        | "permission_required"
        | "app_token_scope_denied"
        | "app_token_room_denied"
        | "app_token_route_not_allowed" => AgentApiError::PermissionDenied,
        "not_found" | "room_not_found" => AgentApiError::NotFound,
        "conflict"
        | "idempotency_conflict"
        | "stale_authorization_epoch"
        | "stale_channel_revision"
        | "replayed"
        | "message_idempotency_conflict" => AgentApiError::Conflict,
        "expired" => AgentApiError::Expired,
        "resource_exhausted" => AgentApiError::RateLimit,
        "unavailable" => AgentApiError::Unavailable,
        "protocol_incompatible"
        | "btr_protocol_incompatible"
        | "btr_capability_unavailable"
        | "btr_persistence_protocol_incompatible" => AgentApiError::Unsupported,
        "internal" => AgentApiError::Server,
        _ => return None,
    })
}

fn variant_of_status(status: u16) -> Option<Variant> {
    Some(match status {
        400 | 413 | 422 => AgentApiError::BadRequest,
        401 => AgentApiError::Authentication,
        402 => AgentApiError::InsufficientCredits,
        403 => AgentApiError::PermissionDenied,
        404 => AgentApiError::NotFound,
        409 => AgentApiError::Conflict,
        410 => AgentApiError::Expired,
        426 | 501 => AgentApiError::Unsupported,
        429 => AgentApiError::RateLimit,
        503 | 504 => AgentApiError::Unavailable,
        _ => return None,
    })
}

fn default_retryable(status: u16) -> bool {
    matches!(status, 429 | 503 | 504)
}

/// A wait of `seconds`; none for a negative, infinite or not-a-number value, or one beyond
/// what a `Duration` holds.
fn seconds_of(seconds: f64) -> Option<Duration> {
    Duration::try_from_secs_f64(seconds).ok()
}

/// The wait of a `Retry-After` header: delay seconds, or an HTTP date (from `now`).
pub(crate) fn retry_after(value: Option<&str>, now: SystemTime) -> Option<Duration> {
    let text = value?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(seconds) = text.parse::<f64>() {
        let digits = text.replacen('.', "", 1);
        let plain = !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit());
        return if plain { seconds_of(seconds) } else { None };
    }
    let at = httpdate::parse_http_date(text).ok()?;
    let wait = at.duration_since(now).unwrap_or_default();
    // Whole seconds, rounded up, as the agent counts them.
    let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
    Some(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_reads_seconds_or_a_date_and_ignores_what_no_wait_holds() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        assert_eq!(retry_after(Some("7"), now), Some(Duration::from_secs(7)));
        assert_eq!(
            retry_after(Some(" 1.5 "), now),
            Some(Duration::from_millis(1500))
        );
        let later = httpdate::fmt_http_date(now + Duration::from_secs(30));
        assert_eq!(
            retry_after(Some(&later), now),
            Some(Duration::from_secs(30))
        );
        for value in [
            "99999999999999999999",
            "1e20",
            "-1",
            "inf",
            "NaN",
            "",
            "soon",
        ] {
            assert_eq!(retry_after(Some(value), now), None, "{value}");
        }
        assert_eq!(retry_after(None, now), None);
    }

    #[test]
    fn an_error_without_a_usable_retry_after_keeps_its_other_details() {
        for seconds in ["1e20", "-3", "1.9e19"] {
            let raw = format!(
                r#"{{"error":{{"code":"resource_exhausted","message":"slow","details":{{"retry_after_seconds":{seconds}}}}}}}"#
            );
            let error = agent_error(429, raw.as_bytes(), None);
            assert!(matches!(error, AgentApiError::RateLimit(_)), "{error:?}");
            assert_eq!(error.retry_after(), None, "{seconds}");
            assert_eq!(error.code(), Some("resource_exhausted"));
        }
        let raw = br#"{"error":{"code":"resource_exhausted","message":"slow","details":{"retry_after_seconds":2.5}}}"#;
        assert_eq!(
            agent_error(429, raw, None).retry_after(),
            Some(Duration::from_millis(2500))
        );
    }
}
