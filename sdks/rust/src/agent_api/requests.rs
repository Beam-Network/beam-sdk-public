//! The arguments the contract leaves to the client: times and cursors, retention, query
//! options of listens, history, events, the inbox and incoming requests, and messages.

use std::time::{Duration, SystemTime};

use base64::Engine as _;

use super::generated::models;
use super::wire;

/// Where a read starts: a cursor the agent gave (a publication or event ID, or a duration ago
/// such as `15m` where the operation takes one), or a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Since {
    /// A publication ID, an event ID, or a duration ago (`15m`), sent as it is.
    Cursor(String),
    /// A time, sent as RFC 3339 in UTC: between the years 1 and 9999, any other is refused
    /// ([`AgentApiError::InvalidArgument`](super::AgentApiError::InvalidArgument)).
    Time(SystemTime),
}

impl Since {
    /// The `since` query value, or the refusal of a time RFC 3339 cannot write.
    pub(crate) fn query_text(&self) -> Result<String, String> {
        match self {
            Since::Cursor(cursor) => Ok(cursor.clone()),
            Since::Time(time) => wire::rfc3339(*time)
                .ok_or_else(|| "since is a time between the years 1 and 9999.".to_string()),
        }
    }
}

impl From<&str> for Since {
    fn from(cursor: &str) -> Self {
        Since::Cursor(cursor.to_string())
    }
}

impl From<String> for Since {
    fn from(cursor: String) -> Self {
        Since::Cursor(cursor)
    }
}

impl From<SystemTime> for Since {
    fn from(time: SystemTime) -> Self {
        Since::Time(time)
    }
}

/// Whether the agent keeps the messages of a channel, and whose copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Retention {
    /// Nothing is kept (`none`): a live message only.
    LiveOnly,
    /// The sender's agent keeps what it publishes (`sender_local`).
    SenderLocal,
    /// The receiving agent keeps what it receives (`receiver_local`; the channel must allow it).
    ReceiverLocal,
}

impl Retention {
    /// The contract's name of the mode.
    pub fn as_str(self) -> &'static str {
        match self {
            Retention::LiveOnly => "none",
            Retention::SenderLocal => "sender_local",
            Retention::ReceiverLocal => "receiver_local",
        }
    }
}

/// A persistence selection: the mode and, for a kept one, its backend (`local-encrypted` by
/// default).
pub(crate) fn selection(
    retention: Retention,
    backend: Option<&str>,
) -> Result<(String, Option<String>), String> {
    match retention {
        Retention::LiveOnly => match backend {
            Some(_) => Err("Live-only retention takes no persistence backend.".to_string()),
            None => Ok(("none".to_string(), None)),
        },
        kept => {
            let backend = backend
                .map(str::trim)
                .filter(|backend| !backend.is_empty())
                .unwrap_or("local-encrypted");
            Ok((kept.as_str().to_string(), Some(backend.to_string())))
        }
    }
}

/// The messages an event stream or an inbox read keeps by mention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mentions {
    /// Only what mentions this member (`me`).
    Me,
}

impl Mentions {
    /// The contract's name of the filter.
    pub fn as_str(self) -> &'static str {
        match self {
            Mentions::Me => "me",
        }
    }
}

/// The options of [`listen_messages`](super::BeamLocalAgentClient::listen_messages).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListenQuery {
    /// `ReceiverLocal` makes the agent keep what it receives (the channel must allow it).
    pub retention: Option<Retention>,
    /// The backend of a kept retention (`local-encrypted` by default).
    pub persistence_backend: Option<String>,
    /// The kept messages come first, then the live ones.
    pub history: Option<bool>,
    /// Replays the kept messages after a publication ID, or a time, first.
    pub since: Option<Since>,
    /// On a `total` ordering channel, replays the coordinator log after this channel sequence,
    /// in order, before live messages.
    pub since_seq: Option<i64>,
    pub relay_id: Option<String>,
    pub standby_relay_id: Option<String>,
    pub replace_primary: Option<bool>,
}

/// The options of [`get_channel_history`](super::BeamLocalAgentClient::get_channel_history).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HistoryQuery {
    /// A publication ID, or a time.
    pub since: Option<Since>,
    /// On a `total` ordering channel, a channel sequence.
    pub since_seq: Option<i64>,
    /// The page size, at least 1.
    pub limit: Option<i64>,
}

/// The options of [`listen_whispers`](super::BeamLocalAgentClient::listen_whispers).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WhisperListenQuery {
    /// Keeps one sender's whispers.
    pub member_id: Option<String>,
    pub history: Option<bool>,
    /// A time, not a publication ID.
    pub since: Option<Since>,
}

/// The options of [`list_whisper_history`](super::BeamLocalAgentClient::list_whisper_history).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WhisperHistoryQuery {
    /// A whisper event ID, a time, or a duration ago such as `15m`.
    pub since: Option<Since>,
    /// At least 1.
    pub limit: Option<i64>,
}

/// The options of [`stream_events`](super::BeamLocalAgentClient::stream_events).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventStreamQuery {
    /// Keeps these rooms' events (a non-empty list).
    pub rooms: Option<Vec<String>>,
    /// Keeps these event types (a non-empty list).
    pub types: Option<Vec<String>>,
    pub mentions: Option<Mentions>,
    /// An event ID, a time, or a duration ago such as `15m`: replays the kept messages and
    /// whispers first.
    pub since: Option<Since>,
}

/// The options of [`read_event_inbox`](super::BeamLocalAgentClient::read_event_inbox).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventInboxQuery {
    /// How long the read long-polls (at most a day); it comes on top of the call's timeout.
    pub wait: Option<Duration>,
    /// At least 1.
    pub limit: Option<i64>,
    pub mentions: Option<Mentions>,
    pub whispers: Option<bool>,
    /// Keeps these rooms' events (a non-empty list).
    pub rooms: Option<Vec<String>>,
    pub since: Option<Since>,
}

/// The options of [`incoming_requests`](super::BeamLocalAgentClient::incoming_requests).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncomingQuery {
    /// Keeps these methods' requests (a non-empty list).
    pub methods: Option<Vec<String>>,
    /// Seconds the long poll waits for the first request (30 by default); the wait comes on top
    /// of the call's timeout.
    pub wait: Option<u32>,
    /// The most requests answered at once.
    pub max: Option<i64>,
}

/// The options of [`delete_state_key`](super::BeamLocalAgentClient::delete_state_key).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteStateKeyQuery {
    /// Deletes only at this version.
    pub if_version: Option<i64>,
    /// The operation's ID, to read its outcome again.
    pub op_id: Option<String>,
    /// How long the agent waits for the outcome (30 s by default, on top of the call's
    /// timeout).
    pub wait_ms: Option<i64>,
}

/// A list filter as one query value: a non-empty list of values without commas.
pub(crate) fn list_filter(values: &Option<Vec<String>>) -> Result<Option<String>, String> {
    let Some(values) = values else {
        return Ok(None);
    };
    if values.is_empty() {
        return Err(
            "A list filter is a non-empty list; leave it out to keep everything.".to_string(),
        );
    }
    for value in values {
        if value.trim().is_empty() || value.contains(',') {
            return Err("Each entry of a list is one non-empty value without a comma.".to_string());
        }
    }
    Ok(Some(values.join(",")))
}

/// One message to publish: text (`text/plain`) or bytes (`application/octet-stream`, sent in
/// base64: the agent reads requests of at most 1 MiB), with the publication's options.
///
/// ```
/// use beam_network_sdk::agent_api::{Message, Retention};
///
/// let message = Message::text("@grace done")
///     .kind("task.done")
///     .mentions(["grace"])
///     .retention(Retention::SenderLocal);
/// # let _ = message;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    content: Content,
    content_type: Option<String>,
    retention: Retention,
    persistence_backend: Option<String>,
    request: models::PublishRequest,
}

#[derive(Debug, Clone, PartialEq)]
enum Content {
    Text(String),
    Bytes(Vec<u8>),
}

impl Message {
    /// A text message (`text/plain` unless [`content_type`](Self::content_type) says
    /// otherwise).
    pub fn text(text: impl Into<String>) -> Self {
        Self::new(Content::Text(text.into()))
    }

    /// A binary message (`application/octet-stream` unless
    /// [`content_type`](Self::content_type) says otherwise).
    pub fn bytes(data: impl Into<Vec<u8>>) -> Self {
        Self::new(Content::Bytes(data.into()))
    }

    fn new(content: Content) -> Self {
        Message {
            content,
            content_type: None,
            retention: Retention::LiveOnly,
            persistence_backend: None,
            request: models::PublishRequest::default(),
        }
    }

    /// The content type.
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// Whether the sender's agent keeps the message (`LiveOnly` by default).
    pub fn retention(mut self, retention: Retention) -> Self {
        self.retention = retention;
        self
    }

    /// The backend of a kept retention (`local-encrypted` by default).
    pub fn persistence_backend(mut self, backend: impl Into<String>) -> Self {
        self.persistence_backend = Some(backend.into());
        self
    }

    pub fn hop(mut self, hop: i64) -> Self {
        self.request.hop = Some(hop);
        self
    }

    pub fn relay_id(mut self, relay_id: impl Into<String>) -> Self {
        self.request.relay_id = Some(relay_id.into());
        self
    }

    /// Envelope v2: the message's kind, such as `task.done`.
    pub fn kind(mut self, kind: impl Into<String>) -> Self {
        self.request.kind = Some(kind.into());
        self
    }

    /// Envelope v2: the schema of the content, such as `acme/task@1`.
    pub fn schema_ref(mut self, schema_ref: impl Into<String>) -> Self {
        self.request.schema_ref = Some(schema_ref.into());
        self
    }

    /// Envelope v2: the publication this message answers.
    pub fn reply_to(mut self, publication_id: impl Into<String>) -> Self {
        self.request.reply_to_publication_id = Some(publication_id.into());
        self
    }

    /// Envelope v2: the first publication of the thread.
    pub fn thread_root(mut self, publication_id: impl Into<String>) -> Self {
        self.request.thread_root_publication_id = Some(publication_id.into());
        self
    }

    /// Envelope v2: the members mentioned (member IDs or handles). Left out, the agent reads
    /// them from the text; an empty list mentions nobody.
    pub fn mentions<I, S>(mut self, mentions: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.request.mentions = Some(mentions.into_iter().map(Into::into).collect());
        self
    }

    /// Envelope v2: a correlation ID.
    pub fn correlation_id(mut self, correlation_id: impl Into<String>) -> Self {
        self.request.correlation_id = Some(correlation_id.into());
        self
    }

    /// Envelope v2: an edit, a delete or a reaction of another publication.
    pub fn relates_to(mut self, relates_to: models::RelatesTo) -> Self {
        self.request.relates_to = Some(relates_to);
        self
    }

    /// `Auto` (v2 when an envelope v2 field is set), `V2` (also seals the content type) or
    /// `V1` (refuses them).
    pub fn envelope(mut self, envelope: models::PublishRequestEnvelope) -> Self {
        self.request.envelope = Some(envelope);
        self
    }

    /// The contract's request for this message.
    pub fn into_request(self) -> Result<models::PublishRequest, String> {
        let mut request = self.request;
        let (default_type, literal, payload) = match self.content {
            Content::Text(text) => {
                if text.is_empty() {
                    return Err("A message needs at least one character.".to_string());
                }
                ("text/plain", Some(text), None)
            }
            Content::Bytes(data) => {
                if data.is_empty() {
                    return Err("A message needs at least one byte.".to_string());
                }
                (
                    "application/octet-stream",
                    None,
                    Some(base64::engine::general_purpose::STANDARD.encode(data)),
                )
            }
        };
        request.literal = literal;
        request.payload_base64 = payload;
        request.content_type = Some(
            self.content_type
                .unwrap_or_else(|| default_type.to_string()),
        );
        let (mode, backend_ref) = selection(self.retention, self.persistence_backend.as_deref())?;
        request.persistence = Some(models::PersistenceSelection {
            mode: Some(mode),
            backend_ref,
            ..Default::default()
        });
        Ok(request)
    }
}

impl From<&str> for Message {
    fn from(text: &str) -> Self {
        Message::text(text)
    }
}

impl From<String> for Message {
    fn from(text: String) -> Self {
        Message::text(text)
    }
}

impl From<&[u8]> for Message {
    fn from(data: &[u8]) -> Self {
        Message::bytes(data)
    }
}

impl From<Vec<u8>> for Message {
    fn from(data: Vec<u8>) -> Self {
        Message::bytes(data)
    }
}

impl From<&str> for models::WhisperRequest {
    /// A text whisper (`text/plain`).
    fn from(text: &str) -> Self {
        models::WhisperRequest {
            text: Some(text.to_string()),
            payload_base64: None,
            content_type: Some("text/plain".to_string()),
        }
    }
}

impl From<String> for models::WhisperRequest {
    /// A text whisper (`text/plain`).
    fn from(text: String) -> Self {
        models::WhisperRequest {
            text: Some(text),
            payload_base64: None,
            content_type: Some("text/plain".to_string()),
        }
    }
}

impl From<&[u8]> for models::WhisperRequest {
    /// A binary whisper (`application/octet-stream`, in base64).
    fn from(data: &[u8]) -> Self {
        models::WhisperRequest {
            text: None,
            payload_base64: Some(base64::engine::general_purpose::STANDARD.encode(data)),
            content_type: Some("application/octet-stream".to_string()),
        }
    }
}

impl From<Vec<u8>> for models::WhisperRequest {
    /// A binary whisper (`application/octet-stream`, in base64).
    fn from(data: Vec<u8>) -> Self {
        models::WhisperRequest::from(data.as_slice())
    }
}

impl From<&str> for models::JoinRoomRequest {
    /// A join with an invitation token.
    fn from(invitation_token: &str) -> Self {
        models::JoinRoomRequest {
            invitation_token: invitation_token.to_string(),
            ..Default::default()
        }
    }
}

impl From<&str> for models::EventInboxAckRequest {
    /// An ack up to an event ID (a batch's `next_ack`).
    fn from(event_id: &str) -> Self {
        models::EventInboxAckRequest {
            event_id: event_id.to_string(),
            ..Default::default()
        }
    }
}

impl From<&str> for models::MoveWebhookHostRequest {
    /// A move to another host member.
    fn from(host_member_id: &str) -> Self {
        models::MoveWebhookHostRequest {
            host_member_id: host_member_id.to_string(),
        }
    }
}
