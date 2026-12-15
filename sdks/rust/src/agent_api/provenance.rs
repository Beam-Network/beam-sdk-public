//! Where a delivered message's content comes from, and whether the agent authenticated it.

use serde_json::{Map, Value};

use super::generated::models;

/// The provenance of a delivered message (a live message, a kept one, a whisper).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageProvenance {
    /// True when the agent opened the content from an authenticated MLS delivery or log
    /// record; false when a keeper served it and the agent could not authenticate it (the
    /// bytes are the keeper's word); None when the agent did not say (an agent before the Room
    /// platform's keeper, whose messages come from authenticated deliveries only).
    pub verified: Option<bool>,
    /// The keeper that served the content, when one did.
    pub keeper_member_id: Option<String>,
    /// 2 for a message envelope v2 (its content type and payload are the envelope's inner
    /// ones), else 1.
    pub envelope_version: i64,
    /// `sender` (the envelope v2 list) or `text` (read from the text).
    pub mentions_source: Option<String>,
}

/// A delivered message: the fields its provenance comes from.
pub trait DeliveredMessage {
    /// `content_verified`.
    fn content_verified(&self) -> Option<bool>;
    /// `source.kind` and `source.member_id`.
    fn source(&self) -> Option<(&str, &str)>;
    /// `envelope_version`.
    fn envelope_version(&self) -> Option<i64>;
    /// `mentions_source`.
    fn mentions_source(&self) -> Option<&str> {
        None
    }
}

macro_rules! delivered {
    ($($model:ident),* ; $($with_mentions:ident),*) => {
        $(
            impl DeliveredMessage for models::$model {
                fn content_verified(&self) -> Option<bool> {
                    self.content_verified
                }
                fn source(&self) -> Option<(&str, &str)> {
                    self.source.as_ref().map(|source| (source.kind.as_str(), source.member_id.as_str()))
                }
                fn envelope_version(&self) -> Option<i64> {
                    self.envelope_version
                }
            }
        )*
        $(
            impl DeliveredMessage for models::$with_mentions {
                fn content_verified(&self) -> Option<bool> {
                    self.content_verified
                }
                fn source(&self) -> Option<(&str, &str)> {
                    self.source.as_ref().map(|source| (source.kind.as_str(), source.member_id.as_str()))
                }
                fn envelope_version(&self) -> Option<i64> {
                    self.envelope_version
                }
                fn mentions_source(&self) -> Option<&str> {
                    self.mentions_source.as_deref()
                }
            }
        )*
    };
}

delivered!(Delivery, HistoryMessage, WhisperDelivery; HistoryMessageDelivery, MessageDelivery, WhisperHistoryEntry, WhisperMessage);

impl DeliveredMessage for Map<String, Value> {
    fn content_verified(&self) -> Option<bool> {
        self.get("content_verified").and_then(Value::as_bool)
    }

    fn source(&self) -> Option<(&str, &str)> {
        let source = self.get("source")?.as_object()?;
        Some((
            source.get("kind")?.as_str()?,
            source
                .get("member_id")
                .and_then(Value::as_str)
                .unwrap_or(""),
        ))
    }

    fn envelope_version(&self) -> Option<i64> {
        self.get("envelope_version").and_then(Value::as_i64)
    }

    fn mentions_source(&self) -> Option<&str> {
        self.get("mentions_source").and_then(Value::as_str)
    }
}

/// The provenance of a delivered message (a model or its JSON object), from its
/// `content_verified`, `source` and envelope fields.
pub fn message_provenance(message: &impl DeliveredMessage) -> MessageProvenance {
    let keeper = match message.source() {
        Some(("keeper", member_id)) => Some(member_id.to_string()),
        _ => None,
    };
    MessageProvenance {
        verified: message.content_verified(),
        keeper_member_id: keeper,
        envelope_version: message.envelope_version().unwrap_or(1),
        mentions_source: message.mentions_source().map(str::to_string),
    }
}

/// Whether the content is the word of a keeper the agent could not authenticate
/// (`content_verified` false). An absent field is not unverified: an older agent leaves it
/// out.
pub fn is_unverified_content(message: &impl DeliveredMessage) -> bool {
    message.content_verified() == Some(false)
}
