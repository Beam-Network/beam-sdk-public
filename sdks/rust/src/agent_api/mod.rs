//! The Beam Agent API: the local Beam agent's versioned HTTP API (Rooms).
//!
//! [`BeamLocalAgentClient`] has one method per operation of the contract
//! (`specs/agent-api/openapi.json`), named after its `operationId` in snake case, plus helpers
//! ([`publish`](BeamLocalAgentClient::publish), [`listen`](BeamLocalAgentClient::listen),
//! [`history`](BeamLocalAgentClient::history),
//! [`history_pages`](BeamLocalAgentClient::history_pages),
//! [`request`](BeamLocalAgentClient::request),
//! [`connect_with_invitation`](BeamLocalAgentClient::connect_with_invitation)). [`models`] has
//! one type per schema of the contract; [`AGENT_API_OPERATIONS`] describes each operation.
//!
//! ```no_run
//! use beam_network_sdk::agent_api::{models, BeamLocalAgentClient, ListenQuery};
//! use futures_util::StreamExt;
//!
//! # async fn run() -> Result<(), beam_network_sdk::agent_api::AgentApiError> {
//! let agent = BeamLocalAgentClient::new()?;
//! let record = agent
//!     .create_room(&models::CreateRoomRequest {
//!         api_key: std::env::var("BEAM_API_KEY").unwrap_or_default(),
//!         ..Default::default()
//!     })
//!     .await?;
//! let room_id = record.room.map(|room| room.room_id).unwrap_or_default();
//! let created = agent
//!     .create_channel(
//!         &room_id,
//!         &models::CreateChannelRequest {
//!             name: Some("chat".to_string()),
//!             kind: Some("message".to_string()),
//!             ..Default::default()
//!         },
//!     )
//!     .await?;
//! let channel_id = created.channel.map(|channel| channel.channel_id).unwrap_or_default();
//! agent.publish(&room_id, &channel_id, "hello").await?;
//! let mut messages = agent
//!     .listen(&room_id, &channel_id, &ListenQuery::default())
//!     .await?;
//! while let Some(message) = messages.next().await {
//!     println!("{:?}", message?.text);
//! }
//! # Ok(())
//! # }
//! ```

mod client;
mod error;
mod generated;
mod provenance;
mod requests;
mod stream;
mod transport;
mod wire;

pub use client::{
    AgentCall, BeamLocalAgentClient, BeamLocalAgentClientOptions, RawCall, DEFAULT_TIMEOUT,
    ROOM_STREAM_PROTOCOL,
};
pub use error::{AgentApiError, AgentErrorDetails};
pub use generated::models;
pub use generated::operations::{
    agent_api_operation, AgentApiOperation, Stability, AGENT_API_CONTRACT_VERSION,
    AGENT_API_OPERATIONS, AGENT_API_VERSION,
};
pub use provenance::{
    is_unverified_content, message_provenance, DeliveredMessage, MessageProvenance,
};
pub use requests::{
    DeleteStateKeyQuery, EventInboxQuery, EventStreamQuery, HistoryQuery, IncomingQuery,
    ListenQuery, Mentions, Message, Retention, Since, WhisperHistoryQuery, WhisperListenQuery,
};
pub use stream::{AgentStream, ObjectDownload, RoomStream};
pub use transport::{default_socket_path, is_loopback_host, loopback_url, AGENT_SOCKET_ENV};
