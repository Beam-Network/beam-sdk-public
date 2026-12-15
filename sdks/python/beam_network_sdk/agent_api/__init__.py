"""The Beam Agent API: the local Beam agent's versioned HTTP API, from Python.

``BeamLocalAgentClient`` has one method per operation of the contract
(``specs/agent-api/openapi.json``), named after its ``operationId`` in snake case. ``models`` has
one pydantic model per schema of the contract; ``AGENT_API_OPERATIONS`` describes each operation.
"""

from beam_network_sdk.agent_api import models
from beam_network_sdk.agent_api.client import (
    AGENT_SOCKET_ENV,
    DEFAULT_TIMEOUT,
    ROOM_STREAM_PROTOCOL,
    BeamLocalAgentClient,
    ObjectDownload,
    default_socket_path,
    is_loopback_host,
    loopback_url,
)
from beam_network_sdk.agent_api.errors import (
    AgentAPIError,
    AgentAuthenticationError,
    AgentBadRequestError,
    AgentCapabilityUnavailableError,
    AgentConflictError,
    AgentExpiredError,
    AgentInsufficientCreditsError,
    AgentNotFoundError,
    AgentPermissionDeniedError,
    AgentRateLimitError,
    AgentServerError,
    AgentStreamEndedError,
    AgentTimeoutError,
    AgentUnavailableError,
    AgentUnsupportedError,
    LocalAgentUnavailableError,
)
from beam_network_sdk.agent_api.operations import (
    AGENT_API_CONTRACT_VERSION,
    AGENT_API_OPERATIONS,
    AGENT_API_VERSION,
    AgentApiOperation,
)
from beam_network_sdk.agent_api.provenance import (
    MessageProvenance,
    is_unverified_content,
    message_provenance,
)
from beam_network_sdk.agent_api.stream import AgentStream, RoomStream

__all__ = [
    "AGENT_API_CONTRACT_VERSION",
    "AGENT_API_OPERATIONS",
    "AGENT_API_VERSION",
    "AGENT_SOCKET_ENV",
    "DEFAULT_TIMEOUT",
    "AgentAPIError",
    "AgentApiOperation",
    "AgentAuthenticationError",
    "AgentBadRequestError",
    "AgentCapabilityUnavailableError",
    "AgentConflictError",
    "AgentExpiredError",
    "AgentInsufficientCreditsError",
    "AgentNotFoundError",
    "AgentPermissionDeniedError",
    "AgentRateLimitError",
    "AgentServerError",
    "AgentStream",
    "AgentStreamEndedError",
    "AgentTimeoutError",
    "AgentUnavailableError",
    "AgentUnsupportedError",
    "BeamLocalAgentClient",
    "LocalAgentUnavailableError",
    "MessageProvenance",
    "ObjectDownload",
    "ROOM_STREAM_PROTOCOL",
    "RoomStream",
    "default_socket_path",
    "is_loopback_host",
    "is_unverified_content",
    "loopback_url",
    "message_provenance",
    "models",
]
