"""Public surface of the endpoints module."""

from relay_box.modules.endpoints.repository import (
    get_endpoint_health_map,
    list_matching_active_endpoints,
)
from relay_box.modules.endpoints.schemas import (
    CircuitUpdateResult,
    DestinationChangedHook,
    EndpointDeliveryCredentials,
    EndpointError,
    EndpointHealth,
    EndpointMatch,
    EndpointMutationResult,
    EndpointPage,
    EndpointResumedHook,
    EndpointStatus,
    EndpointView,
)
from relay_box.modules.endpoints.service import (
    EndpointService,
    etag,
    get_endpoint_for_delivery_claim,
    purge_expired_previous_secrets,
    record_endpoint_delivery_outcome,
    revoke_previous_secret,
)

__all__ = [
    "CircuitUpdateResult",
    "DestinationChangedHook",
    "EndpointDeliveryCredentials",
    "EndpointError",
    "EndpointHealth",
    "EndpointMatch",
    "EndpointMutationResult",
    "EndpointPage",
    "EndpointResumedHook",
    "EndpointService",
    "EndpointStatus",
    "EndpointView",
    "etag",
    "get_endpoint_for_delivery_claim",
    "get_endpoint_health_map",
    "list_matching_active_endpoints",
    "purge_expired_previous_secrets",
    "record_endpoint_delivery_outcome",
    "revoke_previous_secret",
]
