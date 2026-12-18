"""Official Python client for the zumpo social publishing API."""

from ._async_client import AsyncZumpoClient
from ._client import ZumpoClient
from ._errors import (
    ZumpoApiError,
    ZumpoConnectionError,
    ZumpoError,
    ZumpoJobError,
    ZumpoSignatureError,
)
from ._generated import (
    OPERATIONS,
    WEBHOOK_EVENT_ID_HEADER,
    WEBHOOK_SIGNATURE_HEADER,
    WEBHOOK_TIMESTAMP_HEADER,
    Operation,
    OperationId,
)
from ._resources import RESOURCE_OPERATIONS
from ._version import __version__
from ._webhooks import construct_webhook_event, verify_webhook_signature

__all__ = [
    "AsyncZumpoClient",
    "OPERATIONS",
    "RESOURCE_OPERATIONS",
    "WEBHOOK_EVENT_ID_HEADER",
    "WEBHOOK_SIGNATURE_HEADER",
    "WEBHOOK_TIMESTAMP_HEADER",
    "Operation",
    "OperationId",
    "ZumpoApiError",
    "ZumpoClient",
    "ZumpoConnectionError",
    "ZumpoError",
    "ZumpoJobError",
    "ZumpoSignatureError",
    "__version__",
    "construct_webhook_event",
    "verify_webhook_signature",
]
