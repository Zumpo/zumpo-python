from __future__ import annotations

import hashlib
import hmac
import json
import re
import time
from typing import Any, Mapping, Optional, Sequence, Union

from ._errors import ZumpoSignatureError
from ._generated import (
    DEFAULT_TOLERANCE_SECONDS,
    WEBHOOK_SIGNATURE_HEADER,
    WEBHOOK_TIMESTAMP_HEADER,
)

# Mirrors @zumpo/sdk webhook verification. Signature is
# HMAC-SHA256(f"{timestamp}.{raw_body}") in lowercase hex, timestamp in unix
# SECONDS, checked against an absolute tolerance window.

_SIGNATURE_RE = re.compile(r"^[0-9a-f]{64}$")

HeaderValue = Union[str, Sequence[str], None]


def verify_webhook_signature(
    *, secret: str, timestamp_seconds: int, raw_body: Union[str, bytes], signature: str
) -> bool:
    # Format first: a malformed value is rejected before any HMAC work.
    if not _SIGNATURE_RE.match(signature):
        return False
    body = raw_body if isinstance(raw_body, bytes) else raw_body.encode("utf-8")
    expected = hmac.new(
        secret.encode("utf-8"),
        str(timestamp_seconds).encode("ascii") + b"." + body,
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(expected, signature)


def _header(headers: Mapping[str, HeaderValue], name: str) -> str:
    # Header names are case-insensitive and not every framework lowercases them.
    for key, value in headers.items():
        if key.lower() != name:
            continue
        single = value if isinstance(value, str) or value is None else (value[0] if value else None)
        if isinstance(single, str) and single != "":
            return single
    raise ZumpoSignatureError(f"Missing {name} header.")


def construct_webhook_event(
    *,
    raw_body: Union[str, bytes],
    headers: Mapping[str, HeaderValue],
    secret: str,
    now: Optional[float] = None,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> Any:
    """Verify a webhook request and return the parsed event.

    ``raw_body`` must be the exact bytes received. A body that was parsed and
    re-serialised may reorder keys or change whitespace and will not verify.
    """
    signature = _header(headers, WEBHOOK_SIGNATURE_HEADER)
    raw_timestamp = _header(headers, WEBHOOK_TIMESTAMP_HEADER)
    if not re.fullmatch(r"-?\d+", raw_timestamp):
        raise ZumpoSignatureError("The webhook timestamp header is malformed.")
    timestamp_seconds = int(raw_timestamp)

    now_seconds = int(now if now is not None else time.time())
    # Absolute difference: a one-sided check would let a sender with a clock
    # set ahead keep a signature valid forever.
    if abs(now_seconds - timestamp_seconds) > tolerance_seconds:
        raise ZumpoSignatureError("The webhook timestamp is outside the tolerance window.")

    if not verify_webhook_signature(
        secret=secret,
        timestamp_seconds=timestamp_seconds,
        raw_body=raw_body,
        signature=signature,
    ):
        raise ZumpoSignatureError("The webhook signature does not match.")

    # Parse only after verification: never feed an unverified body to the parser.
    try:
        return json.loads(raw_body)
    except ValueError as error:
        raise ZumpoSignatureError("The webhook body is not valid JSON.") from error
