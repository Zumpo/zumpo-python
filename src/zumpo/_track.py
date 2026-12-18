from __future__ import annotations

import math
import os
import re
import time
import uuid
from datetime import datetime
from typing import Any, Dict, Mapping, NamedTuple, Optional, Sequence, Union

# Mirrors @zumpo/sdk track(): validates inputs before any network call so
# pre-hashed PII (SHA-256) or millisecond timestamps are caught immediately.

_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")
MAX_UNIX_SECONDS = 9_999_999_999

# Direct EventUserDto wire keys plus Pythonic snake_case aliases.
_USER_FIELD_MAP: Dict[str, str] = {
    "city": "city",
    "country": "country",
    "dob": "dob",
    "email": "email",
    "externalId": "externalId",
    "external_id": "externalId",
    "firstName": "firstName",
    "first_name": "firstName",
    "gender": "gender",
    "ipAddress": "ipAddress",
    "ip_address": "ipAddress",
    "lastName": "lastName",
    "last_name": "lastName",
    "leadId": "leadId",
    "lead_id": "leadId",
    "phone": "phone",
    "state": "state",
    "userAgent": "userAgent",
    "user_agent": "userAgent",
    "visitorId": "visitorId",
    "visitor_id": "visitorId",
    "zip": "zip",
}

# Flat click ID keys accepted directly on `user` and merged into `user.clickIds`.
_CLICK_ID_KEYS = frozenset(
    {
        "adct",
        "adroll_fpc",
        "alart",
        "aleid",
        "awc",
        "axwrt",
        "dclid",
        "epik",
        "fbc",
        "fbp",
        "gbraid",
        "gclid",
        "irclickid",
        "li_fat_id",
        "msclkid",
        "ndclid",
        "ob_click_id",
        "qclid",
        "rdt_cid",
        "rdt_uuid",
        "sccid",
        "scid",
        "tblci",
        "tdid",
        "ttclid",
        "ttp",
        "twclid",
        "uid2",
        "uid2Token",
        "wbraid",
    }
)


class BuiltTrackRequest(NamedTuple):
    event_id: str
    body: Dict[str, Any]
    idempotency_key: str


def _resolve_event_time(event_time: Optional[Union[int, float, datetime]]) -> int:
    if event_time is None:
        return int(time.time())
    if isinstance(event_time, datetime):
        return int(event_time.timestamp())
    if isinstance(event_time, bool) or not isinstance(event_time, (int, float)):
        raise ValueError(
            "event_time must be a finite Unix timestamp in seconds or a datetime."
        )
    if not math.isfinite(event_time):
        raise ValueError(
            "event_time must be a finite Unix timestamp in seconds or a datetime."
        )
    if event_time > MAX_UNIX_SECONDS:
        raise ValueError(
            "event_time exceeds 9_999_999_999 and looks like milliseconds. "
            "Pass Unix seconds or a datetime instance."
        )
    return int(event_time)


def _build_event_user(user: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    if not user:
        return {}

    email = user.get("email")
    if isinstance(email, str) and _SHA256_HEX_RE.match(email.strip()):
        raise ValueError(
            "user['email'] looks like a 64-character SHA-256 hex digest. "
            "Pass the raw email; Zumpo normalizes and hashes identifiers per platform."
        )
    phone = user.get("phone")
    if isinstance(phone, str) and _SHA256_HEX_RE.match(phone.strip()):
        raise ValueError(
            "user['phone'] looks like a 64-character SHA-256 hex digest. "
            "Pass the raw phone number; Zumpo normalizes and hashes identifiers per platform."
        )

    result: Dict[str, Any] = {}
    for source_key, wire_key in _USER_FIELD_MAP.items():
        val = user.get(source_key)
        if val is not None and wire_key not in result:
            result[wire_key] = val

    if "ipAddress" not in result and user.get("ip") is not None:
        result["ipAddress"] = user["ip"]

    click_ids: Dict[str, Any] = {}
    nested_click_ids = user.get("clickIds") or user.get("click_ids")
    if isinstance(nested_click_ids, Mapping):
        for key, val in nested_click_ids.items():
            if val is not None:
                click_ids[str(key)] = val
    for key in _CLICK_ID_KEYS:
        val = user.get(key)
        if val is not None:
            click_ids[key] = val

    if click_ids:
        result["clickIds"] = click_ids

    return result


def build_track_request(
    event_name: Optional[str] = None,
    *,
    eventName: Optional[str] = None,
    profile_id: Optional[str] = None,
    event_id: Optional[str] = None,
    eventId: Optional[str] = None,
    order_id: Optional[str] = None,
    event_time: Optional[Union[int, float, datetime]] = None,
    value: Optional[Union[int, float]] = None,
    currency: Optional[str] = None,
    user: Optional[Mapping[str, Any]] = None,
    items: Optional[Sequence[Mapping[str, Any]]] = None,
    source_url: Optional[str] = None,
    campaign: Optional[Mapping[str, Any]] = None,
    action_source: Optional[str] = None,
    consent: Optional[Mapping[str, Any]] = None,
    destinations: Optional[Sequence[Mapping[str, Any]]] = None,
    platform_data: Optional[Mapping[str, Any]] = None,
    properties: Optional[Mapping[str, Any]] = None,
    idempotency_key: Optional[str] = None,
) -> BuiltTrackRequest:
    if event_name is not None and eventName is not None and event_name != eventName:
        raise ValueError("Provide either event_name or eventName, not conflicting values.")
    resolved_name = event_name if event_name is not None else eventName
    if not isinstance(resolved_name, str) or resolved_name.strip() == "":
        raise ValueError("event_name must be a non-empty string.")

    resolved_profile_id = (
        profile_id if profile_id is not None else os.environ.get("ZUMPO_PROFILE_ID")
    )
    if not isinstance(resolved_profile_id, str) or resolved_profile_id.strip() == "":
        raise ValueError(
            "profile_id must be a non-empty string (pass profile_id or set ZUMPO_PROFILE_ID)."
        )

    if event_id is not None and eventId is not None and event_id != eventId:
        raise ValueError("Provide either event_id or eventId, not conflicting values.")
    resolved_event_id = (
        event_id
        if event_id is not None
        else (eventId if eventId is not None else (order_id or str(uuid.uuid4())))
    )

    if platform_data is not None and properties is not None:
        raise ValueError("Provide either platform_data or properties, not both.")
    resolved_platform_data = platform_data if platform_data is not None else properties

    resolved_time = _resolve_event_time(event_time)
    built_user = _build_event_user(user)
    resolved_idempotency_key = idempotency_key or str(uuid.uuid4())

    event: Dict[str, Any] = {
        "eventName": resolved_name.strip(),
        "eventId": resolved_event_id,
        "eventTime": resolved_time,
        "user": built_user,
    }
    if value is not None:
        event["value"] = value
    if currency is not None:
        event["currency"] = currency
    if items is not None:
        event["items"] = [dict(item) for item in items]
    if source_url is not None:
        event["sourceUrl"] = source_url
    if campaign is not None:
        event["campaign"] = dict(campaign)
    if action_source is not None:
        event["actionSource"] = action_source
    if consent is not None:
        event["consent"] = dict(consent)
    if resolved_platform_data is not None:
        event["platformData"] = dict(resolved_platform_data)

    body: Dict[str, Any] = {
        "profileId": resolved_profile_id.strip(),
        "events": [event],
    }
    if destinations is not None:
        body["destinations"] = [dict(dest) for dest in destinations]

    return BuiltTrackRequest(
        event_id=resolved_event_id,
        body=body,
        idempotency_key=resolved_idempotency_key,
    )
