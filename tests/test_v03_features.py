"""Tests for Python SDK 0.3.0 features using httpx.MockTransport (zero network)."""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Tuple

import httpx
import pytest

import zumpo
from zumpo import (
    OPERATIONS,
    RESOURCE_OPERATIONS,
    AsyncZumpoClient,
    ZumpoApiError,
    ZumpoClient,
    ZumpoConnectionError,
    ZumpoError,
    ZumpoJobError,
)
from zumpo._generated import RESPONSE_READ_MAX_BYTES
from zumpo._resources import _AsyncResourceNamespace, _SyncResourceNamespace

UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I
)

SAMPLE_EVENTS_RESPONSE = {
    "destinations": [],
    "eventsReceived": 1,
    "queuedDestinations": 1,
    "stored": True,
    "testCode": None,
}


def _record_request(request: httpx.Request) -> Dict[str, Any]:
    raw_body = request.content
    raw_path = request.url.raw_path.decode("ascii").split("?", 1)[0]
    return {
        "method": request.method,
        "url": str(request.url),
        "path": raw_path,
        "query": dict(request.url.params),
        "headers": {k.lower(): v for k, v in request.headers.items()},
        "body": json.loads(raw_body.decode("utf-8")) if raw_body else None,
    }


def _make_sync_client(
    handler: Callable[[httpx.Request, int], httpx.Response],
    **client_kwargs: Any,
) -> Tuple[ZumpoClient, List[Dict[str, Any]]]:
    calls: List[Dict[str, Any]] = []

    def transport_handler(request: httpx.Request) -> httpx.Response:
        calls.append(_record_request(request))
        return handler(request, len(calls) - 1)

    http_client = httpx.Client(transport=httpx.MockTransport(transport_handler))
    defaults: Dict[str, Any] = {
        "api_key": "sk_example_sync_unit",
        "base_url": "https://api.example.test/v1",
        "http_client": http_client,
    }
    defaults.update(client_kwargs)
    return ZumpoClient(**defaults), calls


def _make_async_client(
    handler: Callable[[httpx.Request, int], httpx.Response],
    **client_kwargs: Any,
) -> Tuple[AsyncZumpoClient, List[Dict[str, Any]]]:
    calls: List[Dict[str, Any]] = []

    async def transport_handler(request: httpx.Request) -> httpx.Response:
        calls.append(_record_request(request))
        return handler(request, len(calls) - 1)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(transport_handler))
    defaults: Dict[str, Any] = {
        "api_key": "sk_example_async_unit",
        "base_url": "https://api.example.test/v1",
        "http_client": http_client,
    }
    defaults.update(client_kwargs)
    return AsyncZumpoClient(**defaults), calls


def test_version_and_exports() -> None:
    assert zumpo.__version__ == "0.4.0"
    assert "AsyncZumpoClient" in zumpo.__all__
    assert "RESOURCE_OPERATIONS" in zumpo.__all__
    assert len(RESOURCE_OPERATIONS) > 20
    assert "profiles" in RESOURCE_OPERATIONS
    assert "posts" in RESOURCE_OPERATIONS
    assert "sms" in RESOURCE_OPERATIONS
    assert "verify" in RESOURCE_OPERATIONS
    assert "events" in RESOURCE_OPERATIONS


def test_env_var_fallback_sync_and_async(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ZUMPO_API_KEY", "  sk_example_from_env  ")

    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json={"id": "p1"}),
        api_key=None,
    )
    res = client.profiles.get_profile(path={"profileId": "p1"})
    assert res == {"id": "p1"}
    assert calls[0]["headers"]["authorization"] == "Bearer sk_example_from_env"

    async def _run_async() -> None:
        async_client, async_calls = _make_async_client(
            lambda _req, _idx: httpx.Response(200, json={"id": "p2"}),
            api_key=None,
        )
        async with async_client:
            ares = await async_client.profiles.get_profile(path={"profileId": "p2"})
        assert ares == {"id": "p2"}
        assert async_calls[0]["headers"]["authorization"] == "Bearer sk_example_from_env"

    asyncio.run(_run_async())

    # Mutual exclusion remains enforced even when ZUMPO_API_KEY is set.
    with pytest.raises(TypeError, match="not both"):
        ZumpoClient(api_key="sk_example_1", session_token="zs_1")
    with pytest.raises(TypeError, match="not both"):
        AsyncZumpoClient(api_key="sk_example_1", session_token="zs_1")

    # Explicit empty api_key does not silently fall back to ZUMPO_API_KEY.
    with pytest.raises(TypeError, match="ZUMPO_API_KEY"):
        ZumpoClient(api_key="")
    with pytest.raises(TypeError, match="ZUMPO_API_KEY"):
        AsyncZumpoClient(api_key="")

    # Missing both args and env var raises TypeError.
    monkeypatch.delenv("ZUMPO_API_KEY", raising=False)
    with pytest.raises(TypeError, match="ZUMPO_API_KEY"):
        ZumpoClient()
    with pytest.raises(TypeError, match="ZUMPO_API_KEY"):
        AsyncZumpoClient()


def test_sync_resource_namespaces() -> None:
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json={"ok": True})
    )

    assert isinstance(client.profiles, _SyncResourceNamespace)
    assert client.profiles is client.profiles

    for resource_name in RESOURCE_OPERATIONS:
        ns = getattr(client, resource_name)
        assert isinstance(ns, _SyncResourceNamespace)

    assert client.profiles.create_profile(
        body={"name": "Acme", "timezone": "UTC"},
        idempotency_key="idem-prof-1",
    ) == {"ok": True}
    assert client.posts.list_posts(query={"limit": 20, "draft": True}) == {"ok": True}
    assert client.sms.send_sms(body={"to": "+14155550199", "body": "hi"}) == {"ok": True}
    assert client.verify.create_verification(
        body={"to": "+14155550199", "channel": "sms"}
    ) == {"ok": True}
    assert client.events.send_events(body={"profileId": "p1", "events": []}) == {
        "ok": True
    }

    assert calls[0]["method"] == OPERATIONS["createProfile"].method
    assert calls[0]["path"] == OPERATIONS["createProfile"].path
    assert calls[0]["headers"]["idempotency-key"] == "idem-prof-1"
    assert calls[0]["body"] == {"name": "Acme", "timezone": "UTC"}

    assert calls[1]["method"] == "GET"
    assert calls[1]["path"] == OPERATIONS["listPosts"].path
    assert calls[1]["query"] == {"limit": "20", "draft": "true"}

    assert calls[2]["method"] == OPERATIONS["sendSms"].method
    assert calls[2]["path"] == OPERATIONS["sendSms"].path

    assert calls[3]["method"] == OPERATIONS["createVerification"].method
    assert calls[3]["path"] == OPERATIONS["createVerification"].path

    assert calls[4]["method"] == "POST"
    assert calls[4]["path"] == "/v1/events"


def test_track_sync_full_payload_and_env_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ZUMPO_PROFILE_ID", "prof_from_env")
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json=SAMPLE_EVENTS_RESPONSE)
    )

    result = client.track(
        "Purchase",
        event_id="evt_explicit_1",
        event_time=1_700_000_000,
        value=99.5,
        currency="USD",
        user={
            "email": "buyer@example.test",
            "phone": "+14155550199",
            "first_name": "Ada",
            "lastName": "Lovelace",
            "city": "London",
            "country": "GB",
            "external_id": "cust_42",
            "ip": "203.0.113.10",
            "user_agent": "ZumpoPyTest/1.0",
            "fbc": "fb.1.1700000000.AbCdEf",
            "gclid": "CjwKCAiA_flat",
            "clickIds": {"ttclid": "tt_nested_123"},
        },
        items=[{"id": "sku_1", "name": "Pro Plan", "price": 99.5, "quantity": 1}],
        source_url="https://shop.example.test/checkout",
        campaign={"id": "cmp_1", "name": "Launch"},
        action_source="web",
        consent={"adUserData": "GRANTED", "adPersonalization": "GRANTED"},
        platform_data={"coupon": "WELCOME10"},
        idempotency_key="idem-track-1",
    )

    assert result == {
        "event_id": "evt_explicit_1",
        "response": SAMPLE_EVENTS_RESPONSE,
    }
    assert len(calls) == 1
    assert calls[0]["method"] == "POST"
    assert calls[0]["path"] == "/v1/events"
    assert calls[0]["headers"]["idempotency-key"] == "idem-track-1"
    assert calls[0]["body"] == {
        "profileId": "prof_from_env",
        "events": [
            {
                "eventName": "Purchase",
                "eventId": "evt_explicit_1",
                "eventTime": 1_700_000_000,
                "value": 99.5,
                "currency": "USD",
                "items": [
                    {"id": "sku_1", "name": "Pro Plan", "price": 99.5, "quantity": 1}
                ],
                "sourceUrl": "https://shop.example.test/checkout",
                "campaign": {"id": "cmp_1", "name": "Launch"},
                "actionSource": "web",
                "consent": {
                    "adUserData": "GRANTED",
                    "adPersonalization": "GRANTED",
                },
                "platformData": {"coupon": "WELCOME10"},
                "user": {
                    "email": "buyer@example.test",
                    "phone": "+14155550199",
                    "firstName": "Ada",
                    "lastName": "Lovelace",
                    "city": "London",
                    "country": "GB",
                    "externalId": "cust_42",
                    "ipAddress": "203.0.113.10",
                    "userAgent": "ZumpoPyTest/1.0",
                    "clickIds": {
                        "ttclid": "tt_nested_123",
                        "fbc": "fb.1.1700000000.AbCdEf",
                        "gclid": "CjwKCAiA_flat",
                    },
                },
            }
        ],
    }

    # Test camelCase aliases, datetime event_time, and auto-generated UUIDs.
    dt = datetime(2026, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
    result2 = client.track(
        eventName="Lead",
        profile_id="prof_explicit",
        event_time=dt,
    )
    assert UUID_RE.match(result2["event_id"])
    assert UUID_RE.match(calls[1]["headers"]["idempotency-key"])
    assert calls[1]["body"]["profileId"] == "prof_explicit"
    assert calls[1]["body"]["events"][0]["eventName"] == "Lead"
    assert calls[1]["body"]["events"][0]["eventId"] == result2["event_id"]
    assert calls[1]["body"]["events"][0]["eventTime"] == int(dt.timestamp())

    result3 = client.track(eventName="Signup", eventId="evt_camel_1")
    assert result3["event_id"] == "evt_camel_1"


def test_track_guards_sha256_and_millisecond_timestamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ZUMPO_PROFILE_ID", raising=False)
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json=SAMPLE_EVENTS_RESPONSE)
    )

    sha_lower = "a" * 64
    sha_upper = "0123456789ABCDEF" * 4

    with pytest.raises(ValueError, match="SHA-256"):
        client.track("Purchase", profile_id="prof_1", user={"email": sha_lower})

    with pytest.raises(ValueError, match="SHA-256"):
        client.track("Purchase", profile_id="prof_1", user={"email": f"  {sha_upper}  "})

    with pytest.raises(ValueError, match="SHA-256"):
        client.track("Purchase", profile_id="prof_1", user={"phone": sha_upper})

    # Millisecond timestamps (> 9_999_999_999) are rejected with ValueError.
    with pytest.raises(ValueError, match="Unix seconds"):
        client.track("Purchase", profile_id="prof_1", event_time=10_000_000_000)

    with pytest.raises(ValueError, match="Unix seconds"):
        client.track("Purchase", profile_id="prof_1", event_time=int(time.time() * 1000))

    with pytest.raises(ValueError, match="event_name"):
        client.track("   ", profile_id="prof_1")

    with pytest.raises(ValueError, match="profile_id"):
        client.track("Purchase")

    # Zero network requests were issued for any rejected call.
    assert calls == []


def test_async_client_request_namespaces_paginate_and_track() -> None:
    async def _run() -> None:
        pages = [
            {"data": [{"id": "p1"}], "hasMore": True, "nextCursor": "cur_2"},
            {"data": [{"id": "p2"}, {"id": "p3"}], "hasMore": False, "nextCursor": None},
        ]

        def handler(request: httpx.Request, _idx: int) -> httpx.Response:
            raw_path = request.url.raw_path.decode("ascii").split("?", 1)[0]
            if raw_path == "/v1/profiles" and request.method == "POST":
                return httpx.Response(200, json={"id": "prof_new"})
            if raw_path == "/v1/profiles/a%2Fb" and request.method == "GET":
                return httpx.Response(200, json={"id": "a/b"})
            if raw_path == "/v1/profiles" and request.method == "GET":
                cursor = request.url.params.get("cursor")
                return httpx.Response(200, json=pages[1 if cursor == "cur_2" else 0])
            if raw_path == "/v1/events" and request.method == "POST":
                return httpx.Response(200, json=SAMPLE_EVENTS_RESPONSE)
            return httpx.Response(404, json={"error": "not found", "code": "not_found"})

        client, calls = _make_async_client(handler)
        async with client:
            assert isinstance(client.profiles, _AsyncResourceNamespace)
            assert client.profiles is client.profiles

            created = await client.profiles.create_profile(body={"name": "Async Corp"})
            assert created == {"id": "prof_new"}

            fetched = await client.request("getProfile", path={"profileId": "a/b"})
            assert fetched == {"id": "a/b"}

            items = [
                row async for row in client.paginate("listProfiles", query={"limit": 1})
            ]
            assert [item["id"] for item in items] == ["p1", "p2", "p3"]

            tracked = await client.track(
                "Purchase",
                profile_id="prof_new",
                value=42.0,
                currency="USD",
                user={"email": "async@example.test"},
            )
            assert UUID_RE.match(tracked["event_id"])
            assert tracked["response"] == SAMPLE_EVENTS_RESPONSE

            # Guard works on AsyncZumpoClient.track too before network.
            with pytest.raises(ValueError, match="SHA-256"):
                await client.track(
                    "Purchase",
                    profile_id="prof_new",
                    user={"email": "f" * 64},
                )
            with pytest.raises(ValueError, match="Unix seconds"):
                await client.track(
                    "Purchase",
                    profile_id="prof_new",
                    event_time=1_700_000_000_000,
                )

        # `mode` secenegi 2026-12-17de kaldirildi; baslik hic gonderilmez.
        assert "x-zumpo-mode" not in calls[0]["headers"]
        assert calls[0]["headers"]["idempotency-key"]
        assert calls[1]["path"] == "/v1/profiles/a%2Fb"
        assert "idempotency-key" not in calls[1]["headers"]
        assert calls[2]["query"] == {"limit": "1"}
        assert calls[3]["query"] == {"limit": "1", "cursor": "cur_2"}
        assert calls[4]["path"] == "/v1/events"
        assert calls[4]["headers"]["idempotency-key"]
        assert len(calls) == 5

    asyncio.run(_run())


def test_async_client_retries_errors_and_response_byte_cap() -> None:
    async def _run() -> None:
        # 1. Transient 503 retries with identical Idempotency-Key and honors Retry-After.
        def retry_handler(_request: httpx.Request, idx: int) -> httpx.Response:
            if idx == 0:
                return httpx.Response(
                    503,
                    headers={"retry-after": "0"},
                    json={"error": "busy", "code": "unavailable"},
                )
            return httpx.Response(200, json={"id": "p_ok"})

        retry_client, retry_calls = _make_async_client(retry_handler)
        async with retry_client:
            res = await retry_client.profiles.create_profile(body={"name": "Retry"})
        assert res == {"id": "p_ok"}
        assert len(retry_calls) == 2
        assert (
            retry_calls[0]["headers"]["idempotency-key"]
            == retry_calls[1]["headers"]["idempotency-key"]
        )

        # 2. Non-retryable 4xx raises ZumpoApiError immediately without retry.
        err_client, err_calls = _make_async_client(
            lambda _req, _idx: httpx.Response(
                404,
                json={
                    "error": "Profile not found",
                    "type": "invalid_request_error",
                    "code": "resource_not_found",
                    "requestId": "req_async_404",
                },
            )
        )
        async with err_client:
            with pytest.raises(ZumpoApiError) as caught:
                await err_client.profiles.get_profile(path={"profileId": "missing"})
        assert caught.value.status == 404
        assert caught.value.code == "resource_not_found"
        assert caught.value.request_id == "req_async_404"
        assert len(err_calls) == 1

        # 3. Oversized response (> RESPONSE_READ_MAX_BYTES) raises ZumpoConnectionError
        # without replaying.
        class OversizedAsyncStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                chunk = b"x" * (1024 * 1024)
                for _ in range((RESPONSE_READ_MAX_BYTES // len(chunk)) + 2):
                    yield chunk

        cap_client, cap_calls = _make_async_client(
            lambda _req, _idx: httpx.Response(200, stream=OversizedAsyncStream())
        )
        async with cap_client:
            with pytest.raises(ZumpoConnectionError, match="exceeded"):
                await cap_client.profiles.list_profiles()
        assert len(cap_calls) == 1

        # 4. Transport errors are retried and wrap into ZumpoConnectionError when exhausted.
        def failing_handler(request: httpx.Request, _idx: int) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        conn_client, conn_calls = _make_async_client(
            failing_handler, max_retries=1
        )
        async with conn_client:
            with pytest.raises(ZumpoConnectionError):
                await conn_client.profiles.list_profiles()
        assert len(conn_calls) == 2

        # 5. Owned AsyncClient is closed on __aexit__; caller-supplied one is not.
        owned_client = AsyncZumpoClient(api_key="sk_example_owned")
        async with owned_client:
            assert not owned_client._http.is_closed
        assert owned_client._http.is_closed

        external_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"ok": True})
            )
        )
        async with AsyncZumpoClient(
            api_key="sk_example_ext", http_client=external_http
        ) as ext_client:
            assert await ext_client.request("getHealth") == {"ok": True}
        assert not external_http.is_closed
        await external_http.aclose()

        # 6. Unknown / non-paginated operations raise TypeError before network.
        guard_client, guard_calls = _make_async_client(
            lambda _req, _idx: httpx.Response(200, json={})
        )
        async with guard_client:
            with pytest.raises(TypeError):
                await guard_client.request("noSuchOperation")  # type: ignore[arg-type]
            with pytest.raises(TypeError):
                async for _ in guard_client.paginate("createProfile"):
                    pass
        assert guard_calls == []

    asyncio.run(_run())


def test_resource_all_auto_pagination_sync_and_async() -> None:
    pages = [
        {"data": [{"id": "p1"}, {"id": "p2"}], "hasMore": True, "nextCursor": "c_2"},
        {"data": [{"id": "p3"}], "hasMore": True, "nextCursor": "c_3"},
        {"data": [{"id": "p4"}], "hasMore": False, "nextCursor": None},
    ]

    def handler(request: httpx.Request, _idx: int) -> httpx.Response:
        cursor = request.url.params.get("cursor")
        if cursor == "c_2":
            return httpx.Response(200, json=pages[1])
        if cursor == "c_3":
            return httpx.Response(200, json=pages[2])
        return httpx.Response(200, json=pages[0])

    # Sync resource *_all()
    sync_client, sync_calls = _make_sync_client(handler)
    rows = list(sync_client.profiles.list_profiles_all(query={"limit": 2}))
    assert [row["id"] for row in rows] == ["p1", "p2", "p3", "p4"]
    assert len(sync_calls) == 3
    assert sync_calls[0]["query"] == {"limit": "2"}
    assert sync_calls[1]["query"] == {"limit": "2", "cursor": "c_2"}
    assert sync_calls[2]["query"] == {"limit": "2", "cursor": "c_3"}

    # Non-paginated methods do not get *_all() helpers.
    assert not hasattr(sync_client.profiles, "get_profile_all")
    assert not hasattr(sync_client.profiles, "create_profile_all")

    # Sync path param forwarding + stops if hasMore=True but nextCursor is None.
    path_client, path_calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(
            200,
            json={"data": [{"id": "s1"}], "hasMore": True, "nextCursor": None},
        )
    )
    sections = list(
        path_client.accounts.list_pinterest_board_sections_all(
            path={"accountId": "acc_9"}, query={"limit": 5}
        )
    )
    assert [s["id"] for s in sections] == ["s1"]
    assert len(path_calls) == 1
    assert path_calls[0]["path"] == "/v1/accounts/acc_9/pinterest-board-sections"
    assert path_calls[0]["query"] == {"limit": "5"}

    # Async resource *_all() and client.apaginate()
    async def _run_async() -> None:
        async_client, async_calls = _make_async_client(handler)
        async with async_client:
            items = [
                row
                async for row in async_client.profiles.list_profiles_all(
                    query={"limit": 2}
                )
            ]
            assert [row["id"] for row in items] == ["p1", "p2", "p3", "p4"]

            via_apaginate = [
                row
                async for row in async_client.apaginate(
                    "listProfiles", query={"limit": 2}
                )
            ]
            assert [row["id"] for row in via_apaginate] == ["p1", "p2", "p3", "p4"]
            assert not hasattr(async_client.profiles, "get_profile_all")
            assert not hasattr(async_client.profiles, "create_profile_all")

        assert len(async_calls) == 6
        assert async_calls[0]["query"] == {"limit": "2"}
        assert async_calls[1]["query"] == {"limit": "2", "cursor": "c_2"}
        assert async_calls[2]["query"] == {"limit": "2", "cursor": "c_3"}

    asyncio.run(_run_async())


def test_wait_for_job_sync_and_async() -> None:
    assert "ZumpoJobError" in zumpo.__all__

    # 1. Sync: queued -> running -> succeeded
    sync_states = [
        {"id": "job_sync_1", "status": "queued", "progress": 0},
        {"id": "job_sync_1", "status": "running", "progress": 60},
        {
            "id": "job_sync_1",
            "status": "succeeded",
            "progress": 100,
            "result": {"rows": 12},
        },
    ]

    sync_client, sync_calls = _make_sync_client(
        lambda _req, idx: httpx.Response(200, json=sync_states[min(idx, len(sync_states) - 1)])
    )
    completed = sync_client.wait_for_job(
        "job_sync_1",
        timeout_ms=5_000,
        poll_interval_ms=5,
        max_poll_interval_ms=10,
    )
    assert completed["status"] == "succeeded"
    assert completed["result"] == {"rows": 12}
    assert len(sync_calls) == 3
    assert sync_calls[0]["method"] == "GET"
    assert sync_calls[0]["path"] == "/v1/jobs/job_sync_1"

    # Immediate return for already-succeeded mapping without network call.
    immediate = sync_client.wait_for_job(
        {"id": "job_done", "status": "succeeded", "result": {"ok": True}}
    )
    assert immediate["result"] == {"ok": True}
    assert len(sync_calls) == 3

    # 2. Sync: failed raises ZumpoJobError(reason="failed")
    fail_client, _ = _make_sync_client(
        lambda _req, _idx: httpx.Response(
            200,
            json={
                "id": "job_fail_1",
                "status": "failed",
                "error": {"code": "boom", "message": "Export failed"},
            },
        )
    )
    with pytest.raises(ZumpoJobError) as fail_exc:
        fail_client.wait_for_job({"jobId": "job_fail_1"}, poll_interval_ms=5)
    assert isinstance(fail_exc.value, ZumpoError)
    assert fail_exc.value.reason == "failed"
    assert fail_exc.value.job_id == "job_fail_1"
    assert fail_exc.value.job is not None
    assert fail_exc.value.job["status"] == "failed"
    assert "Export failed" in str(fail_exc.value)

    # 3. Sync: timeout raises ZumpoJobError(reason="timeout")
    timeout_client, _ = _make_sync_client(
        lambda _req, _idx: httpx.Response(
            200, json={"id": "job_slow_1", "status": "running", "progress": 10}
        )
    )
    with pytest.raises(ZumpoJobError) as timeout_exc:
        timeout_client.wait_for_job(
            "job_slow_1", timeout_ms=40, poll_interval_ms=15, max_poll_interval_ms=20
        )
    assert timeout_exc.value.reason == "timeout"
    assert timeout_exc.value.job_id == "job_slow_1"
    assert timeout_exc.value.job is not None
    assert timeout_exc.value.job["status"] == "running"

    # 4. Async: queued -> running -> succeeded, failed, and timeout
    async def _run_async() -> None:
        async_states = [
            {"id": "job_async_1", "status": "queued", "progress": 0},
            {"id": "job_async_1", "status": "running", "progress": 50},
            {
                "id": "job_async_1",
                "status": "succeeded",
                "progress": 100,
                "result": {"exported": True},
            },
        ]
        async_client, async_calls = _make_async_client(
            lambda _req, idx: httpx.Response(
                200, json=async_states[min(idx, len(async_states) - 1)]
            )
        )
        async with async_client:
            res = await async_client.wait_for_job(
                "job_async_1",
                timeout_ms=5_000,
                poll_interval_ms=5,
                max_poll_interval_ms=10,
            )
        assert res["status"] == "succeeded"
        assert res["result"] == {"exported": True}
        assert len(async_calls) == 3
        assert async_calls[0]["path"] == "/v1/jobs/job_async_1"

        async_fail_client, _ = _make_async_client(
            lambda _req, _idx: httpx.Response(
                200,
                json={
                    "id": "job_async_fail",
                    "status": "failed",
                    "error": {"code": "err_1", "message": "Async failure"},
                },
            )
        )
        async with async_fail_client:
            with pytest.raises(ZumpoJobError) as afail:
                await async_fail_client.wait_for_job("job_async_fail", poll_interval_ms=5)
        assert afail.value.reason == "failed"
        assert afail.value.job_id == "job_async_fail"
        assert afail.value.job is not None
        assert afail.value.job["error"] == {"code": "err_1", "message": "Async failure"}

        async_timeout_client, _ = _make_async_client(
            lambda _req, _idx: httpx.Response(
                200, json={"id": "job_async_slow", "status": "queued", "progress": 0}
            )
        )
        async with async_timeout_client:
            with pytest.raises(ZumpoJobError) as atimeout:
                await async_timeout_client.wait_for_job(
                    "job_async_slow",
                    timeout_ms=40,
                    poll_interval_ms=15,
                    max_poll_interval_ms=20,
                )
        assert atimeout.value.reason == "timeout"
        assert atimeout.value.job_id == "job_async_slow"

    asyncio.run(_run_async())
