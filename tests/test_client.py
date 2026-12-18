"""Behaviour tests against a real loopback HTTP server (no network beyond 127.0.0.1).

Run from an environment where the package is installed:
    python -m unittest discover -s tests
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
import unittest
from unittest import mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Tuple
from urllib.parse import parse_qs, urlsplit

import zumpo
from zumpo import (
    OPERATIONS,
    ZumpoApiError,
    ZumpoClient,
    ZumpoSignatureError,
    construct_webhook_event,
)

Script = List[Tuple[int, Dict[str, str], Any]]


class _Stub:
    def __init__(self) -> None:
        self.requests: List[Dict[str, Any]] = []
        self.script: Script = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args: Any) -> None:
                pass

            def _handle(self) -> None:
                length = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(length) if length else b""
                stub.requests.append(
                    {
                        "method": self.command,
                        "path": urlsplit(self.path).path,
                        "query": parse_qs(urlsplit(self.path).query),
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                        "body": json.loads(raw) if raw else None,
                    }
                )
                status, headers, body = stub.script.pop(0)
                payload = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(payload)))
                for key, value in headers.items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(payload)

            do_GET = do_POST = do_PATCH = do_DELETE = do_PUT = _handle

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}/v1"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class ClientTest(unittest.TestCase):
    def setUp(self) -> None:
        self.stub = _Stub()
        self.client = ZumpoClient(api_key="sk_example_unit", base_url=self.stub.base_url)

    def tearDown(self) -> None:
        self.client.close()
        self.stub.close()

    def test_get_sends_auth_path_and_query(self) -> None:
        self.stub.script = [(200, {}, {"id": "p1", "name": "Acme"})]
        result = self.client.request("getProfile", path={"profileId": "a/b"})
        self.assertEqual(result, {"id": "p1", "name": "Acme"})
        sent = self.stub.requests[0]
        self.assertEqual(sent["method"], "GET")
        # "/" inside a path value must be escaped, never routed.
        self.assertEqual(sent["path"], "/v1/profiles/a%2Fb")
        self.assertEqual(sent["headers"]["authorization"], "Bearer sk_example_unit")
        self.assertNotIn("idempotency-key", sent["headers"])

    def test_post_json_body_and_idempotency_key_reused_on_retry(self) -> None:
        self.stub.script = [
            (503, {"retry-after": "0"}, {"error": "busy", "code": "unavailable"}),
            (200, {}, {"id": "p2"}),
        ]
        result = self.client.request(
            "createProfile", body={"name": "Acme", "timezone": "UTC"}
        )
        self.assertEqual(result, {"id": "p2"})
        first, second = self.stub.requests
        self.assertEqual(first["body"], {"name": "Acme", "timezone": "UTC"})
        self.assertTrue(first["headers"]["idempotency-key"])
        self.assertEqual(first["headers"]["idempotency-key"], second["headers"]["idempotency-key"])

    def test_4xx_maps_to_api_error_without_retry(self) -> None:
        self.stub.script = [
            (
                404,
                {},
                {
                    "error": "Not found",
                    "type": "invalid_request_error",
                    "code": "resource_not_found",
                    "requestId": "req_1",
                },
            )
        ]
        with self.assertRaises(ZumpoApiError) as caught:
            self.client.request("getProfile", path={"profileId": "missing"})
        self.assertEqual(caught.exception.status, 404)
        self.assertEqual(caught.exception.code, "resource_not_found")
        self.assertEqual(caught.exception.request_id, "req_1")
        self.assertEqual(len(self.stub.requests), 1)

    def test_paginate_follows_cursor(self) -> None:
        self.stub.script = [
            (200, {}, {"data": [{"id": "a"}], "hasMore": True, "nextCursor": "c1"}),
            (200, {}, {"data": [{"id": "b"}], "hasMore": False, "nextCursor": None}),
        ]
        rows = list(self.client.paginate("listProfiles", query={"limit": 1}))
        self.assertEqual([r["id"] for r in rows], ["a", "b"])
        self.assertNotIn("cursor", self.stub.requests[0]["query"])
        self.assertEqual(self.stub.requests[1]["query"]["cursor"], ["c1"])
        self.assertEqual(self.stub.requests[1]["query"]["limit"], ["1"])

    def test_rejects_unknown_and_non_paginated_operations(self) -> None:
        with self.assertRaises(TypeError):
            self.client.request("noSuchOperation")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            list(self.client.paginate("createProfile"))
        self.assertEqual(self.stub.requests, [])

    def test_credentials_are_validated(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ZUMPO_API_KEY", None)
            with self.assertRaises(TypeError):
                ZumpoClient(api_key="a", session_token="b")
            with self.assertRaises(TypeError):
                ZumpoClient()


class InventoryTest(unittest.TestCase):
    def test_operation_table_is_populated(self) -> None:
        self.assertGreater(len(OPERATIONS), 100)
        self.assertEqual(OPERATIONS["getProfile"].path, "/v1/profiles/{profileId}")
        self.assertTrue(zumpo.__version__)


class WebhookTest(unittest.TestCase):
    def test_round_trip_and_tamper(self) -> None:
        secret = "whsec_unit"
        body = json.dumps({"id": "evt_1", "type": "post.published", "data": {}})
        ts = int(time.time())
        # Expected signature computed here, not by the SDK under test.
        sig = hmac.new(secret.encode(), f"{ts}.{body}".encode(), hashlib.sha256).hexdigest()
        headers = {"X-Zumpo-Signature": sig, "X-Zumpo-Timestamp": str(ts)}
        event = construct_webhook_event(raw_body=body, headers=headers, secret=secret)
        self.assertEqual(event["id"], "evt_1")
        with self.assertRaises(ZumpoSignatureError):
            construct_webhook_event(raw_body=body + " ", headers=headers, secret=secret)
        with self.assertRaises(ZumpoSignatureError):
            construct_webhook_event(
                raw_body=body, headers=headers, secret=secret, now=ts + 301
            )


if __name__ == "__main__":
    unittest.main()
