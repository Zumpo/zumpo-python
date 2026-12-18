"""Unit tests for multipart and binary upload operations using httpx.MockTransport."""

from __future__ import annotations

import asyncio
import email.parser
import email.policy
import io
import re
from typing import Any, Callable, Dict, List, Tuple

import httpx
import pytest

from zumpo import OPERATIONS, RESOURCE_OPERATIONS, AsyncZumpoClient, ZumpoClient

UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I
)

SIX_UPLOAD_OPS: Tuple[Tuple[str, str, str, str, str], ...] = (
    ("uploadMedia", "media", "upload_media", "/v1/media/upload", "binary"),
    (
        "uploadMediaDirect",
        "media",
        "upload_media_direct",
        "/v1/media/upload-direct",
        "multipart",
    ),
    (
        "bulkUploadPosts",
        "posts",
        "bulk_upload_posts",
        "/v1/posts/bulk-upload",
        "multipart",
    ),
    ("createPostsBulk", "posts", "create_posts_bulk", "/v1/posts/bulk", "multipart"),
    (
        "uploadPhoneNumberKycDocument",
        "phone_numbers",
        "upload_phone_number_kyc_document",
        "/v1/phone-numbers/kyc/upload-document",
        "binary",
    ),
    (
        "uploadWhatsAppNumberKycDocument",
        "whatsapp",
        "upload_whats_app_number_kyc_document",
        "/v1/whatsapp/phone-numbers/kyc/upload-document",
        "binary",
    ),
)


class _NamedBytesIO(io.BytesIO):
    """In-memory binary stream carrying a filesystem-like .name attribute."""

    def __init__(self, initial_bytes: bytes, name: str) -> None:
        super().__init__(initial_bytes)
        self.name = name


def _parse_multipart(request: httpx.Request) -> Dict[str, Dict[str, Any]]:
    """Parse an outgoing multipart/form-data httpx.Request into named parts."""
    content_type = request.headers.get("content-type", "")
    assert content_type.startswith("multipart/form-data; boundary=")
    raw_message = (
        f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("ascii")
        + request.content
    )
    message = email.parser.BytesParser(policy=email.policy.default).parsebytes(
        raw_message
    )
    assert message.is_multipart()
    parts: Dict[str, Dict[str, Any]] = {}
    for part in message.iter_parts():
        name = part.get_param("name", header="content-disposition")
        assert isinstance(name, str)
        payload = part.get_payload(decode=True)
        assert isinstance(payload, bytes)
        parts[name] = {
            "filename": part.get_filename(),
            "content_type": part.get_content_type(),
            "content": payload,
        }
    return parts


def _capture_request(request: httpx.Request) -> Dict[str, Any]:
    return {
        "method": request.method,
        "url": str(request.url),
        "path": request.url.path,
        "query": dict(request.url.params),
        "headers": {k.lower(): v for k, v in request.headers.items()},
        "content": request.content,
        "request": request,
    }


def _make_sync_client(
    handler: Callable[[httpx.Request, int], httpx.Response],
    **client_kwargs: Any,
) -> Tuple[ZumpoClient, List[Dict[str, Any]]]:
    calls: List[Dict[str, Any]] = []

    def transport_handler(request: httpx.Request) -> httpx.Response:
        calls.append(_capture_request(request))
        return handler(request, len(calls) - 1)

    http_client = httpx.Client(transport=httpx.MockTransport(transport_handler))
    defaults: Dict[str, Any] = {
        "api_key": "sk_example_mp_sync",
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
        calls.append(_capture_request(request))
        return handler(request, len(calls) - 1)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(transport_handler))
    defaults: Dict[str, Any] = {
        "api_key": "sk_example_mp_async",
        "base_url": "https://api.example.test/v1",
        "http_client": http_client,
    }
    defaults.update(client_kwargs)
    return AsyncZumpoClient(**defaults), calls


def test_all_six_upload_operations_exist_with_full_parity() -> None:
    unsupported = [
        op_id
        for op_id, op in OPERATIONS.items()
        if op.body_transport == "unsupported"
    ]
    assert unsupported == []

    all_resource_ops = [
        op_id for ops in RESOURCE_OPERATIONS.values() for op_id in ops
    ]
    assert len(all_resource_ops) == len(OPERATIONS)
    assert set(all_resource_ops) == set(OPERATIONS.keys())

    sync_client = ZumpoClient(api_key="sk_example_inventory")
    async_client = AsyncZumpoClient(api_key="sk_example_inventory")
    try:
        for op_id, resource_attr, method_name, expected_path, expected_transport in SIX_UPLOAD_OPS:
            op = OPERATIONS[op_id]
            assert op.method == "POST"
            assert op.path == expected_path
            assert op.body_transport == expected_transport
            assert op_id in RESOURCE_OPERATIONS[resource_attr]

            sync_ns = getattr(sync_client, resource_attr)
            async_ns = getattr(async_client, resource_attr)
            assert callable(getattr(sync_ns, method_name))
            assert callable(getattr(async_ns, method_name))
    finally:
        sync_client.close()
        asyncio.run(async_client.aclose())


def test_sync_upload_media_direct_multipart_with_form_fields() -> None:
    png_bytes = b"\x89PNG\r\n\x1a\nfake-png-payload"
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(
            200, json={"url": "https://cdn.example.test/signed/1.png", "size": len(png_bytes)}
        )
    )

    result = client.media.upload_media_direct(
        files={"file": ("photo.png", png_bytes, "image/png")},
        data={"contentType": "image/png"},
        idempotency_key="idem-direct-1",
    )

    assert result["url"] == "https://cdn.example.test/signed/1.png"
    assert len(calls) == 1
    sent = calls[0]
    assert sent["method"] == "POST"
    assert sent["url"] == "https://api.example.test/v1/media/upload-direct"
    assert sent["headers"]["authorization"] == "Bearer sk_example_mp_sync"
    assert sent["headers"]["idempotency-key"] == "idem-direct-1"
    assert sent["headers"]["content-type"].startswith("multipart/form-data; boundary=")
    assert "application/json" not in sent["headers"]["content-type"]

    parts = _parse_multipart(sent["request"])
    assert parts["file"]["filename"] == "photo.png"
    assert parts["file"]["content_type"] == "image/png"
    assert parts["file"]["content"] == png_bytes
    assert parts["contentType"]["content"] == b"image/png"


def test_sync_bulk_upload_posts_retries_stream_without_losing_bytes() -> None:
    csv_bytes = b"content,platforms\nHello world,\"[]\"\n"

    def handler(_request: httpx.Request, idx: int) -> httpx.Response:
        if idx == 0:
            return httpx.Response(
                503,
                headers={"retry-after": "0"},
                json={"error": "temporarily unavailable", "code": "unavailable"},
            )
        return httpx.Response(200, json={"created": 1, "dryRun": True})

    client, calls = _make_sync_client(handler, max_retries=2)
    stream = _NamedBytesIO(csv_bytes, "/tmp/campaigns/posts.csv")

    result = client.posts.bulk_upload_posts(
        files={"file": stream},
        query={"dryRun": True},
    )

    assert result == {"created": 1, "dryRun": True}
    assert len(calls) == 2
    assert calls[0]["url"] == "https://api.example.test/v1/posts/bulk-upload?dryRun=true"
    assert calls[0]["headers"]["authorization"] == "Bearer sk_example_mp_sync"
    assert UUID_RE.match(calls[0]["headers"]["idempotency-key"])
    assert calls[0]["headers"]["idempotency-key"] == calls[1]["headers"]["idempotency-key"]

    for attempt in calls:
        parts = _parse_multipart(attempt["request"])
        assert parts["file"]["filename"] == "posts.csv"
        assert parts["file"]["content"] == csv_bytes


def test_flexible_file_inputs_for_create_posts_bulk_and_upload_media() -> None:
    csv_bytes = b"content\nRow 1\n"
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json={"ok": True})
    )

    # 1. Raw bytes value inside mapping.
    client.posts.create_posts_bulk(files={"file": csv_bytes})
    # 2. Binary file-like object inside (filename, file_obj) 2-tuple.
    client.posts.create_posts_bulk(
        files={"file": ("batch.csv", io.BytesIO(csv_bytes))}
    )
    # 3. Bare 3-tuple (filename, content, content_type) mapped to default "file" part.
    client.posts.create_posts_bulk(
        files=("bare.csv", bytearray(csv_bytes), "text/csv")
    )
    # 4. upload_media with multipart files + form fields.
    client.media.upload_media(
        files={"file": ("banner.webp", b"RIFFfakewebp", "image/webp")},
        data={"purpose": "post", "publish": True, "omitted": None},
        idempotency_key="idem-media-mp",
    )

    assert len(calls) == 4
    assert calls[0]["url"] == "https://api.example.test/v1/posts/bulk"
    assert _parse_multipart(calls[0]["request"])["file"]["content"] == csv_bytes

    parts_1 = _parse_multipart(calls[1]["request"])
    assert parts_1["file"]["filename"] == "batch.csv"
    assert parts_1["file"]["content"] == csv_bytes

    parts_2 = _parse_multipart(calls[2]["request"])
    assert parts_2["file"]["filename"] == "bare.csv"
    assert parts_2["file"]["content_type"] == "text/csv"
    assert parts_2["file"]["content"] == csv_bytes

    assert calls[3]["url"] == "https://api.example.test/v1/media/upload"
    assert calls[3]["headers"]["idempotency-key"] == "idem-media-mp"
    parts_3 = _parse_multipart(calls[3]["request"])
    assert parts_3["file"]["filename"] == "banner.webp"
    assert parts_3["file"]["content_type"] == "image/webp"
    assert parts_3["file"]["content"] == b"RIFFfakewebp"
    assert parts_3["purpose"]["content"] == b"post"
    assert parts_3["publish"]["content"] == b"true"
    assert "omitted" not in parts_3


def test_binary_uploads_for_media_and_kyc_documents() -> None:
    pdf_bytes = b"%PDF-1.7 kyc-document"
    jpeg_bytes = b"\xff\xd8\xff\xe0jpeg-data"
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json={"id": "doc_1"})
    )

    client.media.upload_media(
        body=jpeg_bytes,
        content_type="image/jpeg",
        idempotency_key="idem-raw-img",
    )
    client.phone_numbers.upload_phone_number_kyc_document(
        body=io.BytesIO(pdf_bytes),
        headers={"X-Filename": "passport.pdf"},
        idempotency_key="idem-kyc-phone",
    )
    client.whatsapp.upload_whats_app_number_kyc_document(
        body=pdf_bytes,
        headers={"X-Filename": "certificate.pdf"},
        idempotency_key="idem-kyc-wa",
    )

    assert len(calls) == 3
    assert calls[0]["url"] == "https://api.example.test/v1/media/upload"
    assert calls[0]["headers"]["content-type"] == "image/jpeg"
    assert calls[0]["headers"]["idempotency-key"] == "idem-raw-img"
    assert calls[0]["content"] == jpeg_bytes

    assert calls[1]["url"] == "https://api.example.test/v1/phone-numbers/kyc/upload-document"
    assert calls[1]["headers"]["content-type"] == "application/octet-stream"
    assert calls[1]["headers"]["x-filename"] == "passport.pdf"
    assert calls[1]["content"] == pdf_bytes

    assert calls[2]["url"] == "https://api.example.test/v1/whatsapp/phone-numbers/kyc/upload-document"
    assert calls[2]["headers"]["content-type"] == "application/octet-stream"
    assert calls[2]["headers"]["x-filename"] == "certificate.pdf"
    assert calls[2]["content"] == pdf_bytes


def test_async_multipart_and_binary_uploads() -> None:
    png_bytes = b"\x89PNGasync-bytes"
    csv_bytes = b"content\nAsync post\n"
    pdf_bytes = b"%PDF-async-kyc"

    async def _run() -> None:
        client, calls = _make_async_client(
            lambda _req, _idx: httpx.Response(200, json={"uploaded": True})
        )
        async with client:
            res1 = await client.media.upload_media_direct(
                files={"file": ("async.png", io.BytesIO(png_bytes), "image/png")},
                data={"contentType": "image/png"},
                idempotency_key="idem-async-1",
            )
            res2 = await client.posts.bulk_upload_posts(
                files={"file": ("async.csv", csv_bytes, "text/csv")},
                query={"dryRun": False},
            )
            res3 = await client.whatsapp.upload_whats_app_number_kyc_document(
                body=pdf_bytes,
                headers={"X-Filename": "wa-kyc.pdf"},
            )
            res4 = await client.request(
                "uploadPhoneNumberKycDocument",
                files={"file": ("phone-kyc.pdf", pdf_bytes, "application/pdf")},
            )

        assert res1 == {"uploaded": True}
        assert res2 == {"uploaded": True}
        assert res3 == {"uploaded": True}
        assert res4 == {"uploaded": True}
        assert len(calls) == 4

        assert calls[0]["url"] == "https://api.example.test/v1/media/upload-direct"
        assert calls[0]["headers"]["authorization"] == "Bearer sk_example_mp_async"
        assert calls[0]["headers"]["idempotency-key"] == "idem-async-1"
        parts_0 = _parse_multipart(calls[0]["request"])
        assert parts_0["file"]["filename"] == "async.png"
        assert parts_0["file"]["content"] == png_bytes
        assert parts_0["contentType"]["content"] == b"image/png"

        assert calls[1]["url"] == "https://api.example.test/v1/posts/bulk-upload?dryRun=false"
        parts_1 = _parse_multipart(calls[1]["request"])
        assert parts_1["file"]["filename"] == "async.csv"
        assert parts_1["file"]["content"] == csv_bytes

        assert calls[2]["url"] == "https://api.example.test/v1/whatsapp/phone-numbers/kyc/upload-document"
        assert calls[2]["headers"]["content-type"] == "application/octet-stream"
        assert calls[2]["headers"]["x-filename"] == "wa-kyc.pdf"
        assert calls[2]["content"] == pdf_bytes

        assert calls[3]["url"] == "https://api.example.test/v1/phone-numbers/kyc/upload-document"
        parts_3 = _parse_multipart(calls[3]["request"])
        assert parts_3["file"]["filename"] == "phone-kyc.pdf"
        assert parts_3["file"]["content_type"] == "application/pdf"
        assert parts_3["file"]["content"] == pdf_bytes

    asyncio.run(_run())


def test_rejects_mixing_body_and_files_before_network() -> None:
    client, calls = _make_sync_client(
        lambda _req, _idx: httpx.Response(200, json={"ok": True})
    )
    with pytest.raises(TypeError, match="Cannot pass both"):
        client.media.upload_media_direct(
            body={"unexpected": True},
            files={"file": b"abc"},
        )
    assert calls == []
