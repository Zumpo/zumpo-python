from __future__ import annotations

import email.utils
import json
import os
import random
import time
import uuid
from datetime import datetime
from typing import IO, Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple, Union
from urllib.parse import quote

import httpx

from ._errors import ZumpoApiError, ZumpoConnectionError, ZumpoJobError, to_api_error
from ._generated import (
    BASE_BACKOFF_MS,
    DEFAULT_BASE_URL,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_MS,
    IDEMPOTENCY_KEY_HEADER,
    MAXIMUM_BACKOFF_MS,
    MAXIMUM_MAX_RETRIES,
    MAXIMUM_PAGES,
    MAXIMUM_TIMEOUT_MS,
    MINIMUM_TIMEOUT_MS,
    OPERATIONS,
    RESPONSE_READ_MAX_BYTES,
    Operation,
    OperationId,
)
from ._resources import _SyncResourcesMixin
from ._track import build_track_request
from ._version import __version__

# Mirrors @zumpo/sdk client defaults: same operation table, same defaults
# (generated from the Zumpo OpenAPI specification), same retry and idempotency
# rules so behaviour stays consistent across SDKs.

PathParams = Mapping[str, Union[str, int]]
QueryParams = Mapping[str, Union[str, int, float, bool, None]]
FileContent = Union[bytes, bytearray, memoryview, IO[bytes], IO[str], str]
FileValue = Union[
    FileContent,
    Tuple[Optional[str], FileContent],
    Tuple[Optional[str], FileContent, Optional[str]],
    Tuple[Optional[str], FileContent, Optional[str], Mapping[str, str]],
]
RequestFiles = Union[
    Mapping[str, FileValue],
    Sequence[Tuple[str, FileValue]],
    FileValue,
]
RequestData = Union[Mapping[str, Any], Sequence[Tuple[str, Any]]]


def _is_file_content(value: Any) -> bool:
    return isinstance(value, (bytes, bytearray, memoryview, str)) or hasattr(value, "read")


def _is_binary_body(value: Any) -> bool:
    return isinstance(value, (bytes, bytearray, memoryview)) or hasattr(value, "read")


def _read_file_bytes(content: Any) -> bytes:
    if isinstance(content, bytes):
        return content
    if isinstance(content, (bytearray, memoryview)):
        return bytes(content)
    if isinstance(content, str):
        return content.encode("utf-8")
    if hasattr(content, "read"):
        raw = content.read()
        if isinstance(raw, bytes):
            return raw
        if isinstance(raw, (bytearray, memoryview)):
            return bytes(raw)
        if isinstance(raw, str):
            return raw.encode("utf-8")
        raise TypeError("File-like object read() must return bytes or str.")
    raise TypeError(
        "Unsupported file content; expected bytes, str, or a file-like object."
    )


def _infer_filename(content: Any) -> Optional[str]:
    name = getattr(content, "name", None)
    if isinstance(name, str) and name:
        return os.path.basename(name)
    return None


def _normalize_file_value(value: Any) -> Any:
    if isinstance(value, tuple):
        if len(value) == 2:
            filename, content = value
            resolved_name = filename if filename is not None else _infer_filename(content)
            return (resolved_name, _read_file_bytes(content))
        if len(value) == 3:
            filename, content, content_type = value
            resolved_name = filename if filename is not None else _infer_filename(content)
            return (resolved_name, _read_file_bytes(content), content_type)
        if len(value) == 4:
            filename, content, content_type, part_headers = value
            resolved_name = filename if filename is not None else _infer_filename(content)
            return (
                resolved_name,
                _read_file_bytes(content),
                content_type,
                dict(part_headers),
            )
        raise TypeError("File tuple must contain 2, 3, or 4 elements.")
    raw = _read_file_bytes(value)
    inferred = _infer_filename(value)
    return (inferred, raw) if inferred is not None else raw


def _normalize_files(files: RequestFiles) -> List[Tuple[str, Any]]:
    # Materialize file-like objects once before the retry loop so retries
    # replay the exact same payload rather than an exhausted stream.
    if isinstance(files, Mapping):
        return [(str(field), _normalize_file_value(val)) for field, val in files.items()]
    if _is_file_content(files):
        return [("file", _normalize_file_value(files))]
    if (
        isinstance(files, tuple)
        and 2 <= len(files) <= 4
        and (files[0] is None or isinstance(files[0], str))
        and _is_file_content(files[1])
    ):
        return [("file", _normalize_file_value(files))]
    if isinstance(files, Sequence) and not isinstance(files, (str, bytes, bytearray)):
        normalized: List[Tuple[str, Any]] = []
        for entry in files:
            if not (
                isinstance(entry, tuple)
                and len(entry) == 2
                and isinstance(entry[0], str)
            ):
                raise TypeError(
                    "files sequence entries must be (field_name, file_value) tuples."
                )
            normalized.append((entry[0], _normalize_file_value(entry[1])))
        return normalized
    raise TypeError(
        "files must be a mapping, a sequence of (field_name, file) tuples, or a file value."
    )


def _normalize_data_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _normalize_data(data: RequestData) -> Dict[str, Union[str, List[str]]]:
    entries: Sequence[Tuple[Any, Any]]
    if isinstance(data, Mapping):
        entries = list(data.items())
    elif isinstance(data, Sequence) and not isinstance(data, (str, bytes, bytearray)):
        entries = list(data)
    else:
        raise TypeError("data must be a mapping or sequence of (key, value) pairs.")

    normalized: Dict[str, Union[str, List[str]]] = {}
    for pair in entries:
        if not (isinstance(pair, tuple) and len(pair) == 2):
            raise TypeError("data sequence entries must be (key, value) tuples.")
        raw_key, raw_val = pair
        if raw_val is None:
            continue
        key = str(raw_key)
        if isinstance(raw_val, Sequence) and not isinstance(
            raw_val, (str, bytes, bytearray)
        ):
            values = [_normalize_data_value(item) for item in raw_val if item is not None]
            if not values:
                continue
            existing = normalized.get(key)
            if existing is None:
                normalized[key] = values
            elif isinstance(existing, list):
                existing.extend(values)
            else:
                normalized[key] = [existing, *values]
        else:
            val_str = _normalize_data_value(raw_val)
            existing = normalized.get(key)
            if existing is None:
                normalized[key] = val_str
            elif isinstance(existing, list):
                existing.append(val_str)
            else:
                normalized[key] = [existing, val_str]
    return normalized


def _query_value(value: Union[str, int, float, bool]) -> str:
    # JS String(true) is "true"; Python str(True) is "True". The server parses
    # the JS spelling, so booleans are lowercased explicitly.
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _resolve_credentials(
    api_key: Optional[str], session_token: Optional[str]
) -> str:
    # Sending both is a server-side 400 ambiguous_credentials; failing at
    # construction saves the caller a request.
    if api_key and session_token:
        raise TypeError(
            "Provide exactly one credential: api_key or session_token, not both."
        )
    env_api_key: Optional[str] = None
    if api_key is None and session_token is None:
        raw_env = os.environ.get("ZUMPO_API_KEY")
        if raw_env is not None:
            env_api_key = raw_env.strip() or None
    credential = api_key or session_token or env_api_key
    if not credential:
        raise TypeError(
            "A credential is required: pass api_key or session_token (or set ZUMPO_API_KEY)."
        )
    return f"Bearer {credential}"


def _validate_client_options(
    *,
    max_retries: int,
    timeout_ms: int,
) -> None:
    if (
        isinstance(max_retries, bool)
        or not isinstance(max_retries, int)
        or not 0 <= max_retries <= MAXIMUM_MAX_RETRIES
    ):
        raise TypeError(
            f"max_retries must be an integer between 0 and {MAXIMUM_MAX_RETRIES}."
        )
    if (
        isinstance(timeout_ms, bool)
        or not isinstance(timeout_ms, int)
        or not MINIMUM_TIMEOUT_MS <= timeout_ms <= MAXIMUM_TIMEOUT_MS
    ):
        raise TypeError(
            f"timeout_ms must be an integer between {MINIMUM_TIMEOUT_MS} and {MAXIMUM_TIMEOUT_MS}."
        )


def _validate_operation(operation_id: str, client_name: str) -> Operation:
    operation = OPERATIONS.get(operation_id)
    if operation is None:
        raise TypeError(f"Unknown operation '{operation_id}'.")
    if operation.body_transport == "unsupported":
        raise TypeError(
            f"Operation '{operation_id}' uses a non-JSON request body and is not "
            f"supported by {client_name}.request."
        )
    return operation


def _validate_paginated_operation(operation_id: str, client_name: str) -> Operation:
    operation = OPERATIONS.get(operation_id)
    if (
        operation is None
        or operation.method != "GET"
        or operation.body_transport != "none"
        or "cursor" not in operation.query_params
    ):
        raise TypeError(
            f"Operation '{operation_id}' is not a paginated GET operation and is not "
            f"supported by {client_name}.paginate."
        )
    return operation


def _build_url(
    base_url: str,
    operation: Operation,
    path: Optional[PathParams],
    query: Optional[QueryParams],
) -> httpx.URL:
    rendered = operation.path
    for name in operation.path_params:
        if path is None or path.get(name) is None:
            raise TypeError(f"Missing path parameter '{name}'.")
        # safe="" escapes "/" too: an unescaped value could route the
        # request to a different endpoint.
        rendered = rendered.replace("{" + name + "}", quote(str(path[name]), safe=""))
    # Document paths already carry /v1; drop a duplicate from base_url.
    base = base_url[:-3] if base_url.endswith("/v1") else base_url
    params = [(k, _query_value(v)) for k, v in (query or {}).items() if v is not None]
    return httpx.URL(base + rendered, params=params)


def _prepare_request(
    *,
    base_url: str,
    authorization: str,
    operation: Operation,
    path: Optional[PathParams],
    query: Optional[QueryParams],
    body: Any,
    files: Optional[RequestFiles] = None,
    data: Optional[RequestData] = None,
    extra_headers: Optional[Mapping[str, str]] = None,
    content_type: Optional[str] = None,
    idempotency_key: Optional[str] = None,
) -> Tuple[
    httpx.URL,
    Dict[str, str],
    Optional[bytes],
    Optional[Dict[str, Union[str, List[str]]]],
    Optional[List[Tuple[str, Any]]],
]:
    if body is not None and (files is not None or data is not None):
        raise TypeError("Cannot pass both 'body' and 'files'/'data' in the same request.")

    url = _build_url(base_url, operation, path, query)
    headers: Dict[str, str] = {
        "authorization": authorization,
        "accept": "application/json",
        "user-agent": f"zumpo-python/{__version__}",
    }
    if extra_headers:
        for key, value in extra_headers.items():
            headers[key.lower()] = value

    content: Optional[bytes] = None
    prepared_data: Optional[Dict[str, Union[str, List[str]]]] = None
    prepared_files: Optional[List[Tuple[str, Any]]] = None

    if files is not None or data is not None:
        # Leave Content-Type unset so httpx generates the multipart/form-data
        # boundary header automatically (never force application/json).
        if files is not None:
            prepared_files = _normalize_files(files)
        if data is not None:
            prepared_data = _normalize_data(data)
    elif body is not None:
        if operation.body_transport == "binary" or _is_binary_body(body):
            content = _read_file_bytes(body)
            if content_type is not None:
                headers["content-type"] = content_type
            elif "content-type" not in headers:
                headers["content-type"] = "application/octet-stream"
        else:
            headers["content-type"] = (
                content_type or headers.get("content-type") or "application/json"
            )
            content = json.dumps(body, separators=(",", ":")).encode("utf-8")

    # One key for every attempt: a fresh key per retry would let the
    # server treat a retry as a new request (e.g. a duplicate post).
    if operation.method != "GET":
        headers[IDEMPOTENCY_KEY_HEADER] = (
            idempotency_key
            or headers.get(IDEMPOTENCY_KEY_HEADER)
            or str(uuid.uuid4())
        )
    return url, headers, content, prepared_data, prepared_files


def _decode_response_chunks(chunks: Sequence[bytes]) -> Any:
    text = b"".join(chunks).decode("utf-8", errors="replace")
    if text == "":
        return None
    try:
        return json.loads(text)
    except ValueError:
        return {"error": text[:500]}


def _read_json(response: httpx.Response) -> Any:
    # Bounded read: an oversized body (e.g. a proxy error page) is rejected,
    # never truncated into plausible-looking partial JSON.
    chunks = []
    received = 0
    try:
        for chunk in response.iter_bytes():
            received += len(chunk)
            if received > RESPONSE_READ_MAX_BYTES:
                raise ZumpoConnectionError(
                    f"The zumpo API response (HTTP {response.status_code}) exceeded "
                    f"{RESPONSE_READ_MAX_BYTES} bytes and was not read."
                )
            chunks.append(chunk)
    except httpx.TransportError as error:
        raise ZumpoConnectionError(
            f"Could not read the zumpo API response (HTTP {response.status_code})."
        ) from error
    return _decode_response_chunks(chunks)


def _retry_after_seconds(response: httpx.Response) -> Optional[float]:
    raw = response.headers.get("retry-after")
    if raw is None:
        return None
    try:
        seconds = float(raw)
        return seconds if seconds >= 0 else None
    except ValueError:
        pass
    try:
        parsed = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    return max(0.0, parsed.timestamp() - time.time())


DEFAULT_JOB_WAIT_TIMEOUT_MS = 120_000
DEFAULT_JOB_POLL_INTERVAL_MS = 1_000
DEFAULT_JOB_MAX_POLL_INTERVAL_MS = 5_000
_JOB_POLL_BACKOFF_FACTOR = 1.5
_GET_JOB_OPERATION = Operation(
    "GET",
    "/v1/jobs/{jobId}",
    ("jobId",),
    (),
    False,
    False,
    "none",
    "any",
)


def _resolve_job_input(
    job_or_id: Union[str, Mapping[str, Any]]
) -> Tuple[str, Optional[Dict[str, Any]]]:
    if isinstance(job_or_id, str):
        job_id = job_or_id.strip()
        if not job_id:
            raise TypeError("wait_for_job requires a non-empty job id.")
        return job_id, None
    if isinstance(job_or_id, Mapping):
        raw_id = job_or_id.get("id") or job_or_id.get("jobId") or job_or_id.get("job_id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            raise TypeError(
                "wait_for_job requires a mapping with a non-empty 'id' or 'jobId'."
            )
        job_id = raw_id.strip()
        snapshot = dict(job_or_id)
        snapshot.setdefault("id", job_id)
        return job_id, snapshot
    raise TypeError("wait_for_job requires a job id string or job mapping.")


def _validate_wait_for_job_options(
    *,
    timeout_ms: int,
    poll_interval_ms: int,
    max_poll_interval_ms: Optional[int],
) -> Tuple[int, int, int]:
    if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, (int, float)) or timeout_ms <= 0:
        raise TypeError("timeout_ms must be a positive number.")
    if (
        isinstance(poll_interval_ms, bool)
        or not isinstance(poll_interval_ms, (int, float))
        or poll_interval_ms < 0
    ):
        raise TypeError("poll_interval_ms must be a non-negative number.")
    effective_max = (
        max(poll_interval_ms, DEFAULT_JOB_MAX_POLL_INTERVAL_MS)
        if max_poll_interval_ms is None
        else max_poll_interval_ms
    )
    if (
        isinstance(effective_max, bool)
        or not isinstance(effective_max, (int, float))
        or effective_max < poll_interval_ms
    ):
        raise TypeError(
            "max_poll_interval_ms must be a number greater than or equal to poll_interval_ms."
        )
    return int(timeout_ms), int(poll_interval_ms), int(effective_max)


def _format_job_failure_message(job_id: str, job: Mapping[str, Any]) -> str:
    err = job.get("error")
    if isinstance(err, Mapping):
        msg = err.get("message")
        if isinstance(msg, str) and msg.strip():
            return f"Async job '{job_id}' failed: {msg}"
        code = err.get("code")
        if isinstance(code, str) and code.strip():
            return f"Async job '{job_id}' failed ({code})."
    return f"Async job '{job_id}' failed."


def _backoff_seconds(attempt: int, previous: Any) -> float:
    # The server-advertised wait wins: it knows its rate-limit window.
    advertised = getattr(previous, "retry_after", None)
    if advertised is not None:
        return min(advertised * 1000, MAXIMUM_BACKOFF_MS) / 1000
    exponential = BASE_BACKOFF_MS * 2 ** (attempt - 1)
    # Jitter avoids a thundering herd of clients that failed together.
    jitter = exponential * 0.25 * random.random()
    return min(exponential + jitter, MAXIMUM_BACKOFF_MS) / 1000


class ZumpoClient(_SyncResourcesMixin):
    """Synchronous client for the zumpo API.

    Pass ``api_key`` (``sk_...``) or ``session_token``, or
    omit both to read ``ZUMPO_API_KEY`` from the environment.
    """

    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        session_token: Optional[str] = None,
        base_url: Optional[str] = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        timeout_ms: int = DEFAULT_TIMEOUT_MS,
        http_client: Optional[httpx.Client] = None,
    ) -> None:
        self._authorization = _resolve_credentials(api_key, session_token)
        _validate_client_options(max_retries=max_retries, timeout_ms=timeout_ms)

        self._base_url = (base_url or DEFAULT_BASE_URL).rstrip("/")
        self._max_retries = max_retries
        self._timeout_ms = timeout_ms
        self._owns_http_client = http_client is None
        self._http = http_client or httpx.Client()

    def close(self) -> None:
        if self._owns_http_client:
            self._http.close()

    def __enter__(self) -> "ZumpoClient":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def request(
        self,
        operation_id: OperationId,
        *,
        path: Optional[PathParams] = None,
        query: Optional[QueryParams] = None,
        body: Any = None,
        files: Optional[RequestFiles] = None,
        data: Optional[RequestData] = None,
        headers: Optional[Mapping[str, str]] = None,
        content_type: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> Any:
        """Call one API operation by its ``operationId`` and return the parsed JSON."""
        operation = _validate_operation(operation_id, "ZumpoClient")
        return self._execute(
            operation,
            path,
            query,
            body,
            idempotency_key,
            files=files,
            data=data,
            extra_headers=headers,
            content_type=content_type,
        )

    def paginate(
        self,
        operation_id: OperationId,
        *,
        path: Optional[PathParams] = None,
        query: Optional[QueryParams] = None,
    ) -> Iterator[Any]:
        """Follow the cursor of a list operation and yield rows one at a time."""
        operation = _validate_paginated_operation(operation_id, "ZumpoClient")
        cursor: Optional[str] = None
        for _ in range(MAXIMUM_PAGES):
            page_query: Dict[str, Any] = dict(query or {})
            if cursor:
                page_query["cursor"] = cursor
            result = self._execute(operation, path, page_query, None, None) or {}
            for row in result.get("data") or []:
                yield row
            # hasMore without a cursor stops: continuing would refetch the
            # same page forever.
            if not result.get("hasMore") or not result.get("nextCursor"):
                return
            cursor = result["nextCursor"]

    def track(
        self,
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
    ) -> Dict[str, Any]:
        """Send a single conversion event via ``POST /v1/events`` with client-side guards."""
        built = build_track_request(
            event_name,
            eventName=eventName,
            profile_id=profile_id,
            event_id=event_id,
            eventId=eventId,
            order_id=order_id,
            event_time=event_time,
            value=value,
            currency=currency,
            user=user,
            items=items,
            source_url=source_url,
            campaign=campaign,
            action_source=action_source,
            consent=consent,
            destinations=destinations,
            platform_data=platform_data,
            properties=properties,
            idempotency_key=idempotency_key,
        )
        response = self.events.send_events(
            body=built.body,
            idempotency_key=built.idempotency_key,
        )
        return {"event_id": built.event_id, "response": response}

    def wait_for_job(
        self,
        job_or_id: Union[str, Mapping[str, Any]],
        *,
        timeout_ms: int = DEFAULT_JOB_WAIT_TIMEOUT_MS,
        poll_interval_ms: int = DEFAULT_JOB_POLL_INTERVAL_MS,
        max_poll_interval_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Poll ``GET /v1/jobs/{job_id}`` until the job succeeds, fails, or times out."""
        job_id, initial = _resolve_job_input(job_or_id)
        timeout_ms, poll_interval_ms, max_poll_ms = _validate_wait_for_job_options(
            timeout_ms=timeout_ms,
            poll_interval_ms=poll_interval_ms,
            max_poll_interval_ms=max_poll_interval_ms,
        )
        if initial is not None:
            status = initial.get("status")
            if status == "succeeded":
                return initial
            if status == "failed":
                raise ZumpoJobError(
                    reason="failed",
                    job_id=job_id,
                    message=_format_job_failure_message(job_id, initial),
                    job=initial,
                )

        deadline = time.monotonic() + (timeout_ms / 1000.0)
        delay_s = poll_interval_ms / 1000.0
        max_delay_s = max_poll_ms / 1000.0

        while True:
            snapshot = self._execute(
                _GET_JOB_OPERATION, {"jobId": job_id}, None, None, None
            )
            job_dict = dict(snapshot) if isinstance(snapshot, Mapping) else {"id": job_id}
            status = job_dict.get("status")
            if status == "succeeded":
                return job_dict
            if status == "failed":
                raise ZumpoJobError(
                    reason="failed",
                    job_id=job_id,
                    message=_format_job_failure_message(job_id, job_dict),
                    job=job_dict,
                )

            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                raise ZumpoJobError(
                    reason="timeout",
                    job_id=job_id,
                    message=f"Timed out after {timeout_ms} ms waiting for job '{job_id}'.",
                    job=job_dict,
                )

            sleep_s = min(delay_s, remaining_s)
            if sleep_s > 0:
                time.sleep(sleep_s)
            if time.monotonic() >= deadline:
                raise ZumpoJobError(
                    reason="timeout",
                    job_id=job_id,
                    message=f"Timed out after {timeout_ms} ms waiting for job '{job_id}'.",
                    job=job_dict,
                )
            if delay_s > 0:
                delay_s = min(delay_s * _JOB_POLL_BACKOFF_FACTOR, max_delay_s)

    def _execute(
        self,
        operation: Operation,
        path: Optional[PathParams],
        query: Optional[QueryParams],
        body: Any,
        idempotency_key: Optional[str],
        *,
        files: Optional[RequestFiles] = None,
        data: Optional[RequestData] = None,
        extra_headers: Optional[Mapping[str, str]] = None,
        content_type: Optional[str] = None,
    ) -> Any:
        url, headers, content, prepared_data, prepared_files = _prepare_request(
            base_url=self._base_url,
            authorization=self._authorization,
            operation=operation,
            path=path,
            query=query,
            body=body,
            files=files,
            data=data,
            extra_headers=extra_headers,
            content_type=content_type,
            idempotency_key=idempotency_key,
        )

        timeout = self._timeout_ms / 1000
        last_error: Optional[Union[ZumpoApiError, ZumpoConnectionError]] = None
        for attempt in range(self._max_retries + 1):
            if attempt > 0:
                time.sleep(_backoff_seconds(attempt, last_error))
            try:
                with self._http.stream(
                    operation.method,
                    url,
                    headers=headers,
                    content=content,
                    data=prepared_data,
                    files=prepared_files,
                    timeout=timeout,
                ) as response:
                    response_body = _read_json(response)
            except ZumpoConnectionError:
                # A partial or oversized body is not replayed.
                raise
            except httpx.TransportError as error:
                last_error = ZumpoConnectionError(
                    f"Could not reach the zumpo API at {self._base_url}."
                )
                last_error.__cause__ = error
                continue

            if 200 <= response.status_code < 300:
                return response_body
            api_error = to_api_error(response.status_code, response_body)
            if not api_error.retryable:
                raise api_error
            api_error.retry_after = _retry_after_seconds(response)
            last_error = api_error

        raise last_error or ZumpoConnectionError("Request failed.")
