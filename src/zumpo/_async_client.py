from __future__ import annotations

import asyncio
import time
from datetime import datetime
from typing import Any, AsyncIterator, Dict, Mapping, Optional, Sequence, Union

import httpx

from ._client import (
    DEFAULT_JOB_POLL_INTERVAL_MS,
    DEFAULT_JOB_WAIT_TIMEOUT_MS,
    PathParams,
    QueryParams,
    RequestData,
    RequestFiles,
    _GET_JOB_OPERATION,
    _JOB_POLL_BACKOFF_FACTOR,
    _backoff_seconds,
    _decode_response_chunks,
    _format_job_failure_message,
    _prepare_request,
    _resolve_credentials,
    _resolve_job_input,
    _retry_after_seconds,
    _validate_client_options,
    _validate_operation,
    _validate_paginated_operation,
    _validate_wait_for_job_options,
)
from ._errors import ZumpoApiError, ZumpoConnectionError, ZumpoJobError, to_api_error
from ._generated import (
    DEFAULT_BASE_URL,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_MS,
    MAXIMUM_PAGES,
    RESPONSE_READ_MAX_BYTES,
    Operation,
    OperationId,
)
from ._resources import _AsyncResourcesMixin
from ._track import build_track_request


async def _aread_json(response: httpx.Response) -> Any:
    # Bounded read: an oversized body (e.g. a proxy error page) is rejected,
    # never truncated into plausible-looking partial JSON.
    chunks = []
    received = 0
    try:
        async for chunk in response.aiter_bytes():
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


class AsyncZumpoClient(_AsyncResourcesMixin):
    """Asynchronous client for the zumpo API.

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
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self._authorization = _resolve_credentials(api_key, session_token)
        _validate_client_options(max_retries=max_retries, timeout_ms=timeout_ms)

        self._base_url = (base_url or DEFAULT_BASE_URL).rstrip("/")
        self._max_retries = max_retries
        self._timeout_ms = timeout_ms
        self._owns_http_client = http_client is None
        self._http = http_client or httpx.AsyncClient()

    async def aclose(self) -> None:
        if self._owns_http_client:
            await self._http.aclose()

    async def __aenter__(self) -> "AsyncZumpoClient":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    async def request(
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
        operation = _validate_operation(operation_id, "AsyncZumpoClient")
        return await self._execute(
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

    async def paginate(
        self,
        operation_id: OperationId,
        *,
        path: Optional[PathParams] = None,
        query: Optional[QueryParams] = None,
    ) -> AsyncIterator[Any]:
        """Follow the cursor of a list operation and yield rows one at a time."""
        operation = _validate_paginated_operation(operation_id, "AsyncZumpoClient")
        cursor: Optional[str] = None
        for _ in range(MAXIMUM_PAGES):
            page_query: Dict[str, Any] = dict(query or {})
            if cursor:
                page_query["cursor"] = cursor
            result = await self._execute(operation, path, page_query, None, None) or {}
            for row in result.get("data") or []:
                yield row
            # hasMore without a cursor stops: continuing would refetch the
            # same page forever.
            if not result.get("hasMore") or not result.get("nextCursor"):
                return
            cursor = result["nextCursor"]

    def apaginate(
        self,
        operation_id: OperationId,
        *,
        path: Optional[PathParams] = None,
        query: Optional[QueryParams] = None,
    ) -> AsyncIterator[Any]:
        """Follow the cursor of a list operation asynchronously and yield rows one at a time."""
        return self.paginate(operation_id, path=path, query=query)

    async def track(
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
        response = await self.events.send_events(
            body=built.body,
            idempotency_key=built.idempotency_key,
        )
        return {"event_id": built.event_id, "response": response}

    async def wait_for_job(
        self,
        job_or_id: Union[str, Mapping[str, Any]],
        *,
        timeout_ms: int = DEFAULT_JOB_WAIT_TIMEOUT_MS,
        poll_interval_ms: int = DEFAULT_JOB_POLL_INTERVAL_MS,
        max_poll_interval_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Poll ``GET /v1/jobs/{job_id}`` asynchronously until completion or timeout."""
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
            snapshot = await self._execute(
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
                await asyncio.sleep(sleep_s)
            if time.monotonic() >= deadline:
                raise ZumpoJobError(
                    reason="timeout",
                    job_id=job_id,
                    message=f"Timed out after {timeout_ms} ms waiting for job '{job_id}'.",
                    job=job_dict,
                )
            if delay_s > 0:
                delay_s = min(delay_s * _JOB_POLL_BACKOFF_FACTOR, max_delay_s)

    async def _execute(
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
                await asyncio.sleep(_backoff_seconds(attempt, last_error))
            try:
                async with self._http.stream(
                    operation.method,
                    url,
                    headers=headers,
                    content=content,
                    data=prepared_data,
                    files=prepared_files,
                    timeout=timeout,
                ) as response:
                    response_body = await _aread_json(response)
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
