from __future__ import annotations

from typing import Any, Dict, Optional

# Mirrors @zumpo/sdk error handling. The error envelope is the API contract
# (docs: "Errors"), so both SDKs read the same fields with the same fallbacks.


class ZumpoError(Exception):
    """Base class for every error raised by the zumpo SDK."""


class ZumpoApiError(ZumpoError):
    """The API answered with a non-2xx status."""

    def __init__(
        self,
        *,
        status: int,
        type: str,
        code: str,
        message: str,
        param: Optional[str] = None,
        request_id: Optional[str] = None,
        doc_url: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
        platform: Optional[str] = None,
        platform_error: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.type = type
        self.code = code
        self.message = message
        self.param = param
        self.request_id = request_id
        self.doc_url = doc_url
        self.details = details
        self.platform = platform
        self.platform_error = platform_error
        # Seconds advertised by Retry-After on the last retryable answer.
        self.retry_after: Optional[float] = None

    @property
    def retryable(self) -> bool:
        # 4xx repeats the same answer; only 429 and 5xx are transient.
        return self.status == 429 or self.status >= 500

    def __repr__(self) -> str:
        return (
            f"ZumpoApiError(status={self.status}, code={self.code!r}, "
            f"request_id={self.request_id!r}, message={self.message!r})"
        )


class ZumpoConnectionError(ZumpoError):
    """The API could not be reached, or its response could not be read."""


class ZumpoSignatureError(ZumpoError):
    """A webhook request failed signature or timestamp verification."""


class ZumpoJobError(ZumpoError):
    """An async job failed or timed out while waiting for completion."""

    def __init__(
        self,
        *,
        reason: str,
        job_id: str,
        message: str,
        job: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.job_id = job_id
        self.message = message
        self.job = job

    def __repr__(self) -> str:
        return (
            f"ZumpoJobError(reason={self.reason!r}, job_id={self.job_id!r}, "
            f"message={self.message!r})"
        )


def _text(value: Any) -> Optional[str]:
    return value if isinstance(value, str) and value != "" else None


def _record(value: Any) -> Optional[Dict[str, Any]]:
    return value if isinstance(value, dict) else None


def to_api_error(status: int, body: Any) -> ZumpoApiError:
    envelope = body if isinstance(body, dict) else {}
    return ZumpoApiError(
        status=status,
        type=_text(envelope.get("type")) or "api_error",
        code=_text(envelope.get("code")) or "unknown_error",
        message=_text(envelope.get("error")) or f"Request failed with status {status}",
        param=_text(envelope.get("param")),
        request_id=_text(envelope.get("requestId")),
        doc_url=_text(envelope.get("docUrl")),
        details=_record(envelope.get("details")),
        platform=_text(envelope.get("platform")),
        platform_error=_record(envelope.get("platformError")),
    )
