"""HTTP helpers: secret redaction, error classification, and status-aware retries."""

from __future__ import annotations

import email.utils
import re
import threading
from datetime import datetime, timezone
from typing import Any

import requests
from tenacity import RetryCallState, retry, retry_if_exception, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential

from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import ErrorCode

_SECRETS_LOCK = threading.Lock()
_SECRETS: set[str] = set()

_SENSITIVE_PARAM_RE = re.compile(
    r"(?i)((?:[?&](?:api_token|token|apikey|api_key|key)"
    r"|\b(?:api_token|token|apikey|api_key))=)([^&\s'\"<>)\]]+)"
)


def register_secret(value: str) -> None:
    """Register a secret value to be redacted from logs and error messages."""
    if not value or not value.strip():
        return
    with _SECRETS_LOCK:
        _SECRETS.add(value)


def redact(text: str) -> str:
    """Replace all registered secrets and sensitive query parameter values with '***'."""
    if not text:
        return text
    result = _SENSITIVE_PARAM_RE.sub(r"\1***", text)
    with _SECRETS_LOCK:
        secrets_snapshot = sorted(_SECRETS, key=len, reverse=True)
    for secret in secrets_snapshot:
        if secret in result:
            result = result.replace(secret, "***")
    return result


def redact_url(url: str) -> str:
    """Redact secrets and sensitive query parameters from a URL."""
    return redact(url)


def _parse_retry_after(header_value: str | None, max_seconds: float = 60.0) -> float | None:
    """Parse an HTTP Retry-After header (seconds or HTTP-date), capped at max_seconds."""
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        seconds = float(stripped)
        return max(0.0, min(seconds, max_seconds))
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(stripped)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, min(delta, max_seconds))
    except (TypeError, ValueError):
        return None


def get(
    session: requests.Session | None,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 30,
    not_found: ErrorCode = ErrorCode.SYMBOL_UNKNOWN,
) -> requests.Response:
    """Perform an HTTP GET and classify network/HTTP errors into ProviderError."""
    getter = session.get if session is not None else requests.get
    safe_url = redact_url(url)

    try:
        resp = getter(url, params=params, headers=headers, timeout=timeout)
    except (requests.Timeout, requests.ConnectionError) as exc:
        raise ProviderError(
            ErrorCode.PROVIDER_TIMEOUT,
            redact(f"Request to {safe_url} timed out or failed to connect: {exc}"),
            retryable=True,
        ) from exc
    except requests.RequestException as exc:
        raise ProviderError(
            ErrorCode.PROVIDER_HTTP,
            redact(f"HTTP request to {safe_url} failed: {exc}"),
            retryable=False,
        ) from exc

    status = resp.status_code
    if status < 400:
        return resp

    resp_url = redact_url(getattr(resp, "url", None) or url)

    if status == 429:
        retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
        raise ProviderError(
            ErrorCode.RATE_LIMITED,
            redact(f"HTTP 429 rate limited for {resp_url}"),
            status=429,
            retryable=True,
            retry_after=retry_after,
        )

    if status in (401, 403):
        raise ProviderError(
            ErrorCode.PROVIDER_AUTH,
            redact(f"HTTP {status} authentication/authorization error for {resp_url}"),
            status=status,
            retryable=False,
        )

    if status == 404:
        raise ProviderError(
            not_found,
            redact(f"HTTP 404 not found for {resp_url}"),
            status=404,
            retryable=False,
        )

    if 500 <= status < 600:
        raise ProviderError(
            ErrorCode.PROVIDER_HTTP,
            redact(f"HTTP {status} server error for {resp_url}"),
            status=status,
            retryable=True,
        )

    raise ProviderError(
        ErrorCode.PROVIDER_HTTP,
        redact(f"HTTP {status} client error for {resp_url}"),
        status=status,
        retryable=False,
    )


def _is_retryable_provider_error(exc: BaseException) -> bool:
    return isinstance(exc, ProviderError) and exc.retryable


class _WaitRetryAfterOrExponential(wait_base):
    """Honour ProviderError.retry_after (capped at 60s) when present, else exponential backoff."""

    def __init__(
        self,
        *,
        multiplier: float = 1,
        min_wait: float = 1,
        max_wait: float = 10,
        max_retry_after: float = 60.0,
    ) -> None:
        self._exp = wait_exponential(multiplier=multiplier, min=min_wait, max=max_wait)
        self._max_retry_after = max_retry_after

    def __call__(self, retry_state: RetryCallState) -> float:
        outcome = retry_state.outcome
        if outcome is not None:
            exc = outcome.exception()
            if isinstance(exc, ProviderError) and exc.retry_after is not None:
                return max(0.0, min(exc.retry_after, self._max_retry_after))
        return self._exp(retry_state)


provider_retry = retry(
    stop=stop_after_attempt(3),
    wait=_WaitRetryAfterOrExponential(multiplier=1, min_wait=1, max_wait=10, max_retry_after=60.0),
    retry=retry_if_exception(_is_retryable_provider_error),
    reraise=True,
)
