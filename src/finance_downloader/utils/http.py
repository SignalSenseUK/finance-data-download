"""HTTP helpers: secret redaction, error classification, and status-aware retries."""

from __future__ import annotations

import email.utils
import math
import re
import threading
from datetime import datetime, timezone
from typing import Any

import requests
from tenacity import RetryCallState, retry, retry_if_exception, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential

from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import ErrorCode

# Shorter values would be replaced inside ordinary words; key-like query params are still
# redacted by name regardless of length.
MIN_SECRET_LENGTH = 8
MAX_RETRY_AFTER_SECONDS = 60.0

_SECRETS_LOCK = threading.Lock()
_SECRETS: set[str] = set()

_SENSITIVE_PARAM_RE = re.compile(
    r"(?i)((?:[?&](?:api_token|token|apikey|api_key|key)"
    r"|\b(?:api_token|token|apikey|api_key))=)([^&\s'\"<>)\]]+)"
)


def register_secret(value: str) -> None:
    """Register a secret value to be redacted from logs and error messages."""
    value = (value or "").strip()
    if len(value) < MIN_SECRET_LENGTH:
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


def _parse_retry_after(header_value: str | None) -> float | None:
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into non-negative seconds."""
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        seconds = float(stripped)
        if not math.isfinite(seconds):
            return None
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(stripped)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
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

    # Raised "from None": the requests exception text holds the full URL including key
    # params, and a chained cause is printed verbatim in any traceback.
    try:
        resp = getter(url, params=params, headers=headers, timeout=timeout)
    except (
        requests.Timeout,
        requests.ConnectionError,
        requests.exceptions.ChunkedEncodingError,
    ) as exc:
        raise ProviderError(
            ErrorCode.PROVIDER_TIMEOUT,
            redact(
                f"Request to {safe_url} timed out or the connection failed "
                f"({type(exc).__name__}: {exc})"
            ),
            retryable=True,
        ) from None
    except requests.exceptions.ContentDecodingError as exc:
        raise ProviderError(
            ErrorCode.PARSE_ERROR,
            redact(f"Could not decode response body from {safe_url} ({type(exc).__name__}: {exc})"),
            retryable=False,
        ) from None
    except requests.RequestException as exc:
        raise ProviderError(
            ErrorCode.PROVIDER_HTTP,
            redact(f"HTTP request to {safe_url} failed ({type(exc).__name__}: {exc})"),
            retryable=False,
        ) from None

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

    body_snippet = ""
    raw_text = getattr(resp, "text", None)
    if isinstance(raw_text, str) and raw_text.strip():
        body_snippet = f": {raw_text.strip()[:300]}"

    raise ProviderError(
        ErrorCode.PROVIDER_HTTP,
        redact(f"HTTP {status} client error for {resp_url}{body_snippet}"),
        status=status,
        retryable=False,
    )


def _is_retryable_provider_error(exc: BaseException) -> bool:
    return isinstance(exc, ProviderError) and exc.retryable


class _WaitRetryAfterOrExponential(wait_base):
    """Honour ProviderError.retry_after (capped) when present, else exponential 1-10 s."""

    def __init__(self) -> None:
        self._exp = wait_exponential(multiplier=1, min=1, max=10)

    def __call__(self, retry_state: RetryCallState) -> float:
        outcome = retry_state.outcome
        if outcome is not None:
            exc = outcome.exception()
            if isinstance(exc, ProviderError) and exc.retry_after is not None:
                return max(0.0, min(exc.retry_after, MAX_RETRY_AFTER_SECONDS))
        return self._exp(retry_state)


provider_retry = retry(
    stop=stop_after_attempt(3),
    wait=_WaitRetryAfterOrExponential(),
    retry=retry_if_exception(_is_retryable_provider_error),
    reraise=True,
)
