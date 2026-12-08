"""Structured error hierarchy for finance downloader."""

from __future__ import annotations

from finance_downloader.core.models import ErrorCode


class ProviderError(Exception):
    """Classified provider or storage error with retry metadata.

    Callers MUST pass an already-redacted message when constructing ProviderError.
    """

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        *,
        status: int | None = None,
        retryable: bool = False,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.retry_after = retry_after
