"""Tests for utils/http.py, secret redaction, retries, and loguru redaction patcher."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
import requests
from loguru import logger
from tenacity import RetryCallState

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import DataType, ErrorCode, ProviderConfig
from finance_downloader.utils import http
from finance_downloader.utils.logging import setup_logging


def _mock_response(status_code: int, url: str = "https://api.example.com/data", headers=None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = url
    resp.headers = headers or {}
    return resp


class TestRedaction:
    def test_redact_query_params(self):
        url = (
            "https://api.example.com/v1/eod?symbol=AAPL"
            "&api_token=tok1&token=tok2&apikey=tok3&api_key=tok4&key=tok5&fmt=json"
        )
        redacted = http.redact_url(url)
        for secret in ("tok1", "tok2", "tok3", "tok4", "tok5"):
            assert secret not in redacted
        assert "api_token=***" in redacted
        assert "token=***" in redacted
        assert "apikey=***" in redacted
        assert "api_key=***" in redacted
        assert "key=***" in redacted
        assert "symbol=AAPL" in redacted
        assert "fmt=json" in redacted

    def test_redact_registered_secret(self):
        secret = "SUPER_SECRET_KEY_XYZ_987654"
        http.register_secret(secret)
        msg = f"Failed request with header Bearer {secret} to endpoint"
        redacted = http.redact(msg)
        assert secret not in redacted
        assert "Bearer ***" in redacted

    def test_base_provider_registers_api_key(self, monkeypatch):
        secret = "PROVIDER_INIT_SECRET_123456"
        monkeypatch.setenv("TEST_DUMMY_KEY", secret)

        class DummyProvider(BaseProvider):
            name = "dummy_secret"
            supported_data_types = [DataType.EOD_PRICES]

            def download(self, job, start_override=None):
                raise NotImplementedError

            def get_last_available_date(self, symbol, data_type):
                return None

        DummyProvider(config=ProviderConfig(api_key_env="TEST_DUMMY_KEY"))
        assert secret not in http.redact(f"error with {secret}")

    def test_logging_patcher_redacts_secrets_and_params(self):
        secret = "LOGURU_SECRET_VALUE_4242"
        http.register_secret(secret)
        setup_logging(level="INFO")

        captured: list[str] = []
        sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")
        try:
            logger.error(
                f"Call failed for https://api.example.com?api_token=inline_tok and secret {secret}"
            )
        finally:
            logger.remove(sink_id)

        assert len(captured) == 1
        assert secret not in captured[0]
        assert "inline_tok" not in captured[0]
        assert "api_token=***" in captured[0]
        assert "***" in captured[0]


class TestHttpGetClassification:
    @pytest.mark.parametrize("exc_cls", [requests.Timeout, requests.ConnectionError])
    def test_timeout_and_connection_error(self, exc_cls):
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = exc_cls("boom api_token=secret123")

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod?api_token=secret123")

        err = exc_info.value
        assert err.code == ErrorCode.PROVIDER_TIMEOUT
        assert err.retryable is True
        assert "secret123" not in str(err)

    def test_429_rate_limited_with_retry_after(self):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(
            429,
            url="https://api.example.com/eod?token=mysecret",
            headers={"Retry-After": "12"},
        )

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        err = exc_info.value
        assert err.code == ErrorCode.RATE_LIMITED
        assert err.status == 429
        assert err.retryable is True
        assert err.retry_after == 12.0
        assert "mysecret" not in str(err)

    def test_429_retry_after_capped_at_60s(self):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(429, headers={"Retry-After": "180"})

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        assert exc_info.value.retry_after == 60.0

    @pytest.mark.parametrize("status", [500, 502, 503, 504])
    def test_5xx_retryable_provider_http(self, status):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(status)

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        err = exc_info.value
        assert err.code == ErrorCode.PROVIDER_HTTP
        assert err.status == status
        assert err.retryable is True

    @pytest.mark.parametrize("status", [401, 403])
    def test_401_403_non_retryable_provider_auth(self, status):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(status)

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        err = exc_info.value
        assert err.code == ErrorCode.PROVIDER_AUTH
        assert err.status == status
        assert err.retryable is False

    def test_404_default_symbol_unknown_and_override(self):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(404)

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod/BAD")
        assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
        assert exc_info.value.retryable is False

        with pytest.raises(ProviderError) as exc_info2:
            http.get(
                session,
                "https://api.example.com/curve/2026",
                not_found=ErrorCode.PROVIDER_HTTP,
            )
        assert exc_info2.value.code == ErrorCode.PROVIDER_HTTP
        assert exc_info2.value.retryable is False

    def test_other_4xx_non_retryable_provider_http(self):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(400)

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        err = exc_info.value
        assert err.code == ErrorCode.PROVIDER_HTTP
        assert err.status == 400
        assert err.retryable is False

    def test_200_returns_response(self):
        session = MagicMock(spec=requests.Session)
        resp = _mock_response(200)
        session.get.return_value = resp
        assert http.get(session, "https://api.example.com/eod") is resp


class TestProviderRetry:
    @pytest.mark.parametrize("status", [401, 403, 404])
    def test_non_retryable_statuses_not_retried(self, status):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(status)
        attempts = 0

        @http.provider_retry
        def fetch():
            nonlocal attempts
            attempts += 1
            return http.get(session, "https://api.example.com/eod")

        fetch.retry.sleep = lambda _: None  # type: ignore[attr-defined]
        with pytest.raises(ProviderError):
            fetch()

        assert attempts == 1

    @pytest.mark.parametrize(
        "side_effect",
        [
            _mock_response(429, headers={"Retry-After": "2"}),
            _mock_response(503),
            requests.Timeout("timed out"),
        ],
    )
    def test_retryable_conditions_retried_three_times(self, side_effect):
        session = MagicMock(spec=requests.Session)
        if isinstance(side_effect, Exception):
            session.get.side_effect = side_effect
        else:
            session.get.return_value = side_effect

        attempts = 0
        sleeps: list[float] = []

        @http.provider_retry
        def fetch():
            nonlocal attempts
            attempts += 1
            return http.get(session, "https://api.example.com/eod")

        fetch.retry.sleep = lambda s: sleeps.append(s)  # type: ignore[attr-defined]
        with pytest.raises(ProviderError):
            fetch()

        assert attempts == 3
        assert len(sleeps) == 2

    def test_wait_honours_retry_after_up_to_60s(self):
        waiter = http._WaitRetryAfterOrExponential(
            multiplier=1, min_wait=1, max_wait=10, max_retry_after=60.0
        )
        state = MagicMock(spec=RetryCallState)
        state.outcome = MagicMock()
        state.outcome.exception.return_value = ProviderError(
            ErrorCode.RATE_LIMITED, "429", status=429, retryable=True, retry_after=25.0
        )
        assert waiter(state) == 25.0

        state.outcome.exception.return_value = ProviderError(
            ErrorCode.RATE_LIMITED, "429", status=429, retryable=True, retry_after=120.0
        )
        assert waiter(state) == 60.0
