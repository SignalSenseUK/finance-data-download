"""Tests for utils/http.py, secret redaction, retries, and loguru redaction patcher."""

from __future__ import annotations

import sys
from unittest.mock import MagicMock

import pytest
import requests
from loguru import logger
from tenacity import RetryCallState

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import DataType, ErrorCode, ProviderConfig
from finance_downloader.utils import http
from finance_downloader.utils.logging import _redacted_exception, setup_logging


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
        secret = "DUMMY_BEARER_TOKEN_XYZ_987654"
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

    def test_429_retry_after_parsed_uncapped(self):
        """The header value is kept as sent; the retry wait applies the 60 s cap."""
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(429, headers={"Retry-After": "180"})

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        assert exc_info.value.retry_after == 180.0

    @pytest.mark.parametrize("bad_header", ["nan", "NaN", "inf", "-inf"])
    def test_429_non_finite_retry_after_ignored(self, bad_header):
        session = MagicMock(spec=requests.Session)
        session.get.return_value = _mock_response(429, headers={"Retry-After": bad_header})

        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")

        assert exc_info.value.retry_after is None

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
        waiter = http._WaitRetryAfterOrExponential()
        state = MagicMock(spec=RetryCallState)
        state.outcome = MagicMock()
        state.outcome.exception.return_value = ProviderError(
            ErrorCode.RATE_LIMITED, "429", status=429, retryable=True, retry_after=25.0
        )
        assert waiter(state) == 25.0

        state.outcome.exception.return_value = ProviderError(
            ErrorCode.RATE_LIMITED, "429", status=429, retryable=True, retry_after=120.0
        )
        assert waiter(state) == http.MAX_RETRY_AFTER_SECONDS == 60.0


class TestSecretHandling:
    def test_classified_errors_do_not_chain_the_raw_exception(self):
        """The raw requests exception (with the full URL) is not kept as cause or context."""
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = requests.ConnectionError(
            "Max retries exceeded with url: /eod?api_token=CHAINED_SECRET_99"
        )
        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")
        err = exc_info.value
        assert err.__cause__ is None
        assert err.__suppress_context__ is True
        assert "ConnectionError" in str(err)
        assert "CHAINED_SECRET_99" not in str(err)

    def test_short_secrets_are_not_registered(self):
        """Values shorter than MIN_SECRET_LENGTH would corrupt ordinary words."""
        http.register_secret("demo")
        http.register_secret("  ab  ")
        text = "Failed to establish a demo connection"
        assert http.redact(text) == text

    def test_registered_secret_is_stripped(self):
        http.register_secret("  PADDED_SECRET_777  ")
        assert http.redact("key is PADDED_SECRET_777 here") == "key is *** here"

    def test_logged_exception_chain_and_locals_are_redacted(self, tmp_path):
        """Tracebacks written by setup_logging sinks contain neither secrets nor local values."""
        secret = "TRACEBACK_SECRET_314159"
        http.register_secret(secret)
        log_file = tmp_path / "run.log"
        setup_logging(level="INFO", log_file=str(log_file))

        def failing_call(params):
            try:
                raise requests.ConnectionError(f"url: /eod?api_token={params['api_token']}")
            except requests.ConnectionError as exc:
                raise ValueError(f"wrapped failure for {params['api_token']}") from exc

        try:
            failing_call({"api_token": secret})
        except ValueError:
            logger.exception("download crashed")
        logger.remove()

        written = log_file.read_text(encoding="utf-8")
        assert "download crashed" in written
        assert "ValueError" in written
        assert "ConnectionError" in written
        assert secret not in written

    def test_redacted_exception_copies_notes_on_any_python(self):
        """Notes are copied by assigning __notes__, since add_note() needs Python 3.11."""
        secret = "NOTE_SECRET_TOKEN_123456"
        http.register_secret(secret)
        exc = ValueError("boom")
        exc.__notes__ = [f"note with {secret}"]

        copy = _redacted_exception(exc, {})

        assert copy.__notes__ == ["note with ***"]
        assert exc.__notes__ == [f"note with {secret}"]

    @pytest.mark.skipif(sys.version_info < (3, 11), reason="tracebacks show notes from 3.11")
    def test_logged_exception_notes_are_redacted(self, tmp_path):
        secret = "NOTE_SECRET_TOKEN_654321"
        http.register_secret(secret)
        log_file = tmp_path / "run.log"
        setup_logging(level="INFO", log_file=str(log_file))

        err = ValueError("wrapped failure")
        err.add_note(f"note with {secret} and context")
        try:
            raise err
        except ValueError:
            logger.exception("download crashed")
        logger.remove()

        written = log_file.read_text(encoding="utf-8")
        assert "note with *** and context" in written
        assert secret not in written

    def test_extra_values_are_redacted(self):
        secret = "EXTRA_SECRET_271828"
        http.register_secret(secret)
        setup_logging(level="INFO")
        captured: list[str] = []
        sink_id = logger.add(
            lambda msg: captured.append(str(msg)), level="INFO", format="{message} {extra[url]}"
        )
        try:
            logger.bind(url=f"https://api.example.com/eod?token={secret}").info("calling")
        finally:
            logger.remove(sink_id)
        assert len(captured) == 1
        assert secret not in captured[0]
        assert "token=***" in captured[0]


class TestBodyReadErrors:
    def test_chunked_encoding_error_is_retryable_timeout(self):
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = requests.exceptions.ChunkedEncodingError("IncompleteRead")
        attempts = 0

        @http.provider_retry
        def fetch():
            nonlocal attempts
            attempts += 1
            return http.get(session, "https://api.example.com/eod")

        fetch.retry.sleep = lambda _: None  # type: ignore[attr-defined]
        with pytest.raises(ProviderError) as exc_info:
            fetch()
        assert exc_info.value.code == ErrorCode.PROVIDER_TIMEOUT
        assert exc_info.value.retryable is True
        assert attempts == 3

    def test_content_decoding_error_is_parse_error(self):
        session = MagicMock(spec=requests.Session)
        session.get.side_effect = requests.exceptions.ContentDecodingError("bad gzip")
        with pytest.raises(ProviderError) as exc_info:
            http.get(session, "https://api.example.com/eod")
        assert exc_info.value.code == ErrorCode.PARSE_ERROR
        assert exc_info.value.retryable is False
