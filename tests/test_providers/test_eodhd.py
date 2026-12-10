"""Tests for EODHD provider."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pytest
import requests
from loguru import logger

from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    AppConfig,
    DataType,
    DownloadJob,
    ErrorCode,
    ProviderConfig,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.providers.eodhd import BASE_URL, EodhdProvider
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.logging import setup_logging


@pytest.fixture
def eodhd():
    return EodhdProvider(config=ProviderConfig(api_key_env="EODHD_API_KEY"))


def test_provider_metadata(eodhd):
    assert eodhd.name == "eodhd"
    assert DataType.EOD_PRICES in eodhd.supported_data_types
    assert DataType.DIVIDENDS in eodhd.supported_data_types
    assert DataType.SPLITS in eodhd.supported_data_types
    assert DataType.FUNDAMENTALS in eodhd.supported_data_types
    assert not eodhd.supports(DataType.ECONOMIC)


def test_requires_api_key(eodhd):
    assert eodhd.requires_api_key()


def test_symbol_formatting(eodhd):
    """Test that symbols without exchange suffix get .US appended."""
    assert eodhd._symbol("AAPL") == "AAPL.US"
    assert eodhd._symbol("VOD.LSE") == "VOD.LSE"
    assert eodhd._symbol("BMW.XETRA") == "BMW.XETRA"


@patch.object(EodhdProvider, "_get")
def test_download_eod(mock_get, eodhd):
    """Test EOD prices download with mocked API."""
    mock_get.return_value = [
        {
            "date": "2024-01-02",
            "open": 150.0,
            "high": 155.0,
            "low": 149.0,
            "close": 154.0,
            "volume": 1000000,
            "adjusted_close": 153.5,
        },
        {
            "date": "2024-01-03",
            "open": 154.0,
            "high": 158.0,
            "low": 153.0,
            "close": 157.0,
            "volume": 1100000,
            "adjusted_close": 156.5,
        },
    ]

    job = DownloadJob(
        name="test",
        provider="eodhd",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        start_date=date(2024, 1, 1),
    )

    df = eodhd.download(job)
    assert not df.empty
    assert "open" in df.columns
    assert "close" in df.columns
    assert "adjusted_close" in df.columns
    assert "adj_close" not in df.columns
    assert list(df["adjusted_close"]) == [153.5, 156.5]
    assert df.index.name == "date"


@patch.object(EodhdProvider, "_get")
def test_download_eod_empty(mock_get, eodhd):
    """Test EOD download when API returns empty."""
    mock_get.return_value = []

    job = DownloadJob(
        name="test",
        provider="eodhd",
        data_type=DataType.EOD_PRICES,
        symbols=["INVALID"],
        start_date=date(2024, 1, 1),
    )

    df = eodhd.download(job)
    assert df.empty


@patch.object(EodhdProvider, "_get")
def test_download_dividends(mock_get, eodhd):
    """Test dividend download with mocked API."""
    mock_get.return_value = [
        {"date": "2024-02-09", "value": 0.24},
        {"date": "2024-05-10", "value": 0.25},
    ]

    job = DownloadJob(
        name="test",
        provider="eodhd",
        data_type=DataType.DIVIDENDS,
        symbols=["AAPL"],
        start_date=date(2024, 1, 1),
    )

    df = eodhd.download(job)
    assert not df.empty
    assert "amount" in df.columns


@patch.object(EodhdProvider, "_get")
def test_get_last_available_date(mock_get, eodhd):
    """Test getting last available date from EODHD."""
    mock_get.return_value = [{"date": "2024-12-31", "open": 150, "close": 152}]

    result = eodhd.get_last_available_date("AAPL", DataType.EOD_PRICES)
    assert result == date(2024, 12, 31)


@pytest.mark.parametrize(
    "data_type",
    [DataType.EOD_PRICES, DataType.DIVIDENDS, DataType.SPLITS, DataType.FUNDAMENTALS],
)
def test_eodhd_404_is_symbol_unknown_and_not_retried(monkeypatch, data_type):
    monkeypatch.setenv("EODHD_API_KEY", "eodhd_secret_404_key")
    provider = EodhdProvider()
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 404
    resp.url = f"{BASE_URL}/eod/BAD.US?api_token=eodhd_secret_404_key"
    resp.headers = {}
    provider._session.get.return_value = resp

    job = DownloadJob(
        name="test",
        provider="eodhd",
        data_type=data_type,
        symbols=["BAD"],
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
    assert exc_info.value.retryable is False
    assert provider._session.get.call_count == 1
    assert "eodhd_secret_404_key" not in str(exc_info.value)


def test_eodhd_failing_request_redacts_api_key_in_result_and_logs(monkeypatch, tmp_path):
    secret = "EODHD_SECRET_TOKEN_999888"
    monkeypatch.setenv("EODHD_API_KEY", secret)
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")

    reg = ProviderRegistry()
    reg.register(EodhdProvider)
    provider = reg.get_provider("eodhd", ProviderConfig(api_key_env="EODHD_API_KEY"))
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.side_effect = requests.ConnectionError(
        f"Failed GET {BASE_URL}/eod/AAPL.US?api_token={secret}&fmt=json"
    )
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._get.retry.sleep = lambda _: None  # type: ignore[attr-defined]

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"eodhd": ProviderConfig(api_key_env="EODHD_API_KEY")},
        jobs=[
            DownloadJob(
                name="eodhd_job",
                provider="eodhd",
                data_type=DataType.EOD_PRICES,
                symbols=["AAPL"],
            )
        ],
    )
    try:
        runner = DownloadRunner(cfg, reg)
        results = runner.run_all_jobs()
    finally:
        logger.remove(sink_id)

    res = results[0].results[0]
    assert not res.success
    assert res.error_code == ErrorCode.PROVIDER_TIMEOUT
    assert provider._session.get.call_count == 3
    assert secret not in (res.error or "")
    assert all(secret not in line for line in captured)


@pytest.mark.parametrize("data_type", [DataType.EOD_PRICES, DataType.DIVIDENDS, DataType.SPLITS])
@pytest.mark.parametrize(
    "body",
    [
        [{"value": 0.24}],  # records without a date
        [{"date": "not-a-date", "close": 1.0}],  # unparseable date string
        {"error": "Ticker not found"},  # error object with HTTP 200
    ],
)
@patch.object(EodhdProvider, "_get")
def test_malformed_time_series_body_is_parse_error(mock_get, eodhd, data_type, body):
    mock_get.return_value = body
    job = DownloadJob(name="test", provider="eodhd", data_type=data_type, symbols=["AAPL"])
    with pytest.raises(ProviderError) as exc_info:
        eodhd.download(job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR


def test_api_key_env_defaults_when_config_omits_it(monkeypatch):
    """A config entry without api_key_env still reads EODHD_API_KEY and keeps other settings."""
    monkeypatch.setenv("EODHD_API_KEY", "eodhd_default_env_key_1")
    provider = EodhdProvider(config=ProviderConfig(rate_limit_per_minute=7))
    assert provider.api_key == "eodhd_default_env_key_1"
    assert provider.requires_api_key()
    assert provider._limiter.calls_per_minute == 7

    monkeypatch.delenv("EODHD_API_KEY")
    assert not EodhdProvider(config=ProviderConfig()).is_available()


def test_empty_api_key_env_reports_disabled_key(monkeypatch):
    monkeypatch.setenv("EODHD_API_KEY", "eodhd_should_be_ignored_1")
    setup_logging("WARNING")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="WARNING")
    try:
        available = EodhdProvider(config=ProviderConfig(api_key_env="")).is_available()
    finally:
        logger.remove(sink_id)

    assert not available
    assert any("api_key_env is empty" in line for line in captured)
    assert not any("$ " in line for line in captured)
