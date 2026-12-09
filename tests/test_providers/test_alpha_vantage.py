"""Tests for Alpha Vantage provider."""

from __future__ import annotations

from datetime import date, timedelta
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
from finance_downloader.providers.alpha_vantage import BASE_URL, AlphaVantageProvider
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.logging import setup_logging


@pytest.fixture
def alpha_vantage():
    return AlphaVantageProvider(config=ProviderConfig(api_key_env="ALPHAVANTAGE_API_KEY"))


def test_provider_metadata(alpha_vantage):
    assert alpha_vantage.name == "alpha_vantage"
    assert DataType.EOD_PRICES in alpha_vantage.supported_data_types
    assert DataType.ECONOMIC in alpha_vantage.supported_data_types
    assert not alpha_vantage.supports(DataType.INTRADAY)


def test_requires_api_key(alpha_vantage):
    assert alpha_vantage.requires_api_key()


@patch.object(AlphaVantageProvider, "_get")
def test_download_eod(mock_get, alpha_vantage):
    """Test EOD download with mocked API response."""
    mock_get.return_value = {
        "Time Series (Daily)": {
            "2024-01-02": {
                "1. open": "150.0",
                "2. high": "155.0",
                "3. low": "149.0",
                "4. close": "154.0",
                "5. adjusted close": "153.5",
                "6. volume": "1000000",
            },
            "2024-01-03": {
                "1. open": "154.0",
                "2. high": "158.0",
                "3. low": "153.0",
                "4. close": "157.0",
                "5. adjusted close": "156.5",
                "6. volume": "1100000",
            },
        }
    }

    job = DownloadJob(
        name="test",
        provider="alpha_vantage",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        start_date=date(2024, 1, 1),
    )

    df = alpha_vantage.download(job)
    assert not df.empty
    assert "open" in df.columns
    assert "close" in df.columns
    assert "adjusted_close" in df.columns
    assert "adj_close" not in df.columns
    assert list(df["adjusted_close"]) == [153.5, 156.5]
    assert df.index.name == "date"


@patch.object(AlphaVantageProvider, "_get")
def test_download_eod_empty(mock_get, alpha_vantage):
    """Test download when API returns no data."""
    mock_get.return_value = {"Time Series (Daily)": {}}

    job = DownloadJob(
        name="test",
        provider="alpha_vantage",
        data_type=DataType.EOD_PRICES,
        symbols=["INVALID"],
    )

    df = alpha_vantage.download(job)
    assert df.empty


@patch.object(AlphaVantageProvider, "_get")
def test_download_economic(mock_get, alpha_vantage):
    """Test economic indicator download."""
    mock_get.return_value = {
        "name": "Real Gross Domestic Product",
        "data": [
            {"date": "2024-01-01", "value": "22.5"},
            {"date": "2024-04-01", "value": "23.0"},
        ],
    }

    job = DownloadJob(
        name="test",
        provider="alpha_vantage",
        data_type=DataType.ECONOMIC,
        symbols=["GDP"],
        start_date=date(2024, 1, 1),
    )

    df = alpha_vantage.download(job)
    assert not df.empty
    assert "value" in df.columns


def test_get_last_available_date_returns_none(alpha_vantage):
    """Alpha Vantage returns None (relies on metadata sidecar)."""
    assert alpha_vantage.get_last_available_date("AAPL", DataType.EOD_PRICES) is None


@pytest.mark.parametrize(
    ("days_back", "expected"),
    [(None, "full"), (800, "full"), (101, "full"), (100, "compact"), (14, "compact")],
)
@patch.object(AlphaVantageProvider, "_get")
def test_eod_outputsize_follows_start_distance(mock_get, alpha_vantage, days_back, expected):
    """compact (last ~100 bars) is used only when the requested start is recent."""
    mock_get.return_value = {"Time Series (Daily)": {}}
    job = DownloadJob(
        name="test",
        provider="alpha_vantage",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
    )
    start = None if days_back is None else date.today() - timedelta(days=days_back)
    alpha_vantage.download(job, start_override=start)
    assert mock_get.call_args.args[0]["outputsize"] == expected


@pytest.mark.parametrize(
    "payload",
    [
        {
            "Note": (
                "Thank you for using Alpha Vantage! Our standard API call frequency is "
                "5 calls per minute and 500 calls per day. Please visit "
                "https://www.alphavantage.co/premium/."
            )
        },
        {
            "Information": (
                "Thank you for using Alpha Vantage! Our standard API rate limit is 25 "
                "requests per day. Please subscribe to any of the premium plans at "
                "https://www.alphavantage.co/premium/ to instantly remove all daily rate limits."
            )
        },
    ],
)
def test_alpha_vantage_quota_note_or_information_is_rate_limited(monkeypatch, payload):
    monkeypatch.setenv("ALPHAVANTAGE_API_KEY", "av_secret_quota_999")
    provider = AlphaVantageProvider()
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 200
    resp.url = f"{BASE_URL}?apikey=av_secret_quota_999"
    resp.headers = {}
    resp.json.return_value = payload
    provider._session.get.return_value = resp
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._get.retry.sleep = lambda _: None  # type: ignore[attr-defined]

    job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.EOD_PRICES, symbols=["AAPL"]
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.RATE_LIMITED
    assert exc_info.value.retryable is True
    assert provider._session.get.call_count == 3


def test_alpha_vantage_failure_redacts_apikey_in_result_and_logs(monkeypatch, tmp_path):
    secret = "AV_SECRET_TOKEN_777666"
    monkeypatch.setenv("ALPHAVANTAGE_API_KEY", secret)
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")

    reg = ProviderRegistry()
    reg.register(AlphaVantageProvider)
    provider = reg.get_provider(
        "alpha_vantage", ProviderConfig(api_key_env="ALPHAVANTAGE_API_KEY")
    )
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 403
    resp.url = f"{BASE_URL}?function=TIME_SERIES_DAILY_ADJUSTED&apikey={secret}"
    resp.headers = {}
    provider._session.get.return_value = resp

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"alpha_vantage": ProviderConfig(api_key_env="ALPHAVANTAGE_API_KEY")},
        jobs=[
            DownloadJob(
                name="av_job",
                provider="alpha_vantage",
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
    assert res.error_code == ErrorCode.PROVIDER_AUTH
    assert provider._session.get.call_count == 1
    assert secret not in (res.error or "")
    assert all(secret not in line for line in captured)


def _av_provider_with_body(monkeypatch, payload):
    monkeypatch.setenv("ALPHAVANTAGE_API_KEY", "av_secret_class_4242")
    provider = AlphaVantageProvider()
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 200
    resp.url = f"{BASE_URL}?apikey=av_secret_class_4242"
    resp.headers = {}
    resp.json.return_value = payload
    provider._session.get.return_value = resp
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._get.retry.sleep = lambda _: None  # type: ignore[attr-defined]
    return provider


def test_alpha_vantage_premium_information_is_auth_and_not_retried(monkeypatch):
    """A premium-endpoint refusal cannot be fixed by waiting, so it is not RATE_LIMITED."""
    provider = _av_provider_with_body(
        monkeypatch,
        {"Information": "Thank you for using Alpha Vantage! This is a premium endpoint."},
    )
    job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.EOD_PRICES, symbols=["AAPL"]
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.PROVIDER_AUTH
    assert exc_info.value.retryable is False
    assert provider._session.get.call_count == 1


def test_alpha_vantage_invalid_apikey_error_message_is_auth(monkeypatch):
    provider = _av_provider_with_body(
        monkeypatch,
        {"Error Message": "the parameter apikey is invalid or missing. Please claim your key."},
    )
    job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.EOD_PRICES, symbols=["AAPL"]
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.PROVIDER_AUTH
    assert provider._session.get.call_count == 1


@patch.object(AlphaVantageProvider, "_get")
def test_download_economic_missing_value_column_is_parse_error(mock_get, alpha_vantage):
    mock_get.return_value = {"name": "Real GDP", "data": [{"date": "2024-01-01"}]}
    job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.ECONOMIC, symbols=["GDP"]
    )
    with pytest.raises(ProviderError) as exc_info:
        alpha_vantage.download(job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR


@patch.object(AlphaVantageProvider, "_get")
def test_download_invalid_dates_are_parse_error(mock_get, alpha_vantage):
    mock_get.return_value = {"name": "Real GDP", "data": [{"date": "not-a-date", "value": "1.0"}]}
    econ_job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.ECONOMIC, symbols=["GDP"]
    )
    with pytest.raises(ProviderError) as exc_info:
        alpha_vantage.download(econ_job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR

    mock_get.return_value = {
        "Time Series (Daily)": {"not-a-date": {"4. close": "150.0"}}
    }
    eod_job = DownloadJob(
        name="test", provider="alpha_vantage", data_type=DataType.EOD_PRICES, symbols=["AAPL"]
    )
    with pytest.raises(ProviderError) as exc_info2:
        alpha_vantage.download(eod_job)
    assert exc_info2.value.code == ErrorCode.PARSE_ERROR
