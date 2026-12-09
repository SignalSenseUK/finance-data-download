"""Tests for Finnhub provider."""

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
from finance_downloader.providers.finnhub import BASE_URL, FinnhubProvider
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.logging import setup_logging


@pytest.fixture
def finnhub():
    return FinnhubProvider(config=ProviderConfig(api_key_env="FINNHUB_API_KEY"))


def test_provider_metadata(finnhub):
    assert finnhub.name == "finnhub"
    assert DataType.EOD_PRICES in finnhub.supported_data_types
    assert DataType.FUNDAMENTALS in finnhub.supported_data_types
    assert not finnhub.supports(DataType.ECONOMIC)


def test_requires_api_key(finnhub):
    assert finnhub.requires_api_key()


@patch.object(FinnhubProvider, "_get")
def test_download_candles(mock_get, finnhub):
    """Test EOD candle download with mocked Finnhub API."""
    mock_get.return_value = {
        "s": "ok",
        "t": [1704067200, 1704153600],  # 2024-01-01, 2024-01-02
        "o": [150.0, 151.0],
        "h": [155.0, 156.0],
        "l": [149.0, 150.0],
        "c": [154.0, 155.0],
        "v": [1000000, 1100000],
    }

    job = DownloadJob(
        name="test",
        provider="finnhub",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        start_date=date(2024, 1, 1),
    )

    df = finnhub.download(job)
    assert not df.empty
    assert "open" in df.columns
    assert "close" in df.columns
    assert df.index.name == "date"


@patch.object(FinnhubProvider, "_get")
def test_download_candles_no_data(mock_get, finnhub):
    """Test download when Finnhub returns no data."""
    mock_get.return_value = {"s": "no_data"}

    job = DownloadJob(
        name="test",
        provider="finnhub",
        data_type=DataType.EOD_PRICES,
        symbols=["INVALID_SYMBOL"],
    )

    df = finnhub.download(job)
    assert df.empty


@patch.object(FinnhubProvider, "_get")
def test_download_financials(mock_get, finnhub):
    """Test financials download with mocked Finnhub API."""
    mock_get.return_value = {
        "data": [
            {
                "filedDate": "2024-11-01",
                "period": "Q3",
                "year": 2024,
                "quarter": 3,
                "form": "10-Q",
                "report": {
                    "bs": [
                        {"concept": "Assets", "value": 350000000000},
                        {"concept": "Liabilities", "value": 200000000000},
                    ]
                },
            }
        ]
    }

    job = DownloadJob(
        name="test",
        provider="finnhub",
        data_type=DataType.FUNDAMENTALS,
        symbols=["AAPL"],
    )

    df = finnhub.download(job)
    assert not df.empty


def test_unsupported_data_type(finnhub):
    """Test that unsupported data type raises ValueError."""
    job = DownloadJob(
        name="test",
        provider="finnhub",
        data_type=DataType.ECONOMIC,
        symbols=["GDP"],
    )

    with pytest.raises(ValueError, match="Unsupported data type"):
        finnhub.download(job)


def test_finnhub_403_not_retried_and_token_redacted(monkeypatch, tmp_path):
    secret = "FINNHUB_SECRET_TOKEN_555444"
    monkeypatch.setenv("FINNHUB_API_KEY", secret)
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")

    reg = ProviderRegistry()
    reg.register(FinnhubProvider)
    provider = reg.get_provider("finnhub", ProviderConfig(api_key_env="FINNHUB_API_KEY"))
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 403
    resp.url = f"{BASE_URL}/stock/candle?symbol=AAPL&token={secret}"
    resp.headers = {}
    provider._session.get.return_value = resp

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"finnhub": ProviderConfig(api_key_env="FINNHUB_API_KEY")},
        jobs=[
            DownloadJob(
                name="fh_job",
                provider="finnhub",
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


def test_finnhub_503_retried_three_times(monkeypatch):
    monkeypatch.setenv("FINNHUB_API_KEY", "finnhub_retry_secret_123")
    provider = FinnhubProvider()
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 503
    resp.url = f"{BASE_URL}/stock/candle"
    resp.headers = {}
    provider._session.get.return_value = resp
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._get.retry.sleep = lambda _: None  # type: ignore[attr-defined]

    job = DownloadJob(
        name="test", provider="finnhub", data_type=DataType.EOD_PRICES, symbols=["AAPL"]
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.PROVIDER_HTTP
    assert exc_info.value.retryable is True
    assert provider._session.get.call_count == 3


@pytest.mark.parametrize(
    "body",
    [
        {"s": "ok", "t": [1704067200], "c": [154.0]},  # missing o/h/l/v
        {"s": "ok", "t": [1704067200, 1704153600], "o": [1.0], "h": [1.0], "l": [1.0],
         "c": [1.0], "v": [1]},  # ragged arrays
    ],
)
@patch.object(FinnhubProvider, "_get")
def test_malformed_candles_are_parse_error(mock_get, finnhub, body):
    mock_get.return_value = body
    job = DownloadJob(name="test", provider="finnhub", data_type=DataType.EOD_PRICES, symbols=["A"])
    with pytest.raises(ProviderError) as exc_info:
        finnhub.download(job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR


def test_non_object_json_body_is_parse_error(monkeypatch):
    monkeypatch.setenv("FINNHUB_API_KEY", "finnhub_list_body_key")
    provider = FinnhubProvider()
    provider._session = MagicMock(spec=requests.Session)
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 200
    resp.url = f"{BASE_URL}/stock/candle"
    resp.headers = {}
    resp.json.return_value = ["unexpected"]
    provider._session.get.return_value = resp
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]

    job = DownloadJob(name="test", provider="finnhub", data_type=DataType.EOD_PRICES, symbols=["A"])
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR
    assert provider._session.get.call_count == 1
