"""Tests for FRED provider (keyed JSON and keyless CSV modes)."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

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
    RefreshMode,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.providers.fred import FRED_API_BASE, FRED_CSV_URL, FredProvider
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.logging import setup_logging


def _mock_response(status_code: int = 200, *, json_data=None, text: str = "", url: str = ""):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = url
    resp.text = text
    resp.headers = {}
    if json_data is not None:
        resp.json.return_value = json_data
    else:
        resp.json.side_effect = ValueError("not json")
    return resp


def test_provider_metadata(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    fred = FredProvider()
    assert fred.name == "fred"
    assert DataType.ECONOMIC in fred.supported_data_types
    assert not fred.supports(DataType.EOD_PRICES)
    assert fred.default_refresh_mode(DataType.ECONOMIC) == RefreshMode.FULL


def test_requires_api_key_is_false_and_always_available(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    keyless = FredProvider(config=ProviderConfig(api_key_env="FRED_API_KEY"))
    assert not keyless.requires_api_key()
    assert keyless.is_available()
    assert keyless.api_key is None
    assert keyless._limiter.calls_per_minute == 30

    monkeypatch.setenv("FRED_API_KEY", "fred_secret_key_123456")
    keyed = FredProvider(config=ProviderConfig(api_key_env="FRED_API_KEY"))
    assert not keyed.requires_api_key()
    assert keyed.is_available()
    assert keyed.api_key == "fred_secret_key_123456"
    assert keyed._limiter.calls_per_minute == 120


def test_download_keyed_json_drops_dot_missing_values(monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "fred_keyed_secret_9876")
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(
        200,
        json_data={
            "observations": [
                {"date": "2024-01-01", "value": "3.7"},
                {"date": "2024-02-01", "value": "."},
                {"date": "2024-03-01", "value": "3.8"},
            ]
        },
        url=f"{FRED_API_BASE}/series/observations",
    )

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["UNRATE"],
        start_date=date(2024, 1, 1),
        end_date=date(2024, 3, 31),
    )
    df = fred.download(job)

    assert list(df.columns) == ["value"]
    assert df.index.name == "date"
    assert list(df.index.date) == [date(2024, 1, 1), date(2024, 3, 1)]
    assert list(df["value"]) == [3.7, 3.8]

    call_url = fred._session.get.call_args.args[0]
    call_params = fred._session.get.call_args.kwargs["params"]
    assert call_url == f"{FRED_API_BASE}/series/observations"
    assert call_params["series_id"] == "UNRATE"
    assert call_params["api_key"] == "fred_keyed_secret_9876"
    assert call_params["file_type"] == "json"
    assert call_params["observation_start"] == "2024-01-01"
    assert call_params["observation_end"] == "2024-03-31"


def test_download_keyed_empty(monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "fred_keyed_secret_9876")
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(200, json_data={"observations": []})

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["GDP"],
    )
    assert fred.download(job).empty


def test_download_keyed_400_unknown_series_is_symbol_unknown(monkeypatch):
    monkeypatch.setenv("FRED_API_KEY", "fred_keyed_secret_9876")
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(
        400,
        text='{"error_code": 400, "error_message": "Bad Request.  The series does not exist."}',
        url=f"{FRED_API_BASE}/series/observations?api_key=fred_keyed_secret_9876",
    )

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["NO_SUCH_SERIES"],
    )
    with pytest.raises(ProviderError) as exc_info:
        fred.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
    assert exc_info.value.retryable is False
    assert fred._session.get.call_count == 1
    assert "fred_keyed_secret_9876" not in str(exc_info.value)


@pytest.mark.parametrize(
    "csv_body",
    [
        "observation_date,PAYEMS\n2024-01-01,157500\n2024-02-01,.\n2024-03-01,158100\n",
        "DATE,PAYEMS\n2024-01-01,157500\n2024-02-01,.\n2024-03-01,158100\n",
    ],
)
def test_download_keyless_csv_both_headers_and_dot_dropped(monkeypatch, csv_body):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(200, text=csv_body, url=FRED_CSV_URL)

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["PAYEMS"],
        start_date=date(2024, 1, 1),
        end_date=date(2024, 3, 31),
    )
    df = fred.download(job)

    assert list(df.columns) == ["value"]
    assert df.index.name == "date"
    assert list(df.index.date) == [date(2024, 1, 1), date(2024, 3, 1)]
    assert list(df["value"]) == [157500.0, 158100.0]

    assert fred._session.get.call_args.args[0] == FRED_CSV_URL
    assert fred._session.get.call_args.kwargs["params"] == {
        "id": "PAYEMS",
        "cosd": "2024-01-01",
        "coed": "2024-03-31",
    }


def test_download_keyless_404_is_symbol_unknown(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(404, url=f"{FRED_CSV_URL}?id=BAD")

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["BAD"],
    )
    with pytest.raises(ProviderError) as exc_info:
        fred.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
    assert fred._session.get.call_count == 1


def test_download_keyless_missing_header_is_parse_error(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    fred = FredProvider()
    fred._session = MagicMock(spec=requests.Session)
    fred._session.get.return_value = _mock_response(200, text="foo,bar\n1,2\n")

    job = DownloadJob(
        name="test",
        provider="fred",
        data_type=DataType.ECONOMIC,
        symbols=["GDP"],
    )
    with pytest.raises(ProviderError) as exc_info:
        fred.download(job)

    assert exc_info.value.code == ErrorCode.PARSE_ERROR


def test_fred_logs_mode_once(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")
    try:
        fred = FredProvider()
        fred._limiter.acquire = lambda: None  # type: ignore[method-assign]
        fred._session = MagicMock(spec=requests.Session)
        fred._session.get.return_value = _mock_response(
            200, text="observation_date,GDP\n2024-01-01,28.0\n"
        )
        job = DownloadJob(
            name="test", provider="fred", data_type=DataType.ECONOMIC, symbols=["GDP"]
        )
        fred.download(job)
        fred.download(job)
    finally:
        logger.remove(sink_id)

    mode_logs = [m for m in captured if "FRED provider using" in m]
    assert len(mode_logs) == 1
    assert "keyless" in mode_logs[0]


def test_get_last_available_date_keyed_and_keyless(monkeypatch):
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    keyless = FredProvider()
    keyless._session = MagicMock(spec=requests.Session)
    assert keyless.get_last_available_date("GDP", DataType.ECONOMIC) is None
    keyless._session.get.assert_not_called()

    monkeypatch.setenv("FRED_API_KEY", "fred_secret_last_date_99")
    keyed = FredProvider()
    keyed._session = MagicMock(spec=requests.Session)
    keyed._session.get.return_value = _mock_response(
        200, json_data={"seriess": [{"id": "GDP", "observation_end": "2024-12-31"}]}
    )
    assert keyed.get_last_available_date("GDP", DataType.ECONOMIC) == date(2024, 12, 31)
    assert keyed._session.get.call_args.args[0] == f"{FRED_API_BASE}/series"


def test_fred_keyed_failure_redacts_api_key_in_result_and_logs(monkeypatch, tmp_path):
    secret = "FRED_SUPER_SECRET_KEY_4242"
    monkeypatch.setenv("FRED_API_KEY", secret)
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")

    reg = ProviderRegistry()
    reg.register(FredProvider)
    provider = reg.get_provider("fred", ProviderConfig(api_key_env="FRED_API_KEY"))
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_response(
        401,
        url=f"{FRED_API_BASE}/series/observations?series_id=GDP&api_key={secret}",
    )

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"fred": ProviderConfig(api_key_env="FRED_API_KEY")},
        jobs=[
            DownloadJob(
                name="fred_job",
                provider="fred",
                data_type=DataType.ECONOMIC,
                symbols=["GDP"],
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
    assert secret not in (res.error or "")
    assert all(secret not in line for line in captured)


def test_config_without_api_key_env_still_uses_fred_api_key(monkeypatch):
    """A `"fred": {}` config entry must not silently drop to keyless mode."""
    monkeypatch.setenv("FRED_API_KEY", "fred_default_env_key_77")
    fred = FredProvider(config=ProviderConfig())
    assert fred.api_key == "fred_default_env_key_77"
    assert fred._limiter.calls_per_minute == 120


def test_explicit_empty_api_key_env_forces_keyless_with_clean_log(monkeypatch):
    """Setting api_key_env='' disables keyed mode and logs cleanly without '$ not set'."""
    monkeypatch.setenv("FRED_API_KEY", "fred_ignored_key_123456")
    setup_logging("INFO")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="INFO")
    try:
        fred = FredProvider(config=ProviderConfig(api_key_env=""))
        assert fred.api_key is None
        fred._session = MagicMock(spec=requests.Session)
        fred._session.get.return_value = _mock_response(
            200, text="observation_date,GDP\n2024-01-01,28.0\n"
        )
        job = DownloadJob(
            name="test", provider="fred", data_type=DataType.ECONOMIC, symbols=["GDP"]
        )
        fred.download(job)
    finally:
        logger.remove(sink_id)

    mode_logs = [m for m in captured if "FRED provider using" in m]
    assert len(mode_logs) == 1
    assert "($ not set)" not in mode_logs[0]
    assert "API key disabled" in mode_logs[0]
