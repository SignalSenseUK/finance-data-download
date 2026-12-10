"""Tests for US Treasury daily par yield curve provider."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests
from loguru import logger

from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    DataType,
    DownloadJob,
    ErrorCode,
    RefreshMode,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.providers import us_treasury
from finance_downloader.providers.us_treasury import (
    TREASURY_CSV_BASE,
    UsTreasuryProvider,
)
from finance_downloader.utils.logging import setup_logging

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


def _freeze_today(monkeypatch, year: int, month: int, day: int) -> None:
    monkeypatch.setattr(
        UsTreasuryProvider, "_today", staticmethod(lambda tz_name: date(year, month, day))
    )


def _mock_csv_response(text: str, status_code: int = 200, url: str = ""):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.text = text
    resp.url = url
    resp.headers = {}
    return resp


def test_provider_metadata_and_discovery():
    provider = UsTreasuryProvider()
    assert provider.name == "treasury"
    assert provider.supported_data_types == [DataType.YIELD_CURVE]
    assert not provider.requires_api_key()
    assert provider.is_available()
    assert provider.default_refresh_mode(DataType.YIELD_CURVE) == RefreshMode.ROLLING_OVERLAP

    reg = ProviderRegistry()
    reg.discover_providers()
    assert "treasury" in {p["name"] for p in reg.list_providers()}


def test_2019_and_2026_recorded_fixtures_concatenate_with_aligned_columns(monkeypatch):
    csv_2019 = (FIXTURES / "treasury_2019.csv").read_text(encoding="utf-8")
    csv_2026 = (FIXTURES / "treasury_2026.csv").read_text(encoding="utf-8")

    _freeze_today(monkeypatch, 2026, 12, 9)
    provider = UsTreasuryProvider()
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._session = MagicMock(spec=requests.Session)

    def _side_effect(url, **kwargs):
        if "/2019/all" in url:
            return _mock_csv_response(csv_2019, url=url)
        if "/2026/all" in url:
            return _mock_csv_response(csv_2026, url=url)
        return _mock_csv_response("", url=url)

    provider._session.get.side_effect = _side_effect

    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["yield_curve"],
        start_date=date(2019, 12, 1),
        end_date=date(2026, 12, 9),
    )
    df = provider.download(job)

    expected_cols = [
        "m1",
        "m1_5",
        "m2",
        "m3",
        "m4",
        "m6",
        "y1",
        "y2",
        "y3",
        "y5",
        "y7",
        "y10",
        "y20",
        "y30",
    ]
    assert list(df.columns) == expected_cols
    assert isinstance(df.index, pd.DatetimeIndex)
    assert df.index.name == "date"
    assert df.index.is_monotonic_increasing
    assert len(df) == 10  # 5 rows from 2019 + 5 rows from 2026

    # 2019 rows lack 1.5 Month and 4 Mo -> NaN
    row_2019 = df.loc[pd.Timestamp("2019-12-31")]
    assert pd.isna(row_2019["m1_5"])
    assert pd.isna(row_2019["m4"])
    assert row_2019["y10"] == pytest.approx(1.92)

    # 2026 rows have all 14 tenors including m1_5 and m4
    row_2026 = df.loc[pd.Timestamp("2026-12-08")]
    assert row_2026["m1_5"] == pytest.approx(4.32)
    assert row_2026["m4"] == pytest.approx(4.47)
    assert row_2026["y10"] == pytest.approx(5.01)


def test_unknown_header_dropped_with_warning(monkeypatch):
    csv_with_extra = (
        'Date,"1 Mo","Mystery Tenor","10 Yr"\n'
        "12/08/2026,4.29,9.99,5.01\n"
    )
    setup_logging("WARNING")
    captured: list[str] = []
    sink_id = logger.add(lambda msg: captured.append(str(msg)), level="WARNING")
    try:
        _freeze_today(monkeypatch, 2026, 12, 9)
        provider = UsTreasuryProvider()
        provider._session = MagicMock(spec=requests.Session)
        provider._session.get.return_value = _mock_csv_response(csv_with_extra)

        job = DownloadJob(
            name="yc",
            provider="treasury",
            data_type=DataType.YIELD_CURVE,
            symbols=["yield_curve"],
            start_date=date(2026, 12, 1),
        )
        df = provider.download(job)
    finally:
        logger.remove(sink_id)

    assert list(df.columns) == ["m1", "y10"]
    assert any("Mystery Tenor" in line for line in captured)


def test_404_not_retried_and_raises_provider_http(monkeypatch):
    _freeze_today(monkeypatch, 2026, 6, 15)
    provider = UsTreasuryProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_csv_response(
        "Not Found", status_code=404, url=f"{TREASURY_CSV_BASE}/2026/all"
    )

    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["yield_curve"],
        start_date=date(2026, 1, 1),
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.PROVIDER_HTTP
    assert exc_info.value.status == 404
    assert exc_info.value.retryable is False
    assert provider._session.get.call_count == 1


def test_early_january_404_for_current_year_returns_empty_and_after_jan_10_fails(monkeypatch):
    # On Jan 5: 404 for current year (2026) is treated as empty
    _freeze_today(monkeypatch, 2026, 1, 5)
    provider_jan5 = UsTreasuryProvider()
    provider_jan5._session = MagicMock(spec=requests.Session)
    provider_jan5._session.get.return_value = _mock_csv_response(
        "Not Found", status_code=404, url=f"{TREASURY_CSV_BASE}/2026/all"
    )
    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["yield_curve"],
        start_date=date(2026, 1, 1),
    )
    df = provider_jan5.download(job)
    assert df.empty
    assert provider_jan5._session.get.call_count == 1

    # On Jan 11: 404 for current year raises PROVIDER_HTTP immediately
    _freeze_today(monkeypatch, 2026, 1, 11)
    provider_jan11 = UsTreasuryProvider()
    provider_jan11._session = MagicMock(spec=requests.Session)
    provider_jan11._session.get.return_value = _mock_csv_response(
        "Not Found", status_code=404, url=f"{TREASURY_CSV_BASE}/2026/all"
    )
    with pytest.raises(ProviderError) as exc_info:
        provider_jan11.download(job)
    assert exc_info.value.code == ErrorCode.PROVIDER_HTTP
    assert exc_info.value.status == 404
    assert provider_jan11._session.get.call_count == 1


def test_default_start_two_years_back_and_future_end_capped_at_today(monkeypatch):
    _freeze_today(monkeypatch, 2026, 6, 15)
    provider = UsTreasuryProvider()
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_csv_response("")

    # No start_date and future end_date -> fetches 2024, 2025, 2026 (not 2027)
    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["yield_curve"],
        end_date=date(2027, 12, 31),
    )
    provider.download(job)

    requested_urls = [call.args[0] for call in provider._session.get.call_args_list]
    assert requested_urls == [
        f"{TREASURY_CSV_BASE}/2024/all",
        f"{TREASURY_CSV_BASE}/2025/all",
        f"{TREASURY_CSV_BASE}/2026/all",
    ]


def test_invalid_symbol_is_symbol_unknown():
    provider = UsTreasuryProvider()
    provider._session = MagicMock(spec=requests.Session)
    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["DGS10"],
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
    provider._session.get.assert_not_called()


def test_today_uses_settle_timezone(monkeypatch):
    # 03:00 UTC on Jan 1 is still Dec 31 in New York.
    monkeypatch.setattr(
        us_treasury, "system_clock", lambda: datetime(2027, 1, 1, 3, 0, tzinfo=timezone.utc)
    )
    assert UsTreasuryProvider._today("America/New_York") == date(2026, 12, 31)
    assert UsTreasuryProvider._today("UTC") == date(2027, 1, 1)


def test_blank_date_row_is_parse_error(monkeypatch):
    _freeze_today(monkeypatch, 2026, 12, 9)
    csv_text = 'Date,"1 Mo","10 Yr"\n12/08/2026,4.29,5.01\n,4.30,5.02\n'
    provider = UsTreasuryProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_csv_response(csv_text)

    job = DownloadJob(
        name="yc",
        provider="treasury",
        data_type=DataType.YIELD_CURVE,
        symbols=["yield_curve"],
        start_date=date(2026, 12, 1),
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)
    assert exc_info.value.code == ErrorCode.PARSE_ERROR
    assert "blank Date" in str(exc_info.value)


def test_last_available_date_falls_back_to_previous_year(monkeypatch):
    _freeze_today(monkeypatch, 2027, 1, 2)
    provider = UsTreasuryProvider()
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._session = MagicMock(spec=requests.Session)

    def _side_effect(url, **kwargs):
        if "/2027/all" in url:
            return _mock_csv_response("Not Found", status_code=404, url=url)
        return _mock_csv_response('Date,"10 Yr"\n12/31/2026,5.01\n12/30/2026,5.00\n', url=url)

    provider._session.get.side_effect = _side_effect

    assert provider.get_last_available_date("yield_curve", DataType.YIELD_CURVE) == date(
        2026, 12, 31
    )
    requested = [call.args[0] for call in provider._session.get.call_args_list]
    assert requested == [f"{TREASURY_CSV_BASE}/2027/all", f"{TREASURY_CSV_BASE}/2026/all"]
