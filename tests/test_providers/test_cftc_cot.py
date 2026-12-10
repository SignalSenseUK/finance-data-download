"""Tests for CFTC Commitments of Traders (COT) provider."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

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
from finance_downloader.providers.cftc_cot import (
    CFTC_BASE_URL,
    DISAGG_DATASET_ID,
    PAGE_SIZE,
    TFF_DATASET_ID,
    CftcCotProvider,
)
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils import http

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


def _mock_json_response(data, status_code: int = 200, url: str = ""):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = url
    resp.headers = {}
    resp.json.return_value = data
    return resp


def _load_fixture(name: str) -> list[dict]:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def test_provider_metadata_and_discovery(monkeypatch):
    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    provider = CftcCotProvider()
    assert provider.name == "cftc"
    assert provider.supported_data_types == [DataType.POSITIONING]
    assert not provider.requires_api_key()
    assert provider.is_available()
    assert provider.default_refresh_mode(DataType.POSITIONING) == RefreshMode.FULL

    reg = ProviderRegistry()
    reg.discover_providers()
    assert "cftc" in {p["name"] for p in reg.list_providers()}


def test_tff_recorded_fixture_columns_and_arithmetic(monkeypatch):
    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    fixture = _load_fixture("cftc_tff_13874A.json")
    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response(fixture)

    job = DownloadJob(
        name="cot_tff",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:13874A"],
    )
    df = provider.download(job)

    expected_cols = [
        "open_interest",
        "lev_long",
        "lev_short",
        "lev_net",
        "am_long",
        "am_short",
        "am_net",
        "dealer_long",
        "dealer_short",
        "dealer_net",
        "net",
        "pct_oi",
        "release_date_est",
    ]
    assert list(df.columns) == expected_cols
    assert len(df) == len(fixture)
    assert isinstance(df.index, pd.DatetimeIndex)
    assert df.index.name == "date"
    assert df.index.is_monotonic_increasing

    # Verify net, pct_oi, and release_date_est arithmetic on first recorded row
    row0 = fixture[0]
    first = df.iloc[0]
    oi = float(row0["open_interest_all"])
    lev_net = float(row0["lev_money_positions_long"]) - float(row0["lev_money_positions_short"])
    am_net = float(row0["asset_mgr_positions_long"]) - float(row0["asset_mgr_positions_short"])
    dealer_net = float(row0["dealer_positions_long_all"]) - float(
        row0["dealer_positions_short_all"]
    )
    assert first["open_interest"] == oi
    assert first["lev_net"] == lev_net
    assert first["am_net"] == am_net
    assert first["dealer_net"] == dealer_net
    assert first["net"] == lev_net
    assert first["pct_oi"] == pytest.approx(100.0 * lev_net / oi)
    assert first["release_date_est"] == df.index[0] + pd.Timedelta(days=3)

    # Request check
    assert provider._session.get.call_args.args[0] == f"{CFTC_BASE_URL}/{TFF_DATASET_ID}.json"
    assert provider._session.get.call_args.kwargs["headers"] is None


def test_disaggregated_recorded_fixture_columns_and_arithmetic(monkeypatch):
    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    fixture = _load_fixture("cftc_disagg_088691.json")
    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response(fixture)

    job = DownloadJob(
        name="cot_disagg",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{DISAGG_DATASET_ID}:088691"],
    )
    df = provider.download(job)

    expected_cols = [
        "open_interest",
        "mm_long",
        "mm_short",
        "mm_net",
        "pm_long",
        "pm_short",
        "pm_net",
        "swap_long",
        "swap_short",
        "swap_net",
        "net",
        "pct_oi",
        "release_date_est",
    ]
    assert list(df.columns) == expected_cols
    assert len(df) == len(fixture)

    row0 = fixture[0]
    first = df.iloc[0]
    oi = float(row0["open_interest_all"])
    mm_net = float(row0["m_money_positions_long_all"]) - float(row0["m_money_positions_short_all"])
    pm_net = float(row0["prod_merc_positions_long"]) - float(row0["prod_merc_positions_short"])
    swap_net = float(row0["swap_positions_long_all"]) - float(row0["swap__positions_short_all"])
    assert first["mm_net"] == mm_net
    assert first["pm_net"] == pm_net
    assert first["swap_net"] == swap_net
    assert first["net"] == mm_net
    assert first["pct_oi"] == pytest.approx(100.0 * mm_net / oi)
    assert first["release_date_est"] == df.index[0] + pd.Timedelta(days=3)


def test_paging_across_1000_row_pages(monkeypatch):
    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    template = _load_fixture("cftc_tff_13874A.json")[0]

    def _make_rows(start_idx: int, count: int) -> list[dict]:
        base = date(2000, 1, 4)
        rows = []
        for i in range(start_idx, start_idx + count):
            r = dict(template)
            d = (base + timedelta(days=7 * i)).isoformat()
            r["report_date_as_yyyy_mm_dd"] = f"{d}T00:00:00.000"
            rows.append(r)
        return rows

    page1 = _make_rows(0, PAGE_SIZE)
    page2 = _make_rows(PAGE_SIZE, 250)

    provider = CftcCotProvider()
    provider._limiter.acquire = lambda: None  # type: ignore[method-assign]
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.side_effect = [
        _mock_json_response(page1),
        _mock_json_response(page2),
    ]

    job = DownloadJob(
        name="cot_paged",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:13874A"],
        start_date=date(2000, 1, 1),
    )
    df = provider.download(job)

    assert len(df) == PAGE_SIZE + 250
    assert provider._session.get.call_count == 2
    params0 = provider._session.get.call_args_list[0].kwargs["params"]
    params1 = provider._session.get.call_args_list[1].kwargs["params"]
    assert params0["$limit"] == str(PAGE_SIZE)
    assert params0["$offset"] == "0"
    assert "report_date_as_yyyy_mm_dd >= '2000-01-01T00:00:00'" in params0["$where"]
    assert params1["$offset"] == str(PAGE_SIZE)


@pytest.mark.parametrize(
    "bad_symbol",
    ["xxxx-9999:13874A", "13874A", ":13874A", f"{TFF_DATASET_ID}:", f"{TFF_DATASET_ID}:bad'quote"],
)
def test_unknown_dataset_or_malformed_symbol_is_symbol_unknown(bad_symbol):
    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    job = DownloadJob(
        name="bad",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[bad_symbol],
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN
    provider._session.get.assert_not_called()


def test_empty_result_for_well_formed_symbol_is_symbol_unknown():
    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response([])

    job = DownloadJob(
        name="empty",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:999999"],
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.SYMBOL_UNKNOWN


def test_contract_code_with_plus_is_accepted():
    fixture = _load_fixture("cftc_tff_13874A.json")
    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response(fixture)

    job = DownloadJob(
        name="plus",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:13874+"],
    )
    provider.download(job)

    params = provider._session.get.call_args_list[0].kwargs["params"]
    assert "cftc_contract_market_code='13874+'" in params["$where"]


def test_missing_required_source_field_is_parse_error():
    fixture = _load_fixture("cftc_tff_13874A.json")
    broken = dict(fixture[0])
    del broken["lev_money_positions_long"]

    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response([broken])

    job = DownloadJob(
        name="broken",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:13874A"],
    )
    with pytest.raises(ProviderError) as exc_info:
        provider.download(job)

    assert exc_info.value.code == ErrorCode.PARSE_ERROR


def test_app_token_sent_in_header_and_registered_as_secret(monkeypatch):
    token = "CFTC_SECRET_APP_TOKEN_888"
    monkeypatch.setenv("CFTC_APP_TOKEN", token)
    fixture = _load_fixture("cftc_tff_13874A.json")

    provider = CftcCotProvider()
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response(fixture)

    job = DownloadJob(
        name="tok",
        provider="cftc",
        data_type=DataType.POSITIONING,
        symbols=[f"{TFF_DATASET_ID}:13874A"],
    )
    provider.download(job)

    assert provider._session.get.call_args.kwargs["headers"] == {"X-App-Token": token}
    assert token not in http.redact(f"header X-App-Token: {token}")


def test_cftc_runner_storage_sanitizes_colon(monkeypatch, tmp_path):
    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    fixture = _load_fixture("cftc_tff_13874A.json")
    reg = ProviderRegistry()
    reg.register(CftcCotProvider)
    provider = reg.get_provider("cftc", ProviderConfig())
    provider._session = MagicMock(spec=requests.Session)
    provider._session.get.return_value = _mock_json_response(fixture)

    symbol = f"{TFF_DATASET_ID}:13874A"
    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"cftc": ProviderConfig()},
        jobs=[
            DownloadJob(
                name="cot",
                provider="cftc",
                data_type=DataType.POSITIONING,
                symbols=[symbol],
            )
        ],
    )
    runner = DownloadRunner(cfg, reg)
    results = runner.run_all_jobs()
    assert results[0].all_succeeded
    path = runner.storage.get_data_path(symbol, DataType.POSITIONING.value)
    assert path.name == f"{TFF_DATASET_ID}_13874A_positioning.parquet"
    assert path.exists()
