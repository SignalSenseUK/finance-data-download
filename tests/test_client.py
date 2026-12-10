"""Acceptance tests for DataClient, SeriesFrame, snapshots, and QuoteFrame."""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

import finance_downloader
from finance_downloader import (
    DataClient,
    DataType,
    ErrorCode,
    QuoteFrame,
    RefreshMode,
    SeriesFrame,
)
from finance_downloader.core.base_provider import QUOTE_COLUMNS, BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    AppConfig,
    DownloadJob,
    ProviderConfig,
    StorageFormat,
)
from finance_downloader.core.storage import DataStorage
from finance_downloader.providers.eodhd import BASE_URL as EODHD_BASE_URL


def _fixed_clock(year: int, month: int, day: int, hour: int = 23):
    dt = datetime(year, month, day, hour, 0, tzinfo=timezone.utc)
    return lambda: dt


def _eod_df(dates: list[str], closes: list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {"close": closes, "adjusted_close": closes},
        index=pd.DatetimeIndex(dates, name="date"),
    )


def _make_client_with_provider(
    tmp_path,
    provider_cls: type[BaseProvider],
    *,
    jobs: list[DownloadJob] | None = None,
    providers_cfg: dict[str, ProviderConfig] | None = None,
    storage_format: StorageFormat = StorageFormat.PARQUET,
    clock=None,
) -> DataClient:
    providers = (
        providers_cfg if providers_cfg is not None else {provider_cls.name: ProviderConfig()}
    )
    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        storage_format=storage_format,
        providers=providers,
        jobs=jobs or [],
    )
    client = DataClient(cfg, clock=clock)
    client._registry.register(provider_cls)
    return client


def test_top_level_exports():
    assert finance_downloader.DataClient is DataClient
    assert finance_downloader.SeriesFrame is SeriesFrame
    assert finance_downloader.QuoteFrame is QuoteFrame
    assert finance_downloader.DataType is DataType
    assert finance_downloader.RefreshMode is RefreshMode
    assert finance_downloader.ErrorCode is ErrorCode


def test_construction_is_lazy_and_from_config_loads_env(tmp_path, monkeypatch):
    monkeypatch.delenv("TEST_CLIENT_ENV_KEY", raising=False)
    (tmp_path / ".env").write_text(
        "TEST_CLIENT_ENV_KEY=loaded_from_dotenv_1234\n", encoding="utf-8"
    )
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "output_dir": str(tmp_path / "data"),
                "providers": {"eodhd": {"api_key_env": "TEST_CLIENT_ENV_KEY"}},
                "jobs": [],
            }
        ),
        encoding="utf-8",
    )

    client = DataClient.from_config(cfg_path)
    # Construction must not instantiate any providers
    assert client._registry._instances == {}
    # And .env from config directory was loaded
    assert client._get_or_create_provider("eodhd").api_key == "loaded_from_dotenv_1234"


class TestDatasetResolutionAndValidation:
    def test_unknown_provider_and_unsupported_type_raise_value_error(self, tmp_path):
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        with pytest.raises(ValueError, match="Unknown provider"):
            client.get_series("no_such_provider", "AAPL", DataType.EOD_PRICES)
        with pytest.raises(ValueError, match="does not support"):
            client.get_series("fred", "AAPL", DataType.EOD_PRICES)
        with pytest.raises(ValueError, match="REALTIME_QUOTE"):
            client.get_series("eodhd", "AAPL", DataType.REALTIME_QUOTE)

    def test_match_no_match_ambiguous_and_explicit_subdir(self, tmp_path):
        calls: list[DownloadJob] = []

        class SpyProvider(BaseProvider):
            name = "spy_res"
            supported_data_types = [DataType.EOD_PRICES]

            def requires_api_key(self) -> bool:
                return False

            def download(self, job, start_override=None):
                calls.append(job)
                return _eod_df(["2024-01-02", "2024-01-03"], [10.0, 11.0])

            def get_last_available_date(self, symbol, data_type):
                return None

        fixed = _fixed_clock(2024, 1, 10, 23)
        jobs = [
            DownloadJob(
                name="job_etfs",
                provider="spy_res",
                data_type=DataType.EOD_PRICES,
                symbols=["SPY"],
                output_subdir="equities/etfs",
                refresh_mode=RefreshMode.ROLLING_OVERLAP,
                overlap_days=21,
            ),
            DownloadJob(
                name="dup_a",
                provider="spy_res",
                data_type=DataType.EOD_PRICES,
                symbols=["DUP"],
                output_subdir="sub_a",
            ),
            DownloadJob(
                name="dup_b",
                provider="spy_res",
                data_type=DataType.EOD_PRICES,
                symbols=["DUP"],
                output_subdir="sub_b",
            ),
        ]
        client = _make_client_with_provider(tmp_path, SpyProvider, jobs=jobs, clock=fixed)

        # Single match: resolves subdir and job refresh settings
        f_match = client.get_series("spy_res", "SPY", DataType.EOD_PRICES)
        assert not f_match.from_cache
        assert calls[-1].output_subdir == "equities/etfs"
        assert calls[-1].refresh_mode == RefreshMode.ROLLING_OVERLAP
        assert calls[-1].overlap_days == 21
        assert client._storage.exists("SPY", "eod_prices", subdir="equities/etfs")

        # No match: defaults to subdir="" and DownloadJob defaults
        f_nomatch = client.get_series("spy_res", "UNLISTED", DataType.EOD_PRICES)
        assert not f_nomatch.from_cache
        assert calls[-1].output_subdir == ""
        assert calls[-1].overlap_days == 14
        assert client._storage.exists("UNLISTED", "eod_prices", subdir="")

        # Ambiguous match: raises ValueError
        with pytest.raises(ValueError, match="Ambiguous"):
            client.get_series("spy_res", "DUP", DataType.EOD_PRICES)

        # Explicit subdir overrides resolution and disambiguates
        f_sub = client.get_series("spy_res", "DUP", DataType.EOD_PRICES, subdir="sub_b")
        assert not f_sub.from_cache
        assert calls[-1].output_subdir == "sub_b"
        assert client._storage.exists("DUP", "eod_prices", subdir="sub_b")

        # Explicit subdir overrides even a unique match; the job writing elsewhere
        # does not lend its settings
        f_override = client.get_series("spy_res", "SPY", DataType.EOD_PRICES, subdir="custom_dir")
        assert not f_override.from_cache
        assert calls[-1].output_subdir == "custom_dir"
        assert calls[-1].refresh_mode is None
        assert calls[-1].overlap_days == 14
        assert client._storage.exists("SPY", "eod_prices", subdir="custom_dir")


class TestStalenessAndOutcomes:
    def test_warm_cache_and_all_staleness_rules_including_holiday_recheck(self, tmp_path):
        responses: list[pd.DataFrame | Exception] = []
        download_count = 0

        class ScriptedProvider(BaseProvider):
            name = "scripted_stale"
            supported_data_types = [DataType.EOD_PRICES]

            def requires_api_key(self) -> bool:
                return False

            def download(self, job, start_override=None):
                nonlocal download_count
                download_count += 1
                item = responses.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item

            def get_last_available_date(self, symbol, data_type):
                return None

        # Start on Friday 2025-07-03 23:00 UTC (before July 4 holiday)
        t0 = datetime(2025, 7, 3, 23, 0, tzinfo=timezone.utc)
        now = [t0]
        client = _make_client_with_provider(tmp_path, ScriptedProvider, clock=lambda: now[0])

        # Rule 1: no local data -> stale -> syncs
        responses.append(_eod_df(["2025-07-01", "2025-07-02", "2025-07-03"], [100.0, 101.0, 102.0]))
        f1 = client.get_series("scripted_stale", "SPY", DataType.EOD_PRICES)
        assert f1.from_cache is False
        assert f1.error_code is None
        assert download_count == 1

        # Warm cache within max_age (2h later) -> zero HTTP calls
        now[0] = t0 + timedelta(hours=2)
        f2 = client.get_series("scripted_stale", "SPY", DataType.EOD_PRICES)
        assert f2.from_cache is True
        assert download_count == 1

        # Rule 4: past max_age (30h later) -> stale -> syncs
        now[0] = t0 + timedelta(hours=30)
        responses.append(pd.DataFrame())  # holiday: no new rows
        f3 = client.get_series("scripted_stale", "SPY", DataType.EOD_PRICES)
        assert f3.from_cache is False  # rows_downloaded=0 is still a successful sync
        assert f3.error_code is None
        assert download_count == 2
        assert f3.checked_at == now[0]

        # Rule 2: historical slice with end <= last_data_date -> fresh even far in the future
        now[0] = t0 + timedelta(days=30)
        f_hist = client.get_series(
            "scripted_stale",
            "SPY",
            DataType.EOD_PRICES,
            start=date(2025, 7, 1),
            end=date(2025, 7, 2),
        )
        assert f_hist.from_cache is True
        assert list(f_hist.df.index.date) == [date(2025, 7, 1), date(2025, 7, 2)]
        assert download_count == 2

        # Rule 3 (holiday case): stale_before=2025-07-04, last_data_date=2025-07-03,
        # last_checked (2025-07-05 05:00) is > recheck_interval (6h) old -> syncs
        holiday_t1 = datetime(2025, 7, 5, 12, 0, tzinfo=timezone.utc)
        now[0] = holiday_t1
        responses.append(pd.DataFrame())
        f_hol1 = client.get_series(
            "scripted_stale",
            "SPY",
            DataType.EOD_PRICES,
            stale_before=date(2025, 7, 4),
            recheck_interval=timedelta(hours=6),
        )
        assert f_hol1.from_cache is False
        assert download_count == 3

        # Next call 2 hours later (within recheck_interval) -> uses cache, zero calls!
        now[0] = holiday_t1 + timedelta(hours=2)
        f_hol2 = client.get_series(
            "scripted_stale",
            "SPY",
            DataType.EOD_PRICES,
            stale_before=date(2025, 7, 4),
            recheck_interval=timedelta(hours=6),
        )
        assert f_hol2.from_cache is True
        assert download_count == 3

        # After recheck_interval (Monday after close) -> syncs again and gets new bar
        now[0] = datetime(2025, 7, 7, 23, 0, tzinfo=timezone.utc)
        responses.append(_eod_df(["2025-07-07"], [103.0]))
        f_hol3 = client.get_series(
            "scripted_stale",
            "SPY",
            DataType.EOD_PRICES,
            stale_before=date(2025, 7, 4),
            recheck_interval=timedelta(hours=6),
        )
        assert f_hol3.from_cache is False
        assert download_count == 4
        assert f_hol3.last_data_date == date(2025, 7, 7)

    def test_every_outcomes_table_row_and_offline_never(self, tmp_path):
        init_calls = 0
        next_response: list[pd.DataFrame | Exception] = []

        class OutcomeProvider(BaseProvider):
            name = "outcome_p"
            supported_data_types = [DataType.EOD_PRICES]

            def __init__(self, config=None):
                nonlocal init_calls
                init_calls += 1
                super().__init__(config)

            def requires_api_key(self) -> bool:
                return False

            def download(self, job, start_override=None):
                item = next_response.pop(0)
                if isinstance(item, Exception):
                    raise item
                return item

            def get_last_available_date(self, symbol, data_type):
                return None

        fixed = _fixed_clock(2024, 1, 10, 23)
        client = _make_client_with_provider(tmp_path, OutcomeProvider, clock=fixed)

        # Row 6: refresh="never", no local data -> empty, NOT_CACHED, 0 provider inits
        f_miss = client.get_series("outcome_p", "AAPL", DataType.EOD_PRICES, refresh="never")
        assert f_miss.df.empty
        assert f_miss.from_cache is True
        assert f_miss.error_code == ErrorCode.NOT_CACHED
        assert f_miss.fetched_at is None
        assert init_calls == 0

        # Row 4: sync failed, no local data -> empty, from_cache=True, error_code from failure
        next_response.append(ProviderError(ErrorCode.SYMBOL_UNKNOWN, "HTTP 404", status=404))
        f_fail_empty = client.get_series("outcome_p", "BAD", DataType.EOD_PRICES)
        assert f_fail_empty.df.empty
        assert f_fail_empty.from_cache is True
        assert f_fail_empty.error_code == ErrorCode.SYMBOL_UNKNOWN
        assert init_calls == 1

        # Row 2: sync succeeded -> new slice, from_cache=False, error_code=None
        next_response.append(_eod_df(["2024-01-02", "2024-01-03"], [100.0, 101.0]))
        f_ok = client.get_series("outcome_p", "AAPL", DataType.EOD_PRICES)
        assert len(f_ok.df) == 2
        assert f_ok.from_cache is False
        assert f_ok.error_code is None

        # Row 1: fresh cache -> cached slice, from_cache=True, error_code=None
        f_fresh = client.get_series("outcome_p", "AAPL", DataType.EOD_PRICES)
        assert len(f_fresh.df) == 2
        assert f_fresh.from_cache is True
        assert f_fresh.error_code is None

        # Row 5: refresh="never", local data exists -> cached slice, from_cache=True, no error
        # Use a brand-new client to prove zero provider instantiations on offline hit
        offline_client = _make_client_with_provider(tmp_path, OutcomeProvider, clock=fixed)
        before_inits = init_calls
        f_never_hit = offline_client.get_series(
            "outcome_p", "AAPL", DataType.EOD_PRICES, refresh="never"
        )
        assert len(f_never_hit.df) == 2
        assert f_never_hit.from_cache is True
        assert f_never_hit.error_code is None
        assert init_calls == before_inits

        # Row 3: refresh="always" sync failed, local data exists -> cached slice + error_code
        next_response.append(ProviderError(ErrorCode.PROVIDER_TIMEOUT, "timed out", retryable=True))
        f_fail_cached = client.get_series(
            "outcome_p", "AAPL", DataType.EOD_PRICES, refresh="always"
        )
        assert len(f_fail_cached.df) == 2
        assert f_fail_cached.from_cache is True
        assert f_fail_cached.error_code == ErrorCode.PROVIDER_TIMEOUT
        assert "timed out" in (f_fail_cached.error or "")

    def test_v1_metadata_uses_last_downloaded_for_max_age(self, tmp_path):
        t_write = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", clock=lambda: t_write)
        storage.write(_eod_df(["2024-01-09"], [100.0]), "AAPL", "eod_prices", "yahoo")
        # Strip last_checked and schema_version to simulate a v1 sidecar
        meta_path = storage.get_meta_path("AAPL", "eod_prices")
        raw_meta = json.loads(meta_path.read_text(encoding="utf-8"))
        raw_meta.pop("last_checked", None)
        raw_meta.pop("schema_version", None)
        meta_path.write_text(json.dumps(raw_meta), encoding="utf-8")

        # 2 hours after write -> fresh via last_downloaded fallback (zero network calls)
        client = DataClient(
            AppConfig(output_dir=str(tmp_path / "data")),
            clock=lambda: t_write + timedelta(hours=2),
        )
        frame = client.get_series("yahoo", "AAPL", DataType.EOD_PRICES)
        assert frame.from_cache is True
        assert frame.checked_at is None
        assert client._registry._instances == {}

    def test_unavailable_provider_returns_provider_auth(self, tmp_path, monkeypatch):
        monkeypatch.delenv("EODHD_API_KEY", raising=False)
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        frame = client.get_series("eodhd", "AAPL", DataType.EOD_PRICES)
        assert frame.df.empty
        assert frame.from_cache is True
        assert frame.error_code == ErrorCode.PROVIDER_AUTH


class TestIndexCopyAndConcurrency:
    def test_returned_df_is_copy_and_tz_aware_daily_index_becomes_naive_local_date(self, tmp_path):
        # Simulate Yahoo positive-UTC Europe/London tz-aware stored daily data across DST
        tz_idx = (
            pd.DatetimeIndex(["2024-03-28 00:00", "2024-04-02 00:00"])
            .tz_localize("Europe/London")
            .rename("date")
        )
        storage = DataStorage(
            tmp_path / "data",
            clock=lambda: datetime(2024, 4, 3, 12, 0, tzinfo=timezone.utc),
        )
        storage.write(
            pd.DataFrame({"close": [70.0, 72.0]}, index=tz_idx), "VOD.L", "eod_prices", "yahoo"
        )

        client = DataClient(
            AppConfig(output_dir=str(tmp_path / "data")),
            clock=lambda: datetime(2024, 4, 3, 13, 0, tzinfo=timezone.utc),
        )
        f1 = client.get_series("yahoo", "VOD.L", DataType.EOD_PRICES)
        assert isinstance(f1.df.index, pd.DatetimeIndex)
        assert f1.df.index.tz is None
        assert f1.df.index.name == "date"
        assert list(f1.df.index.date) == [date(2024, 3, 28), date(2024, 4, 2)]

        # Mutate returned frame and verify cache/subsequent reads are unaffected
        f1.df.iloc[0, 0] = -999.0
        f2 = client.get_series("yahoo", "VOD.L", DataType.EOD_PRICES)
        assert f2.df.iloc[0, 0] == 70.0

    def test_non_datetime_index_not_sliced_by_start_end(self, tmp_path):
        storage = DataStorage(
            tmp_path / "data",
            clock=lambda: datetime(2024, 4, 3, 12, 0, tzinfo=timezone.utc),
        )
        fund_df = pd.DataFrame(
            {"rev": [10.0, 20.0]}, index=pd.Index(["2023-Q4", "2024-Q1"], name="period")
        )
        storage.write(fund_df, "AAPL", "fundamentals", "eodhd")

        client = DataClient(
            AppConfig(output_dir=str(tmp_path / "data")),
            clock=lambda: datetime(2024, 4, 3, 13, 0, tzinfo=timezone.utc),
        )
        frame = client.get_series(
            "eodhd",
            "AAPL",
            DataType.FUNDAMENTALS,
            start=date(2024, 1, 1),
            end=date(2024, 1, 2),
            refresh="never",
        )
        assert list(frame.df.index) == ["2023-Q4", "2024-Q1"]

    @pytest.mark.parametrize("distinct_symbols", [False, True])
    def test_concurrent_first_calls_create_one_provider(self, tmp_path, distinct_symbols):
        init_count = 0
        download_count = 0
        count_lock = threading.Lock()
        start_barrier = threading.Barrier(4, timeout=5)
        class ConcurrentProvider(BaseProvider):
            name = "conc_p"
            supported_data_types = [DataType.EOD_PRICES]

            def __init__(self, config=None):
                nonlocal init_count
                time.sleep(0.03)
                with count_lock:
                    init_count += 1
                super().__init__(config)

            def requires_api_key(self) -> bool:
                return False

            def download(self, job, start_override=None):
                nonlocal download_count
                time.sleep(0.03)
                with count_lock:
                    download_count += 1
                return _eod_df(["2024-01-02", "2024-01-03"], [10.0, 11.0])

            def get_last_available_date(self, symbol, data_type):
                return None

        fixed = _fixed_clock(2024, 1, 10, 23)
        client = _make_client_with_provider(tmp_path, ConcurrentProvider, clock=fixed)
        frames: list[SeriesFrame] = []
        errors: list[Exception] = []

        def worker(symbol):
            try:
                start_barrier.wait()
                f = client.get_series("conc_p", symbol, DataType.EOD_PRICES)
                with count_lock:
                    frames.append(f)
            except Exception as exc:
                with count_lock:
                    errors.append(exc)

        # Distinct symbols use distinct dataset locks, so only the provider lock
        # keeps the four threads from each creating a provider instance.
        symbols = ["AAPL", "MSFT", "GOOG", "AMZN"] if distinct_symbols else ["AAPL"] * 4
        threads = [threading.Thread(target=worker, args=(sym,)) for sym in symbols]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        assert not errors
        assert len(frames) == 4
        assert init_count == 1
        if distinct_symbols:
            assert download_count == 4
            assert all(not f.from_cache for f in frames)
        else:
            assert download_count == 1
            assert sum(1 for f in frames if not f.from_cache) == 1
            assert sum(1 for f in frames if f.from_cache) == 3

class TestSnapshots:
    def test_snapshot_roundtrip_immutability_isolation_and_tamper_detection(self, tmp_path):
        t0 = datetime(2024, 1, 10, 23, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", StorageFormat.CSV, clock=lambda: t0)
        storage.write(
            _eod_df(["2024-01-02", "2024-01-03", "2024-01-04"], [10.0, 11.0, 12.0]),
            "AAPL",
            "eod_prices",
            "yahoo",
        )

        client = DataClient(
            AppConfig(output_dir=str(tmp_path / "data"), storage_format=StorageFormat.CSV),
            clock=lambda: t0 + timedelta(hours=1),
        )
        frame = client.get_series(
            "yahoo",
            "AAPL",
            DataType.EOD_PRICES,
            start=date(2024, 1, 2),
            end=date(2024, 1, 3),
            refresh="never",
        )

        snap_dir = tmp_path / "snapshots"
        pq_path, meta_path = client.snapshot_to(frame, snap_dir, "aapl_slice-1.0")
        assert pq_path.suffix == ".parquet"
        assert pq_path.exists()
        assert meta_path.exists()
        assert list(snap_dir.glob("*.tmp")) == []

        meta_json = json.loads(meta_path.read_text(encoding="utf-8"))
        assert meta_json["schema_version"] == 1
        assert meta_json["key"] == "aapl_slice-1.0"
        assert meta_json["row_count"] == 2
        assert meta_json["slice_start"] == "2024-01-02"
        assert meta_json["slice_end"] == "2024-01-03"
        assert meta_json["snapshot_file_hash"].startswith("sha256:")
        assert meta_json["source_file_hash"] == frame.source_file_hash
        assert meta_json["package_version"] == finance_downloader.__version__

        # Refuses to overwrite an existing snapshot
        with pytest.raises(FileExistsError):
            client.snapshot_to(frame, snap_dir, "aapl_slice-1.0")

        # Overwrite the source dataset in storage; snapshot survives unchanged
        storage.write(_eod_df(["2024-01-02"], [999.0]), "AAPL", "eod_prices", "yahoo")
        restored = client.load_snapshot(snap_dir, "aapl_slice-1.0")
        assert restored.from_cache is True
        assert restored.provider == "yahoo"
        assert restored.symbol == "AAPL"
        assert restored.data_type == DataType.EOD_PRICES
        assert restored.source_file_hash == frame.source_file_hash
        assert list(restored.df["close"]) == [10.0, 11.0]

        # Tampering with snapshot Parquet is detected via snapshot_file_hash
        pq_path.write_bytes(pq_path.read_bytes() + b"corrupt")
        with pytest.raises(ValueError, match="hash mismatch"):
            client.load_snapshot(snap_dir, "aapl_slice-1.0")

    @pytest.mark.parametrize(
        "bad_key", ["", ".", "..", "../escape", "sub/key", "a b", "bad:key", "trailing\n"]
    )
    def test_snapshot_rejects_invalid_keys(self, tmp_path, bad_key):
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        dummy = SeriesFrame(
            provider="yahoo",
            symbol="AAPL",
            data_type=DataType.EOD_PRICES,
            df=pd.DataFrame(),
            fetched_at=None,
            checked_at=None,
            last_data_date=None,
            source_file_hash=None,
            from_cache=True,
        )
        with pytest.raises(ValueError, match="Invalid snapshot key"):
            client.snapshot_to(dummy, tmp_path / "snaps", bad_key)
        with pytest.raises(ValueError, match="Invalid snapshot key"):
            client.load_snapshot(tmp_path / "snaps", bad_key)

    def test_snapshot_cleans_up_parquet_if_meta_link_fails(self, tmp_path):
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        frame = SeriesFrame(
            provider="yahoo",
            symbol="AAPL",
            data_type=DataType.EOD_PRICES,
            df=_eod_df(["2024-01-02"], [10.0]),
            fetched_at=None,
            checked_at=None,
            last_data_date=date(2024, 1, 2),
            source_file_hash=None,
            from_cache=True,
        )
        snap_dir = tmp_path / "snaps"
        real_link = os.link
        calls = 0

        def flaky_link(src, dst):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise FileExistsError("simulated race on meta link")
            return real_link(src, dst)

        with patch("finance_downloader.client.os.link", side_effect=flaky_link):
            with pytest.raises(FileExistsError):
                client.snapshot_to(frame, snap_dir, "race_key")

        assert not (snap_dir / "race_key.parquet").exists()
        assert not (snap_dir / "race_key.meta.json").exists()
        assert list(snap_dir.glob("*.tmp")) == []


class TestGetQuotes:
    def test_get_quotes_unsupported_provider_raises_value_error(self, tmp_path):
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        with pytest.raises(ValueError, match="does not support"):
            client.get_quotes("yahoo", ["AAPL"])

    def test_get_quotes_missing_key_returns_provider_auth_without_network(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.delenv("EODHD_API_KEY", raising=False)
        fixed_dt = datetime(2026, 12, 10, 15, 0, tzinfo=timezone.utc)
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: fixed_dt)
        qf = client.get_quotes("eodhd", ["SPY", "TLT"])
        assert qf.provider == "eodhd"
        assert qf.df.empty
        assert qf.requested_at == fixed_dt
        assert qf.errors == {"SPY": ErrorCode.PROVIDER_AUTH, "TLT": ErrorCode.PROVIDER_AUTH}

    def test_get_quotes_batching_38_symbols_into_3_calls_and_batch_isolation(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("EODHD_API_KEY", "eodhd_quotes_secret_123")
        fixed_dt = datetime(2026, 12, 10, 15, 0, tzinfo=timezone.utc)
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: fixed_dt)
        prov = client._get_or_create_provider("eodhd")
        prov._limiter.acquire = lambda: None  # type: ignore[method-assign]
        prov._get.retry.sleep = lambda _: None  # type: ignore[attr-defined]
        prov._session = MagicMock(spec=requests.Session)

        symbols = [f"SYM{i}" for i in range(38)]
        call_urls: list[str] = []

        def fake_get(url, params=None, **kwargs):
            call_urls.append(url)
            batch_first = url.rsplit("/", 1)[-1]
            rest = params.get("s", "").split(",") if params and params.get("s") else []
            codes = [batch_first] + rest
            # Make batch 2 (symbols 15..29) fail with 403 -> isolated to batch 2 only
            if batch_first == "SYM15.US":
                resp = MagicMock(spec=requests.Response)
                resp.status_code = 403
                resp.url = url
                resp.headers = {}
                resp.text = "Forbidden"
                return resp

            payload = []
            for idx, code in enumerate(codes):
                # Omit SYM0 to test missing symbol -> SYMBOL_UNKNOWN
                if code == "SYM0.US":
                    continue
                # Return all-NA with no timestamp for SYM1 -> SYMBOL_UNKNOWN
                if code == "SYM1.US":
                    payload.append(
                        {
                            "code": code,
                            "timestamp": "NA",
                            "open": "NA",
                            "high": "NA",
                            "low": "NA",
                            "close": "NA",
                            "volume": "NA",
                            "previousClose": "NA",
                            "change": "NA",
                            "change_p": "NA",
                        }
                    )
                    continue
                payload.append(
                    {
                        "code": code,
                        "timestamp": 1733840400,
                        "open": 100.0 + idx,
                        "high": 102.0 + idx,
                        "low": 99.0 + idx,
                        "close": 101.0 + idx,
                        "volume": 500000,
                        "previousClose": 100.0 + idx,
                        "change": 1.0,
                        "change_p": 1.0,
                    }
                )
            resp = MagicMock(spec=requests.Response)
            resp.status_code = 200
            resp.url = url
            resp.headers = {}
            resp.json.return_value = payload
            return resp

        prov._session.get.side_effect = fake_get

        qf = client.get_quotes("eodhd", symbols)
        assert len(call_urls) == 3
        assert qf.requested_at == fixed_dt
        assert qf.errors["SYM0"] == ErrorCode.SYMBOL_UNKNOWN
        assert qf.errors["SYM1"] == ErrorCode.SYMBOL_UNKNOWN
        for i in range(15, 30):
            assert qf.errors[f"SYM{i}"] == ErrorCode.PROVIDER_AUTH
        # Batches 1 (minus SYM0, SYM1 = 13) and 3 (8) succeeded = 21 rows
        assert len(qf.df) == 21
        assert qf.df.index.name == "symbol"
        assert "SYM2" in qf.df.index
        assert "SYM37" in qf.df.index
        assert qf.df.loc["SYM2", "previous_close"] == 102.0
        assert qf.df.loc["SYM2", "change_pct"] == 1.0
        assert qf.df.loc["SYM2", "timestamp_utc"] == pd.Timestamp(1733840400, unit="s", tz="UTC")

    def test_get_quotes_single_object_response_and_na_fields(self, tmp_path, monkeypatch):
        monkeypatch.setenv("EODHD_API_KEY", "eodhd_single_quote_key")
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        prov = client._get_or_create_provider("eodhd")
        prov._session = MagicMock(spec=requests.Session)
        resp = MagicMock(spec=requests.Response)
        resp.status_code = 200
        resp.url = f"{EODHD_BASE_URL}/real-time/AAPL.US"
        resp.headers = {}
        # Single-symbol response is a JSON object, not a list
        resp.json.return_value = {
            "code": "AAPL.US",
            "timestamp": 1733840400,
            "open": 225.0,
            "high": 227.5,
            "low": 224.0,
            "close": 226.5,
            "volume": "NA",
            "previousClose": 224.5,
            "change": 2.0,
            "change_p": 0.89,
        }
        prov._session.get.return_value = resp

        qf = client.get_quotes("eodhd", ["AAPL"])
        assert qf.errors == {}
        assert list(qf.df.index) == ["AAPL"]
        assert qf.df.loc["AAPL", "close"] == 226.5
        assert pd.isna(qf.df.loc["AAPL", "volume"])
        assert qf.df.loc["AAPL", "previous_close"] == 224.5
        assert qf.df.loc["AAPL", "change_pct"] == 0.89


def _simple_provider(name: str, downloads: list, *, types=None, init_error=None):
    class _P(BaseProvider):
        supported_data_types = types or [DataType.EOD_PRICES]

        def __init__(self, config=None):
            if init_error is not None:
                raise init_error
            super().__init__(config)

        def requires_api_key(self) -> bool:
            return False

        def download(self, job, start_override=None):
            downloads.append(job)
            return _eod_df(["2024-01-02", "2024-01-03"], [10.0, 11.0])

        def get_last_available_date(self, symbol, data_type):
            return None

        def get_quotes(self, symbols):
            raise AssertionError("not reached")

    _P.name = name
    return _P


class TestEdgeCases:
    def test_dataset_written_by_another_provider_is_never_returned_or_overwritten(
        self, tmp_path
    ):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", clock=lambda: t0)
        storage.write(_eod_df(["2024-01-09"], [500.0]), "AAPL", "eod_prices", "yahoo")
        downloads: list = []
        client = _make_client_with_provider(
            tmp_path, _simple_provider("other_p", downloads), clock=lambda: t0
        )

        offline = client.get_series("other_p", "AAPL", DataType.EOD_PRICES, refresh="never")
        assert offline.df.empty
        assert offline.error_code == ErrorCode.NOT_CACHED
        assert "yahoo" in (offline.error or "")

        for refresh in ("if_stale", "always"):
            frame = client.get_series("other_p", "AAPL", DataType.EOD_PRICES, refresh=refresh)
            assert frame.df.empty
            assert frame.from_cache is True
            assert frame.error_code == ErrorCode.INTERNAL_ERROR
            assert "belongs to provider 'yahoo'" in (frame.error or "")
        assert downloads == []
        stored, meta = storage.read_consistent("AAPL", "eod_prices")
        assert meta is not None and meta.provider == "yahoo"
        assert list(stored["close"]) == [500.0]

    def test_dataset_stored_for_a_colliding_symbol_is_never_returned_or_overwritten(
        self, tmp_path
    ):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        downloads: list = []
        client = _make_client_with_provider(
            tmp_path, _simple_provider("sym_p", downloads), clock=lambda: t0
        )
        storage = DataStorage(tmp_path / "data", clock=lambda: t0)
        # "AAPL.US" and "AAPL_US" sanitize to the same AAPL_US_eod_prices file.
        storage.write(_eod_df(["2024-01-09"], [500.0]), "AAPL.US", "eod_prices", "sym_p")

        owner = client.get_series("sym_p", "AAPL.US", DataType.EOD_PRICES, refresh="never")
        assert owner.error_code is None
        assert list(owner.df["close"]) == [500.0]

        offline = client.get_series("sym_p", "AAPL_US", DataType.EOD_PRICES, refresh="never")
        assert offline.df.empty
        assert offline.error_code == ErrorCode.NOT_CACHED
        assert "symbol 'AAPL.US'" in (offline.error or "")

        for refresh in ("if_stale", "always"):
            frame = client.get_series("sym_p", "AAPL_US", DataType.EOD_PRICES, refresh=refresh)
            assert frame.df.empty
            assert frame.error_code == ErrorCode.INTERNAL_ERROR
            assert "symbol 'AAPL.US'" in (frame.error or "")
        assert downloads == []
        stored, meta = storage.read_consistent("AAPL.US", "eod_prices")
        assert meta is not None and meta.symbol == "AAPL.US"
        assert list(stored["close"]) == [500.0]

    def test_symbol_ownership_check_ignores_case(self, tmp_path):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", clock=lambda: t0)
        storage.write(_eod_df(["2024-01-09"], [500.0]), "aapl", "eod_prices", "yahoo")
        # Simulate a case-insensitive filesystem where "aapl" resolves to the file
        # whose metadata was written for "AAPL".
        meta_path = storage.get_meta_path("aapl", "eod_prices")
        raw_meta = json.loads(meta_path.read_text(encoding="utf-8"))
        raw_meta["symbol"] = "AAPL"
        meta_path.write_text(json.dumps(raw_meta), encoding="utf-8")

        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: t0)
        frame = client.get_series("yahoo", "aapl", DataType.EOD_PRICES, refresh="never")
        assert frame.error_code is None
        assert list(frame.df["close"]) == [500.0]
        assert client._get_dataset_lock("etfs", "aapl", DataType.EOD_PRICES) is (
            client._get_dataset_lock("etfs", "AAPL", DataType.EOD_PRICES)
        )

    def test_datetime_and_timestamp_arguments_are_coerced_to_dates(self, tmp_path):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", clock=lambda: t0)
        storage.write(
            _eod_df(["2024-01-02", "2024-01-03", "2024-01-04"], [1.0, 2.0, 3.0]),
            "AAPL",
            "eod_prices",
            "yahoo",
        )
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: t0)
        frame = client.get_series(
            "yahoo",
            "AAPL",
            DataType.EOD_PRICES,
            start=pd.Timestamp("2024-01-03 15:30"),
            end=datetime(2024, 1, 3, 23, 59),
            stale_before=datetime(2024, 1, 3, 0, 0),
        )
        assert frame.error_code is None
        assert frame.from_cache is True
        assert list(frame.df.index.date) == [date(2024, 1, 3)]
        with pytest.raises(TypeError, match="start"):
            client.get_series("yahoo", "AAPL", DataType.EOD_PRICES, start="2024-01-03")
        for kwarg in ("start", "end", "stale_before", "exclude_date"):
            with pytest.raises(ValueError, match=f"{kwarg}.*NaT"):
                client.get_series("yahoo", "AAPL", DataType.EOD_PRICES, **{kwarg: pd.NaT})

    def test_dataset_lock_normalizes_equivalent_paths(self, tmp_path):
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")))
        lock_a = client._get_dataset_lock("etfs", "AAPL.US", DataType.EOD_PRICES)
        lock_b = client._get_dataset_lock("./etfs/", "AAPL.US", DataType.EOD_PRICES)
        lock_c = client._get_dataset_lock("etfs", "AAPL_US", DataType.EOD_PRICES)
        assert lock_a is lock_b
        assert lock_a is lock_c

    def test_refresh_never_with_metadata_but_missing_data_is_not_cached(self, tmp_path):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        storage = DataStorage(tmp_path / "data", clock=lambda: t0)
        storage.write(_eod_df(["2024-01-09"], [1.0]), "AAPL", "eod_prices", "yahoo")
        storage.get_data_path("AAPL", "eod_prices").unlink()
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: t0)
        frame = client.get_series("yahoo", "AAPL", DataType.EOD_PRICES, refresh="never")
        assert frame.df.empty
        assert frame.error_code == ErrorCode.NOT_CACHED

    def test_explicit_subdir_uses_only_jobs_writing_to_that_subdir(self, tmp_path):
        downloads: list = []
        provider_cls = _simple_provider("subdir_p", downloads)
        base = {"provider": "subdir_p", "data_type": DataType.EOD_PRICES, "symbols": ["SPY"]}
        jobs = [
            DownloadJob(name="etf", output_subdir="etfs", overlap_days=30, **base),
            DownloadJob(name="dup1", output_subdir="shared", **base),
            DownloadJob(name="dup2", output_subdir="shared", **base),
        ]
        client = _make_client_with_provider(
            tmp_path, provider_cls, jobs=jobs, clock=_fixed_clock(2024, 1, 10)
        )
        client.get_series("subdir_p", "SPY", DataType.EOD_PRICES, subdir="etfs")
        assert downloads[-1].output_subdir == "etfs"
        assert downloads[-1].overlap_days == 30
        with pytest.raises(ValueError, match="Ambiguous.*dup1, dup2"):
            client.get_series("subdir_p", "SPY", DataType.EOD_PRICES, subdir="shared")

    def test_overlap_days_override_is_validated(self, tmp_path):
        downloads: list = []
        jobs = [
            DownloadJob(
                name="j",
                provider="ov_p",
                data_type=DataType.EOD_PRICES,
                symbols=["SPY"],
            )
        ]
        client = _make_client_with_provider(
            tmp_path, _simple_provider("ov_p", downloads), jobs=jobs
        )
        for symbol in ("SPY", "UNLISTED"):
            with pytest.raises(ValueError, match="overlap_days"):
                client.get_series("ov_p", symbol, DataType.EOD_PRICES, overlap_days=-1)
        assert downloads == []

    def test_provider_construction_failure_returns_error_instead_of_raising(self, tmp_path):
        t0 = datetime(2024, 1, 10, 12, 0, tzinfo=timezone.utc)
        boom = RuntimeError("bad provider config")
        provider_cls = _simple_provider(
            "broken_p",
            [],
            types=[DataType.EOD_PRICES, DataType.REALTIME_QUOTE],
            init_error=boom,
        )
        storage = DataStorage(tmp_path / "data", clock=lambda: t0 - timedelta(days=3))
        storage.write(_eod_df(["2024-01-05"], [7.0]), "AAPL", "eod_prices", "broken_p")
        client = _make_client_with_provider(tmp_path, provider_cls, clock=lambda: t0)

        cached = client.get_series("broken_p", "AAPL", DataType.EOD_PRICES)
        assert list(cached.df["close"]) == [7.0]
        assert cached.from_cache is True
        assert cached.error_code == ErrorCode.INTERNAL_ERROR
        assert "bad provider config" in (cached.error or "")

        missing = client.get_series("broken_p", "MSFT", DataType.EOD_PRICES)
        assert missing.df.empty
        assert missing.error_code == ErrorCode.INTERNAL_ERROR

        qf = client.get_quotes("broken_p", ["AAPL", "MSFT"])
        assert qf.df.empty
        assert list(qf.df.columns) == QUOTE_COLUMNS
        assert qf.errors == {"AAPL": ErrorCode.INTERNAL_ERROR, "MSFT": ErrorCode.INTERNAL_ERROR}


def _eodhd_quote_client(tmp_path, monkeypatch, extra=None):
    monkeypatch.setenv("EODHD_API_KEY", "eodhd_quotes_secret_456")
    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        providers={"eodhd": ProviderConfig(extra=extra or {})},
    )
    return DataClient(cfg)


def _json_response(url, payload):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = 200
    resp.url = url
    resp.headers = {}
    resp.json.return_value = payload
    return resp


def _quote_item(code, timestamp=1733840400, close=101.0):
    return {
        "code": code,
        "timestamp": timestamp,
        "open": 100.0,
        "high": 102.0,
        "low": 99.0,
        "close": close,
        "volume": 1000,
        "previousClose": 100.0,
        "change": 1.0,
        "change_p": 1.0,
    }


class TestEodhdQuoteEdgeCases:
    def test_symbols_sharing_an_eodhd_code_are_requested_once_with_one_row_each(
        self, tmp_path, monkeypatch
    ):
        client = _eodhd_quote_client(tmp_path, monkeypatch)
        prov = client._get_or_create_provider("eodhd")
        prov._session = MagicMock(spec=requests.Session)
        seen: list[tuple[str, dict]] = []

        def fake_get(url, params=None, **kwargs):
            seen.append((url, dict(params or {})))
            # A repeated item for the same code must not add extra rows
            return _json_response(
                url, [_quote_item("SPY.US"), _quote_item("SPY.US", close=999.0)]
            )

        prov._session.get.side_effect = fake_get
        qf = client.get_quotes("eodhd", ["SPY", "SPY.US", "spy", "SPY"])
        assert len(seen) == 1
        assert seen[0][0].endswith("/real-time/SPY.US")
        assert "s" not in seen[0][1]
        assert qf.errors == {}
        assert list(qf.df.index) == ["SPY", "SPY.US", "spy"]
        assert list(qf.df["close"]) == [101.0, 101.0, 101.0]

    @pytest.mark.parametrize(
        "timestamp", [1733840400000, "1e20", "inf", float("inf"), -5, True]
    )
    def test_out_of_range_or_non_second_timestamps_become_nat(
        self, tmp_path, monkeypatch, timestamp
    ):
        client = _eodhd_quote_client(tmp_path, monkeypatch)
        prov = client._get_or_create_provider("eodhd")
        prov._session = MagicMock(spec=requests.Session)
        prov._session.get.return_value = _json_response(
            "u", _quote_item("AAPL.US", timestamp=timestamp)
        )
        qf = client.get_quotes("eodhd", ["AAPL"])
        assert qf.errors == {}
        assert pd.isna(qf.df.loc["AAPL", "timestamp_utc"])
        assert qf.df.loc["AAPL", "close"] == 101.0

    @pytest.mark.parametrize(
        "bad_num",
        [
            True,
            False,
            "inf",
            "-inf",
            float("inf"),
            float("-inf"),
            pytest.param(10**400, id="huge_int"),
        ],
    )
    def test_bool_and_non_finite_quote_floats_become_nan(self, tmp_path, monkeypatch, bad_num):
        client = _eodhd_quote_client(tmp_path, monkeypatch)
        prov = client._get_or_create_provider("eodhd")
        prov._session = MagicMock(spec=requests.Session)
        prov._session.get.return_value = _json_response(
            "u", _quote_item("AAPL.US", close=bad_num)
        )
        qf = client.get_quotes("eodhd", ["AAPL"])
        assert qf.errors == {}
        assert pd.isna(qf.df.loc["AAPL", "close"])

    @pytest.mark.parametrize("bad", [0, -1, True, "15", 2.5, None])
    def test_invalid_realtime_batch_size_fails_at_provider_init(
        self, tmp_path, monkeypatch, bad
    ):
        from finance_downloader.providers.eodhd import EodhdProvider

        with pytest.raises(ValueError, match="realtime_batch_size"):
            EodhdProvider(ProviderConfig(extra={"realtime_batch_size": bad}))
        client = _eodhd_quote_client(tmp_path, monkeypatch, extra={"realtime_batch_size": bad})
        qf = client.get_quotes("eodhd", ["AAPL"])
        assert qf.errors == {"AAPL": ErrorCode.INTERNAL_ERROR}

    def test_unexpected_batch_exception_is_logged_redacted(self, tmp_path, monkeypatch):
        from loguru import logger

        client = _eodhd_quote_client(tmp_path, monkeypatch)
        prov = client._get_or_create_provider("eodhd")
        prov._session = MagicMock(spec=requests.Session)
        prov._session.get.side_effect = RuntimeError(
            "socket blew up for api_token=eodhd_quotes_secret_456"
        )
        messages: list[str] = []
        sink_id = logger.add(lambda m: messages.append(str(m)), level="WARNING")
        try:
            qf = client.get_quotes("eodhd", ["AAPL", "MSFT"])
        finally:
            logger.remove(sink_id)
        assert qf.errors == {"AAPL": ErrorCode.INTERNAL_ERROR, "MSFT": ErrorCode.INTERNAL_ERROR}
        joined = "\n".join(messages)
        assert "socket blew up" in joined
        assert "eodhd_quotes_secret_456" not in joined
