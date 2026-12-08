"""Tests for DownloadRunner."""

from __future__ import annotations

import threading
import time
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    AppConfig,
    DataType,
    DownloadJob,
    ErrorCode,
    ProviderConfig,
    RefreshMode,
    StorageFormat,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.http import register_secret


class MockProvider(BaseProvider):
    """Mock provider for testing."""

    name = "mock"
    supported_data_types = [DataType.EOD_PRICES]

    def __init__(self, config=None):
        super().__init__(config)
        self.download_calls = []

    def requires_api_key(self):
        return False

    def is_available(self):
        return True

    def download(self, job, start_override=None):
        self.download_calls.append((job, start_override))
        dates = pd.date_range("2024-01-02", periods=5, freq="B")
        return pd.DataFrame(
            {
                "open": [150.0] * 5,
                "high": [155.0] * 5,
                "low": [149.0] * 5,
                "close": [154.0] * 5,
                "volume": [1000000] * 5,
            },
            index=pd.DatetimeIndex(dates, name="date"),
        )

    def get_last_available_date(self, symbol, data_type):
        return None


@pytest.fixture
def mock_registry():
    reg = ProviderRegistry()
    reg.register(MockProvider)
    return reg


@pytest.fixture
def runner_config(tmp_path):
    return AppConfig(
        output_dir=str(tmp_path / "data"),
        storage_format=StorageFormat.PARQUET,
        providers={"mock": ProviderConfig()},
        jobs=[
            DownloadJob(
                name="test_job",
                provider="mock",
                data_type=DataType.EOD_PRICES,
                symbols=["AAPL", "MSFT"],
                start_date=date(2024, 1, 1),
                output_subdir="equities",
            )
        ],
    )


def test_run_all_jobs(runner_config, mock_registry):
    """Test running all jobs returns results."""
    runner = DownloadRunner(runner_config, mock_registry)
    results = runner.run_all_jobs()

    assert len(results) == 1
    result = results[0]
    assert result.job_name == "test_job"
    assert result.successful == 2
    assert result.failed == 0
    assert result.all_succeeded


def test_run_job_unknown_provider(runner_config, mock_registry):
    """Test that unknown provider name produces failures."""
    job = DownloadJob(
        name="bad_job",
        provider="nonexistent",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
    )
    runner = DownloadRunner(runner_config, mock_registry)
    result = runner.run_job(job)

    assert result.failed == 1
    assert not result.all_succeeded


def test_run_job_unsupported_data_type(runner_config, mock_registry):
    """Test that unsupported data type is caught."""
    job = DownloadJob(
        name="wrong_type",
        provider="mock",
        data_type=DataType.ECONOMIC,
        symbols=["GDP"],
    )
    runner = DownloadRunner(runner_config, mock_registry)
    result = runner.run_job(job)

    assert result.failed == 1


def test_incremental_update(runner_config, mock_registry):
    """Test that second run performs incremental update."""
    runner = DownloadRunner(runner_config, mock_registry)

    # First run
    results1 = runner.run_all_jobs()
    assert results1[0].successful == 2

    # Second run should detect existing data
    results2 = runner.run_all_jobs()
    assert results2[0].successful == 2


def test_adhoc_download(runner_config, mock_registry):
    """Test ad-hoc download."""
    runner = DownloadRunner(runner_config, mock_registry)
    result = runner.run_adhoc(
        provider_name="mock",
        data_type="eod_prices",
        symbols=["TSLA"],
        start_date=date(2024, 1, 1),
    )

    assert result.successful == 1
    assert result.job_name == "adhoc"


# ── v0.2.0 Acceptance Tests ────────────────────────────────────────────


class ScriptedProvider(BaseProvider):
    """Configurable test provider returning scripted frames per call."""

    name = "scripted"
    supported_data_types = [
        DataType.EOD_PRICES,
        DataType.ECONOMIC,
        DataType.FUNDAMENTALS,
        DataType.YIELD_CURVE,
    ]
    _default_mode = RefreshMode.INCREMENTAL

    def __init__(self, config=None):
        super().__init__(config)
        self.calls: list[tuple[DownloadJob, date | None]] = []
        self.responses: list[pd.DataFrame | Exception] = []

    def requires_api_key(self):
        return False

    def is_available(self):
        return True

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        return self._default_mode

    def download(self, job, start_override=None):
        self.calls.append((job, start_override))
        if not self.responses:
            return pd.DataFrame()
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def get_last_available_date(self, symbol, data_type):
        return None


def _fixed_clock(year: int, month: int, day: int, hour: int = 23, minute: int = 0):
    dt = datetime(year, month, day, hour, minute, tzinfo=timezone.utc)
    return lambda: dt


def _price_df(dates_list, close_vals, adj_vals=None):
    data = {"close": close_vals}
    if adj_vals is not None:
        data["adjusted_close"] = adj_vals
    return pd.DataFrame(data, index=pd.DatetimeIndex(dates_list, name="date"))


def _make_runner(tmp_path, provider_cls=ScriptedProvider, clock=None, max_workers=4, jobs=None):
    reg = ProviderRegistry()
    reg.register(provider_cls)
    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        storage_format=StorageFormat.PARQUET,
        max_workers=max_workers,
        providers={provider_cls.name: ProviderConfig()},
        jobs=jobs or [],
    )
    runner = DownloadRunner(cfg, reg, clock=clock)
    provider = reg.get_provider(provider_cls.name)
    return runner, provider


def test_incremental_fetch_windows_and_skip_cutoff(tmp_path):
    """INCREMENTAL fetches [S, E] initially, [L+1, E] next, and skips when L+1 >= cutoff."""
    # Fixed clock: Fri 2024-01-12 15:00 ET (20:00 UTC) -> cutoff = 2024-01-12
    clock_val = [datetime(2024, 1, 12, 20, 0, tzinfo=timezone.utc)]
    runner, prov = _make_runner(tmp_path, clock=lambda: clock_val[0])

    job = DownloadJob(
        name="inc",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        lookback_days=10,
        refresh_mode=RefreshMode.INCREMENTAL,
    )

    # First run: no local data -> start_override = today (2024-01-12) - 10d = 2024-01-02
    prov.responses = [_price_df(["2024-01-09", "2024-01-10"], [100.0, 101.0])]
    res1 = runner.run_job(job)
    assert res1.all_succeeded
    assert prov.calls[0][1] == date(2024, 1, 2)

    # Second run: L=2024-01-10 -> L+1 = 2024-01-11 < cutoff (2024-01-12) -> fetches from 2024-01-11
    prov.responses = [_price_df(["2024-01-11"], [102.0])]
    res2 = runner.run_job(job)
    assert res2.all_succeeded
    assert prov.calls[1][1] == date(2024, 1, 11)
    assert res2.results[0].rows_downloaded == 1
    assert res2.results[0].rows_total == 3

    # Third run at same 15:00 ET: L=2024-01-11 -> L+1 = 2024-01-12 >= cutoff (2024-01-12) -> skip!
    res3 = runner.run_job(job)
    assert res3.all_succeeded
    assert len(prov.calls) == 2  # skipped without calling provider
    assert res3.results[0].rows_downloaded == 0
    assert res3.results[0].rows_total == 3


def test_rolling_overlap_window_and_overwrites_revised_bar(tmp_path):
    """ROLLING_OVERLAP fetches [max(S, L-overlap_days), E] and overwrites revised bars."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 1, 20, 23, 0))

    job = DownloadJob(
        name="overlap",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["GOLD"],
        start_date=date(2024, 1, 5),
        refresh_mode=RefreshMode.ROLLING_OVERLAP,
        overlap_days=7,
    )

    # Initial load: 2024-01-05 .. 2024-01-10
    prov.responses = [
        _price_df(
            ["2024-01-05", "2024-01-08", "2024-01-09", "2024-01-10"],
            [10.0, 11.0, 12.0, 13.0],
        )
    ]
    runner.run_job(job)
    assert prov.calls[0][1] == date(2024, 1, 5)

    # Second load: L=2024-01-10, L-7=2024-01-03 < S(2024-01-05) -> max(S, L-7) = 2024-01-05
    # Revise 2024-01-10 close from 13.0 -> 13.5 and add 2024-01-11
    prov.responses = [_price_df(["2024-01-10", "2024-01-11"], [13.5, 14.0])]
    runner.run_job(job)
    assert prov.calls[1][1] == date(2024, 1, 5)

    stored = runner.storage.read("GOLD", "eod_prices")
    assert stored.loc["2024-01-10", "close"] == 13.5
    assert len(stored) == 5

    # Third load with no S: L=2024-01-11, L-3=2024-01-08
    job_no_s = job.model_copy(update={"start_date": None, "overlap_days": 3})
    prov.responses = [_price_df(["2024-01-11"], [13.75])]
    runner.run_job(job_no_s)
    assert prov.calls[2][1] == date(2024, 1, 8)
    assert runner.storage.read("GOLD", "eod_prices").loc["2024-01-11", "close"] == 13.75


def test_full_mode_restates_adjusted_close_and_keeps_rows_before_start(tmp_path):
    """FULL overwrites restated adjusted_close inside [S, E] and keeps older rows before S."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 1, 20, 23, 0))

    # Seed historical data from 2023-12-01 .. 2024-01-10
    initial_job = DownloadJob(
        name="seed",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["SPY"],
        start_date=date(2023, 12, 1),
        refresh_mode=RefreshMode.FULL,
    )
    prov.responses = [
        _price_df(
            ["2023-12-01", "2023-12-15", "2024-01-02", "2024-01-03", "2024-01-04"],
            [450.0, 460.0, 470.0, 471.0, 472.0],
            [445.0, 455.0, 470.0, 471.0, 472.0],
        )
    ]
    runner.run_job(initial_job)

    # Full refresh starting from 2024-01-01 with restated adjusted_close after dividend
    refresh_job = DownloadJob(
        name="full_window",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["SPY"],
        start_date=date(2024, 1, 1),
        refresh_mode=RefreshMode.FULL,
    )
    prov.responses = [
        _price_df(
            ["2024-01-02", "2024-01-03", "2024-01-04"],
            [470.0, 471.0, 472.0],
            [468.0, 469.0, 470.0],
        )
    ]
    res = runner.run_job(refresh_job)
    assert res.all_succeeded
    assert prov.calls[1][1] == date(2024, 1, 1)

    stored = runner.storage.read("SPY", "eod_prices")
    assert len(stored) == 5
    # Pre-2024 rows survived untouched
    assert stored.loc["2023-12-01", "adjusted_close"] == 445.0
    assert stored.loc["2023-12-15", "adjusted_close"] == 455.0
    # In-window rows updated with restated adjusted_close
    assert stored.loc["2024-01-02", "adjusted_close"] == 468.0
    assert stored.loc["2024-01-04", "adjusted_close"] == 470.0


def test_full_shrink_guard_and_allow_shrink(tmp_path):
    """Shrink guard returns REPLACE_GUARD without writing; allow_shrink=True overrides it."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))

    job = DownloadJob(
        name="full",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["SPY"],
        refresh_mode=RefreshMode.FULL,
    )
    # Seed 10 rows
    dates10 = pd.date_range("2024-01-02", periods=10, freq="B")
    prov.responses = [_price_df(dates10, [100.0] * 10)]
    assert runner.run_job(job).all_succeeded

    # Return only 4 rows (< 50% of 10) -> REPLACE_GUARD, file untouched
    prov.responses = [_price_df(dates10[:4], [999.0] * 4)]
    res_guard = runner.run_job(job)
    assert not res_guard.all_succeeded
    assert res_guard.results[0].error_code == ErrorCode.REPLACE_GUARD
    assert len(runner.storage.read("SPY", "eod_prices")) == 10

    # With allow_shrink=True -> write succeeds
    job_allow = job.model_copy(update={"allow_shrink": True})
    prov.responses = [_price_df(dates10[:4], [999.0] * 4)]
    res_ok = runner.run_job(job_allow)
    assert res_ok.all_succeeded
    assert len(runner.storage.read("SPY", "eod_prices")) == 4


def test_full_empty_returns_provider_empty_and_preserves_existing(tmp_path):
    """Empty fetch in FULL returns PROVIDER_EMPTY and leaves existing file untouched."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))

    job = DownloadJob(
        name="full",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["SPY"],
        refresh_mode=RefreshMode.FULL,
    )
    prov.responses = [_price_df(["2024-01-02", "2024-01-03"], [100.0, 101.0])]
    assert runner.run_job(job).all_succeeded

    prov.responses = [pd.DataFrame()]
    res = runner.run_job(job)
    assert not res.all_succeeded
    assert res.results[0].error_code == ErrorCode.PROVIDER_EMPTY
    assert len(runner.storage.read("SPY", "eod_prices")) == 2


def test_settled_bar_cutoff_1500_vs_1730_et_and_2400_utc(tmp_path):
    """Cutoff drops today at 15:00 ET, keeps at 17:30 ET, and respects settle_after='24:00'."""
    # Friday 2024-01-12 15:00 EST = 20:00 UTC -> drops 2024-01-12
    runner1, prov1 = _make_runner(tmp_path / "r1", clock=_fixed_clock(2024, 1, 12, 20, 0))
    job = DownloadJob(
        name="et",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        refresh_mode=RefreshMode.FULL,
    )
    prov1.responses = [_price_df(["2024-01-11", "2024-01-12"], [100.0, 101.0])]
    res1 = runner1.run_job(job)
    assert res1.all_succeeded
    assert res1.results[0].rows_downloaded == 1
    df1 = runner1.storage.read("AAPL", "eod_prices")
    assert list(df1.index.date) == [date(2024, 1, 11)]

    # Friday 2024-01-12 17:30 EST = 22:30 UTC (also 00:30 Sat Europe/Athens) -> keeps 2024-01-12
    runner2, prov2 = _make_runner(tmp_path / "r2", clock=_fixed_clock(2024, 1, 12, 22, 30))
    prov2.responses = [_price_df(["2024-01-11", "2024-01-12"], [100.0, 101.0])]
    res2 = runner2.run_job(job)
    assert res2.all_succeeded
    assert res2.results[0].rows_downloaded == 2
    df2 = runner2.storage.read("AAPL", "eod_prices")
    assert list(df2.index.date) == [date(2024, 1, 11), date(2024, 1, 12)]

    # Crypto: settle_tz="UTC", settle_after="24:00"
    # At 2024-01-12 23:59 UTC -> Friday 2024-01-12 is NOT settled yet -> dropped
    runner3, prov3 = _make_runner(tmp_path / "r3", clock=_fixed_clock(2024, 1, 12, 23, 59))
    crypto_job = DownloadJob(
        name="crypto",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["BTC-USD.CC"],
        refresh_mode=RefreshMode.FULL,
        settle_tz="UTC",
        settle_after="24:00",
    )
    prov3.responses = [_price_df(["2024-01-11", "2024-01-12"], [40000.0, 41000.0])]
    runner3.run_job(crypto_job)
    assert list(runner3.storage.read("BTC-USD.CC", "eod_prices").index.date) == [date(2024, 1, 11)]

    # At 2024-01-13 00:01 UTC -> 2024-01-12 IS settled, 2024-01-13 is dropped
    runner4, prov4 = _make_runner(tmp_path / "r4", clock=_fixed_clock(2024, 1, 13, 0, 1))
    prov4.responses = [
        _price_df(["2024-01-11", "2024-01-12", "2024-01-13"], [40000.0, 41000.0, 42000.0])
    ]
    runner4.run_job(crypto_job)
    assert list(runner4.storage.read("BTC-USD.CC", "eod_prices").index.date) == [
        date(2024, 1, 11),
        date(2024, 1, 12),
    ]


def test_last_checked_updated_on_empty_fetch(tmp_path):
    """Empty fetch in INCREMENTAL/ROLLING_OVERLAP updates last_checked without rewriting data."""
    t1 = datetime(2024, 1, 10, 23, 0, tzinfo=timezone.utc)
    t2 = datetime(2024, 1, 15, 23, 0, tzinfo=timezone.utc)
    clock_val = [t1]
    runner, prov = _make_runner(tmp_path, clock=lambda: clock_val[0])

    job = DownloadJob(
        name="inc",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["AAPL"],
        refresh_mode=RefreshMode.INCREMENTAL,
    )
    prov.responses = [_price_df(["2024-01-09", "2024-01-10"], [100.0, 101.0])]
    runner.run_job(job)

    meta1 = runner.storage.read_meta("AAPL", "eod_prices")
    assert meta1 is not None
    assert meta1.last_downloaded == t1
    assert meta1.last_checked == t1

    # Advance clock to holiday (2024-01-15); provider returns empty
    clock_val[0] = t2
    prov.responses = [pd.DataFrame()]
    res2 = runner.run_job(job)
    assert res2.all_succeeded
    assert res2.results[0].rows_downloaded == 0
    assert res2.results[0].rows_total == 2

    meta2 = runner.storage.read_meta("AAPL", "eod_prices")
    assert meta2 is not None
    assert meta2.last_downloaded == t1  # data file untouched
    assert meta2.last_checked == t2
    assert meta2.fetch_start == date(2024, 1, 11)


def test_provider_default_refresh_mode_used_when_job_omits_it(tmp_path):
    """When job.refresh_mode is None, provider.default_refresh_mode() is used."""

    class FullDefaultProvider(ScriptedProvider):
        name = "full_default"
        _default_mode = RefreshMode.FULL

    runner, prov = _make_runner(
        tmp_path,
        provider_cls=FullDefaultProvider,
        clock=_fixed_clock(2024, 2, 1, 23, 0),
    )

    job = DownloadJob(
        name="econ",
        provider="full_default",
        data_type=DataType.ECONOMIC,
        symbols=["PAYEMS"],
    )
    assert job.refresh_mode is None

    prov.responses = [_price_df(["2024-01-01"], [100.0]), pd.DataFrame()]
    assert runner.run_job(job).all_succeeded
    # Second run returns empty -> because provider default is FULL, this fails with PROVIDER_EMPTY
    res2 = runner.run_job(job)
    assert not res2.all_succeeded
    assert res2.results[0].error_code == ErrorCode.PROVIDER_EMPTY


def test_non_timeseries_rolling_overlap_behaves_as_full_with_shrink_guard(tmp_path):
    """Non-DatetimeIndex data in ROLLING_OVERLAP does whole-file replace with shrink guard."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))

    job = DownloadJob(
        name="fund",
        provider="scripted",
        data_type=DataType.FUNDAMENTALS,
        symbols=["AAPL"],
        refresh_mode=RefreshMode.ROLLING_OVERLAP,
    )
    df1 = pd.DataFrame({"rev": [10, 20, 30, 40]}, index=pd.Index(["Q1", "Q2", "Q3", "Q4"]))
    df_small = pd.DataFrame({"rev": [99]}, index=pd.Index(["Q1"]))
    prov.responses = [df1, df_small]

    assert runner.run_job(job).all_succeeded
    res2 = runner.run_job(job)
    assert not res2.all_succeeded
    assert res2.results[0].error_code == ErrorCode.REPLACE_GUARD


def test_concurrent_providers_return_in_config_order(tmp_path):
    """Two providers run concurrently, and results are returned in original config order."""
    barrier = threading.Barrier(2, timeout=5)
    overlap_detected = threading.Event()

    class SlowProvider(BaseProvider):
        name = "slow_p"
        supported_data_types = [DataType.EOD_PRICES]

        def requires_api_key(self):
            return False

        def is_available(self):
            return True

        def download(self, job, start_override=None):
            barrier.wait()
            overlap_detected.set()
            time.sleep(0.08)
            return _price_df(["2024-01-02"], [1.0])

        def get_last_available_date(self, symbol, data_type):
            return None

    class FastProvider(BaseProvider):
        name = "fast_p"
        supported_data_types = [DataType.EOD_PRICES]

        def requires_api_key(self):
            return False

        def is_available(self):
            return True

        def download(self, job, start_override=None):
            barrier.wait()
            overlap_detected.set()
            return _price_df(["2024-01-02"], [2.0])

        def get_last_available_date(self, symbol, data_type):
            return None

    reg = ProviderRegistry()
    reg.register(SlowProvider)
    reg.register(FastProvider)

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        max_workers=4,
        providers={"slow_p": ProviderConfig(), "fast_p": ProviderConfig()},
        jobs=[
            DownloadJob(
                name="first_slow",
                provider="slow_p",
                data_type=DataType.EOD_PRICES,
                symbols=["A"],
            ),
            DownloadJob(
                name="second_fast",
                provider="fast_p",
                data_type=DataType.EOD_PRICES,
                symbols=["B"],
            ),
        ],
    )
    runner = DownloadRunner(cfg, reg, clock=_fixed_clock(2024, 1, 10, 23, 0))
    results = runner.run_all_jobs()

    assert overlap_detected.is_set()
    assert [r.job_name for r in results] == ["first_slow", "second_fast"]
    assert all(r.all_succeeded for r in results)


def test_max_workers_one_runs_serially(tmp_path):
    """max_workers=1 executes provider groups strictly serially."""
    events: list[str] = []

    class ProviderA(BaseProvider):
        name = "prov_a"
        supported_data_types = [DataType.EOD_PRICES]

        def requires_api_key(self):
            return False

        def is_available(self):
            return True

        def download(self, job, start_override=None):
            events.append("a_start")
            time.sleep(0.03)
            events.append("a_end")
            return _price_df(["2024-01-02"], [1.0])

        def get_last_available_date(self, symbol, data_type):
            return None

    class ProviderB(BaseProvider):
        name = "prov_b"
        supported_data_types = [DataType.EOD_PRICES]

        def requires_api_key(self):
            return False

        def is_available(self):
            return True

        def download(self, job, start_override=None):
            events.append("b_start")
            time.sleep(0.03)
            events.append("b_end")
            return _price_df(["2024-01-02"], [2.0])

        def get_last_available_date(self, symbol, data_type):
            return None

    reg = ProviderRegistry()
    reg.register(ProviderA)
    reg.register(ProviderB)

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        max_workers=1,
        providers={"prov_a": ProviderConfig(), "prov_b": ProviderConfig()},
        jobs=[
            DownloadJob(
                name="job_a",
                provider="prov_a",
                data_type=DataType.EOD_PRICES,
                symbols=["A"],
            ),
            DownloadJob(
                name="job_b",
                provider="prov_b",
                data_type=DataType.EOD_PRICES,
                symbols=["B"],
            ),
        ],
    )
    runner = DownloadRunner(cfg, reg, clock=_fixed_clock(2024, 1, 10, 23, 0))
    results = runner.run_all_jobs()

    assert [r.job_name for r in results] == ["job_a", "job_b"]
    assert events == ["a_start", "a_end", "b_start", "b_end"]


def test_runner_error_classification_redaction_and_group_isolation(tmp_path):
    """ProviderError preserves code, generic error redacts as INTERNAL_ERROR, isolation holds."""
    secret = "RUNNER_SECRET_TOKEN_777"
    register_secret(secret)

    class FailingProvider(BaseProvider):
        name = "failing_p"
        supported_data_types = [DataType.EOD_PRICES]

        def requires_api_key(self):
            return False

        def is_available(self):
            return True

        def download(self, job, start_override=None):
            if job.symbols[0] == "UNKNOWN":
                raise ProviderError(ErrorCode.SYMBOL_UNKNOWN, "HTTP 404 for UNKNOWN", status=404)
            raise RuntimeError(f"crash with {secret} and ?api_token=abc123")

        def get_last_available_date(self, symbol, data_type):
            return None

    reg = ProviderRegistry()
    reg.register(FailingProvider)
    reg.register(MockProvider)

    cfg = AppConfig(
        output_dir=str(tmp_path / "data"),
        max_workers=2,
        providers={"failing_p": ProviderConfig(), "mock": ProviderConfig()},
        jobs=[
            DownloadJob(
                name="fail_job",
                provider="failing_p",
                data_type=DataType.EOD_PRICES,
                symbols=["UNKNOWN", "CRASH"],
            ),
            DownloadJob(
                name="good_job",
                provider="mock",
                data_type=DataType.EOD_PRICES,
                symbols=["AAPL"],
            ),
        ],
    )
    runner = DownloadRunner(cfg, reg, clock=_fixed_clock(2024, 1, 10, 23, 0))
    results = runner.run_all_jobs()

    assert results[0].job_name == "fail_job"
    assert results[0].results[0].error_code == ErrorCode.SYMBOL_UNKNOWN
    assert results[0].results[1].error_code == ErrorCode.INTERNAL_ERROR
    assert secret not in (results[0].results[1].error or "")
    assert "abc123" not in (results[0].results[1].error or "")

    # Other provider group was completely unaffected
    assert results[1].job_name == "good_job"
    assert results[1].all_succeeded


# ── Regression tests: FULL window clipping, unreadable stored file ──


def test_full_clips_fetched_rows_outside_window(tmp_path):
    """Rows the provider returns outside [S, E] are dropped, so no duplicate dates are stored."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))
    seed = DownloadJob(
        name="seed",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["AV"],
        refresh_mode=RefreshMode.FULL,
    )
    four_days = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
    prov.responses = [_price_df(four_days, [1.0, 2.0, 3.0, 4.0])]
    assert runner.run_job(seed).all_succeeded

    windowed = seed.model_copy(
        update={"start_date": date(2024, 1, 3), "end_date": date(2024, 1, 4)}
    )
    # Provider ignores the window (as Alpha Vantage ignores end_date) and returns every row
    prov.responses = [_price_df(four_days, [9.0, 9.0, 9.0, 9.0])]
    res = runner.run_job(windowed)
    assert res.all_succeeded
    assert res.results[0].rows_downloaded == 2

    stored = runner.storage.read("AV", "eod_prices")
    assert not stored.index.duplicated().any()
    assert list(stored["close"]) == [1.0, 9.0, 9.0, 4.0]
    assert res.results[0].rows_total == 4


def test_full_shrink_guard_counts_only_rows_inside_window(tmp_path):
    """Out-of-window rows cannot hide a shrinking in-window fetch from the shrink guard."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 3, 1, 23, 0))
    job = DownloadJob(
        name="full",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["SPY"],
        start_date=date(2024, 1, 15),
        refresh_mode=RefreshMode.FULL,
    )
    stored_dates = pd.date_range("2024-01-15", periods=10, freq="B")
    prov.responses = [_price_df(stored_dates, [100.0] * 10)]
    assert runner.run_job(job).all_succeeded

    # 3 rows inside the window plus 8 rows before S: 11 fetched, but only 3 of 10 in window
    before_start = pd.date_range("2024-01-01", periods=8, freq="D")
    fetched = _price_df(list(before_start) + list(stored_dates[:3]), [5.0] * 11)
    prov.responses = [fetched]
    res = runner.run_job(job)
    assert res.results[0].error_code == ErrorCode.REPLACE_GUARD
    assert len(runner.storage.read("SPY", "eod_prices")) == 10


def test_unreadable_stored_file_fails_symbol_without_overwriting(tmp_path):
    """A damaged dataset yields a failed result and the file is left for repair."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))
    job = DownloadJob(
        name="roll",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["GLD"],
        refresh_mode=RefreshMode.ROLLING_OVERLAP,
    )
    prov.responses = [_price_df(pd.date_range("2024-01-02", periods=20, freq="B"), [1.0] * 20)]
    assert runner.run_job(job).all_succeeded

    data_path = runner.storage.get_data_path("GLD", "eod_prices")
    data_path.write_bytes(b"not a parquet file")
    prov.responses = [_price_df(["2024-01-30"], [2.0])]
    res = runner.run_job(job)
    assert not res.all_succeeded
    assert res.results[0].error_code == ErrorCode.INTERNAL_ERROR
    assert data_path.read_bytes() == b"not a parquet file"


def test_unreadable_stored_file_fails_unwindowed_full_unless_allow_shrink(tmp_path):
    """Unwindowed FULL refuses to overwrite a damaged file unless allow_shrink=True."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))
    job = DownloadJob(
        name="full_unwindowed",
        provider="scripted",
        data_type=DataType.EOD_PRICES,
        symbols=["GLD"],
        refresh_mode=RefreshMode.FULL,
    )
    prov.responses = [_price_df(pd.date_range("2024-01-02", periods=20, freq="B"), [1.0] * 20)]
    assert runner.run_job(job).all_succeeded

    data_path = runner.storage.get_data_path("GLD", "eod_prices")
    data_path.write_bytes(b"corrupt")

    # allow_shrink=False: refuses to overwrite damaged file
    prov.responses = [_price_df(["2024-01-30"], [2.0])]
    res = runner.run_job(job)
    assert not res.all_succeeded
    assert res.results[0].error_code == ErrorCode.INTERNAL_ERROR
    assert data_path.read_bytes() == b"corrupt"

    # allow_shrink=True: explicit full replace can repair the file
    repair_job = job.model_copy(update={"allow_shrink": True})
    prov.responses = [_price_df(["2024-01-30"], [2.0])]
    res_repair = runner.run_job(repair_job)
    assert res_repair.all_succeeded
    assert len(runner.storage.read("GLD", "eod_prices")) == 1


def test_run_adhoc_without_overlap_days_uses_job_default(tmp_path):
    """run_adhoc(overlap_days=None) leaves DownloadJob's default in place."""
    runner, prov = _make_runner(tmp_path, clock=_fixed_clock(2024, 2, 1, 23, 0))
    prov.responses = [_price_df(["2024-01-02"], [1.0])]
    runner.run_adhoc("scripted", "eod_prices", ["AAPL"])
    assert prov.calls[0][0].overlap_days == DownloadJob.model_fields["overlap_days"].default

    prov.responses = [_price_df(["2024-01-03"], [2.0])]
    runner.run_adhoc("scripted", "eod_prices", ["MSFT"], overlap_days=30)
    assert prov.calls[1][0].overlap_days == 30
