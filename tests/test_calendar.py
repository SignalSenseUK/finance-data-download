"""Tests for economic calendar providers, lookahead_days, runner, and DataClient.get_calendar."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

from finance_downloader import DataClient, DataType, ErrorCode, RefreshMode
from finance_downloader.core.base_provider import (
    CALENDAR_COLUMNS,
    CALENDAR_SYMBOL,
    BaseProvider,
    build_calendar_frame,
    calendar_event_id,
)
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    AppConfig,
    DownloadJob,
    StorageFormat,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.core.storage import DataStorage
from finance_downloader.providers.eodhd import EodhdProvider
from finance_downloader.providers.finnhub import FinnhubProvider
from finance_downloader.runner import DownloadRunner

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def _json_response(url: str, payload: object, status_code: int = 200) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.url = url
    resp.headers = {}
    resp.text = json.dumps(payload) if not isinstance(payload, str) else payload
    resp.json.return_value = payload
    return resp


def _load_fixture(name: str) -> object:
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


def _make_calendar_df(
    provider: str,
    entries: list[tuple[str, str, str, float | None, str | None]],
) -> pd.DataFrame:
    """Build a calendar DataFrame from (ts_iso, country, event, actual, impact) tuples."""
    rows: list[dict[str, object]] = []
    timestamps: list[pd.Timestamp] = []
    for ts_str, country, event, actual, impact in entries:
        ts = pd.Timestamp(ts_str, tz="UTC")
        timestamps.append(ts)
        rows.append(
            {
                "event_id": calendar_event_id(provider, country, event, ts),
                "country": country,
                "event": event,
                "impact": impact,
                "period": None,
                "actual": float("nan") if actual is None else actual,
                "estimate": float("nan"),
                "prev": float("nan"),
                "unit": None,
            }
        )
    return build_calendar_frame(rows, timestamps)


class TestFinnhubCalendarProvider:
    def test_fixture_parsing_schema_dedup_and_simultaneous_timestamps(self, monkeypatch):
        monkeypatch.setenv("FINNHUB_API_KEY", "finnhub_cal_secret_123")
        prov = FinnhubProvider()
        prov._limiter.acquire = lambda: None
        prov._session = MagicMock(spec=requests.Session)
        payload = _load_fixture("finnhub_economic_calendar.json")
        prov._session.get.return_value = _json_response(
            "https://finnhub.io/api/v1/calendar/economic", payload
        )

        assert DataType.ECONOMIC_CALENDAR in prov.supported_data_types
        assert prov.default_refresh_mode(DataType.ECONOMIC_CALENDAR) == RefreshMode.FULL
        assert prov.default_refresh_mode(DataType.EOD_PRICES) == RefreshMode.INCREMENTAL
        assert prov.get_last_available_date(CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR) is None

        job = DownloadJob(
            name="cal",
            provider="finnhub",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 10),
            end_date=date(2025, 1, 15),
        )
        df = prov.download(job, start_override=date(2025, 1, 10))

        # Exact duplicate NFP row is dropped; 5 distinct events remain
        assert len(df) == 5
        assert list(df.columns) == CALENDAR_COLUMNS
        assert isinstance(df.index, pd.DatetimeIndex)
        assert df.index.name == "datetime_utc"
        assert str(df.index.tz) == "UTC"

        # Two distinct events share 2025-01-10 13:30:00 UTC
        same_ts = df.loc[pd.Timestamp("2025-01-10 13:30:00", tz="UTC")]
        assert len(same_ts) == 2
        assert list(same_ts["event"]) == ["Non Farm Payrolls", "Unemployment Rate"]
        assert list(same_ts["impact"]) == ["high", "high"]

        # Deterministic sha1 event_id formula from §2.1
        nfp_row = same_ts.iloc[0]
        expected_id = hashlib.sha1(
            b"finnhub|US|Non Farm Payrolls|2025-01-10T13:30:00+00:00"
        ).hexdigest()[:16]
        assert nfp_row["event_id"] == expected_id
        assert nfp_row["actual"] == 256.0
        assert nfp_row["estimate"] == 160.0
        assert nfp_row["prev"] == 212.0
        assert nfp_row["unit"] == "K"
        assert pd.isna(nfp_row["period"])

        # Future event with null actual and blank unit -> missing
        eu_row = df[df["country"] == "EU"].iloc[0]
        assert pd.isna(eu_row["actual"])
        assert pd.isna(eu_row["estimate"])
        assert pd.isna(eu_row["unit"])

        # Request query params sent correctly
        _, kwargs = prov._session.get.call_args
        assert kwargs["params"]["from"] == "2025-01-10"
        assert kwargs["params"]["to"] == "2025-01-15"
        assert kwargs["params"]["token"] == "finnhub_cal_secret_123"

    def test_403_returns_provider_auth_without_retry(self, monkeypatch):
        monkeypatch.setenv("FINNHUB_API_KEY", "finnhub_cal_secret_123")
        prov = FinnhubProvider()
        prov._limiter.acquire = lambda: None
        prov._session = MagicMock(spec=requests.Session)
        prov._session.get.return_value = _json_response(
            "https://finnhub.io/api/v1/calendar/economic",
            {"error": "You don't have access to this resource."},
            status_code=403,
        )

        job = DownloadJob(
            name="cal",
            provider="finnhub",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 10),
            end_date=date(2025, 1, 15),
        )
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PROVIDER_AUTH
        assert exc_info.value.retryable is False
        assert prov._session.get.call_count == 1

    def test_malformed_response_and_bad_timestamp_raise_parse_error(self, monkeypatch):
        monkeypatch.setenv("FINNHUB_API_KEY", "finnhub_cal_secret_123")
        prov = FinnhubProvider()
        prov._limiter.acquire = lambda: None
        prov._session = MagicMock(spec=requests.Session)
        job = DownloadJob(
            name="cal",
            provider="finnhub",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
        )

        prov._session.get.return_value = _json_response("u", {"unexpected": []})
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PARSE_ERROR

        prov._session.get.return_value = _json_response(
            "u", {"economicCalendar": [{"country": "US", "event": "CPI", "time": "not-a-date"}]}
        )
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PARSE_ERROR


class TestEodhdCalendarProvider:
    def test_fixture_parsing_schema_dedup_and_paging(self, monkeypatch):
        monkeypatch.setenv("EODHD_API_KEY", "eodhd_cal_secret_456")
        prov = EodhdProvider()
        prov._limiter.acquire = lambda: None
        prov._calendar_page_size = 2
        prov._session = MagicMock(spec=requests.Session)
        payload = _load_fixture("eodhd_economic_calendar.json")
        assert isinstance(payload, list)

        pages = [payload[:2], payload[2:4], payload[4:]]
        seen_params: list[dict] = []

        def fake_get(url, params=None, **kwargs):
            seen_params.append(dict(params or {}))
            idx = len(seen_params) - 1
            return _json_response(url, pages[idx])

        prov._session.get.side_effect = fake_get

        assert DataType.ECONOMIC_CALENDAR in prov.supported_data_types
        assert prov.default_refresh_mode(DataType.ECONOMIC_CALENDAR) == RefreshMode.FULL
        assert prov.default_refresh_mode(DataType.EOD_PRICES) == RefreshMode.INCREMENTAL
        assert prov.get_last_available_date(CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR) is None

        job = DownloadJob(
            name="cal",
            provider="eodhd",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 10),
            end_date=date(2025, 1, 15),
        )
        df = prov.download(job, start_override=date(2025, 1, 10))

        # 3 pages fetched: offset 0 (2 rows), offset 2 (2 rows), offset 4 (1 row < page_size)
        assert len(seen_params) == 3
        assert [(p["limit"], p["offset"]) for p in seen_params] == [(2, 0), (2, 2), (2, 4)]
        assert all(p["from"] == "2025-01-10" and p["to"] == "2025-01-15" for p in seen_params)

        # 5 records in fixture -> 1 exact duplicate NFP dropped -> 4 rows
        assert len(df) == 4
        assert list(df.columns) == CALENDAR_COLUMNS
        assert df.index.name == "datetime_utc"
        assert str(df.index.tz) == "UTC"

        same_ts = df.loc[pd.Timestamp("2025-01-10 13:30:00", tz="UTC")]
        assert len(same_ts) == 2
        assert list(same_ts["event"]) == ["Non Farm Payrolls", "Unemployment Rate"]

        nfp_row = same_ts.iloc[0]
        expected_id = hashlib.sha1(
            b"eodhd|US|Non Farm Payrolls|2025-01-10T13:30:00+00:00"
        ).hexdigest()[:16]
        assert nfp_row["event_id"] == expected_id
        assert nfp_row["period"] == "Dec"
        assert nfp_row["actual"] == 256.0
        assert nfp_row["estimate"] == 160.0
        assert nfp_row["prev"] == 212.0
        assert pd.isna(nfp_row["impact"])
        assert pd.isna(nfp_row["unit"])

        cpi_row = df[df["event"] == "CPI YoY"].iloc[0]
        assert pd.isna(cpi_row["actual"])
        assert cpi_row["estimate"] == 2.9
        assert cpi_row["prev"] == 2.7

    def test_403_returns_provider_auth_without_retry(self, monkeypatch):
        monkeypatch.setenv("EODHD_API_KEY", "eodhd_cal_secret_456")
        prov = EodhdProvider()
        prov._limiter.acquire = lambda: None
        prov._session = MagicMock(spec=requests.Session)
        prov._session.get.return_value = _json_response(
            "https://eodhd.com/api/economic-events",
            "Forbidden",
            status_code=403,
        )

        job = DownloadJob(
            name="cal",
            provider="eodhd",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 10),
            end_date=date(2025, 1, 15),
        )
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PROVIDER_AUTH
        assert exc_info.value.retryable is False
        assert prov._session.get.call_count == 1

    def test_non_list_response_or_bad_date_raises_parse_error(self, monkeypatch):
        monkeypatch.setenv("EODHD_API_KEY", "eodhd_cal_secret_456")
        prov = EodhdProvider()
        prov._limiter.acquire = lambda: None
        prov._session = MagicMock(spec=requests.Session)
        job = DownloadJob(
            name="cal",
            provider="eodhd",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
        )

        prov._session.get.return_value = _json_response("u", {"error": "unexpected"})
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PARSE_ERROR

        prov._session.get.return_value = _json_response(
            "u", [{"type": "CPI", "country": "US", "date": ""}]
        )
        with pytest.raises(ProviderError) as exc_info:
            prov.download(job)
        assert exc_info.value.code == ErrorCode.PARSE_ERROR


class TestLookaheadAndCalendarRunner:
    def test_lookahead_days_validation(self):
        job = DownloadJob(
            name="cal",
            provider="eodhd",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            lookback_days=7,
            lookahead_days=14,
        )
        assert job.lookahead_days == 14
        for bad in (0, -5):
            with pytest.raises(ValueError):
                DownloadJob(
                    name="cal",
                    provider="eodhd",
                    data_type=DataType.ECONOMIC_CALENDAR,
                    symbols=[CALENDAR_SYMBOL],
                    lookahead_days=bad,
                )

    @pytest.mark.parametrize("storage_format", [StorageFormat.PARQUET, StorageFormat.CSV])
    def test_lookahead_future_events_reschedules_and_empty_window(
        self, tmp_path, storage_format
    ):
        # Clock: 2025-01-10 15:00 UTC (10:00 ET — before 17:00 ET settle cutoff)
        now = [datetime(2025, 1, 10, 15, 0, tzinfo=timezone.utc)]
        calls: list[tuple[date | None, date | None]] = []
        responses: list[pd.DataFrame] = []

        class FakeCalProvider(BaseProvider):
            name = "fake_cal"
            supported_data_types = [DataType.ECONOMIC_CALENDAR]

            def requires_api_key(self) -> bool:
                return False

            def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
                return RefreshMode.FULL

            def download(self, job, start_override=None):
                calls.append((start_override, job.end_date))
                return responses.pop(0)

            def get_last_available_date(self, symbol, data_type):
                return None

        reg = ProviderRegistry()
        reg.register(FakeCalProvider)
        cfg = AppConfig(output_dir=str(tmp_path / "data"), storage_format=storage_format)
        runner = DownloadRunner(cfg, reg, clock=lambda: now[0])
        storage = DataStorage(tmp_path / "data", storage_format, clock=lambda: now[0])

        # 1. Seed initial window [2025-01-03, 2025-01-24] via lookback_days=7, lookahead_days=14
        # Includes simultaneous timestamps, an outside-future event that will remain,
        # and a future event well past today (must NOT be dropped by settled-bar cutoff!).
        responses.append(
            _make_calendar_df(
                "fake_cal",
                [
                    ("2025-01-05 13:30:00", "US", "Early Event", 1.0, "low"),
                    ("2025-01-10 13:30:00", "US", "Non Farm Payrolls", 256.0, "high"),
                    ("2025-01-10 13:30:00", "US", "Unemployment Rate", 4.1, "high"),
                    ("2025-01-15 13:30:00", "US", "Cancelled Speech", None, "medium"),
                    ("2025-01-20 14:00:00", "US", "Future GDP", None, "high"),
                ],
            )
        )
        job = DownloadJob(
            name="cal_window",
            provider="fake_cal",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            lookback_days=7,
            lookahead_days=14,
            exclude_partial_today=True,
        )
        res1 = runner.run_job(job)
        assert res1.all_succeeded
        assert calls[-1] == (date(2025, 1, 3), date(2025, 1, 24))

        stored, meta = storage.read_consistent(CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR.value)
        assert meta is not None
        assert meta.fetch_start == date(2025, 1, 3)
        assert meta.fetch_end == date(2025, 1, 24)
        assert len(stored) == 5
        # Simultaneous timestamps preserved & future event (2025-01-20) not dropped by cutoff
        assert len(stored.loc[pd.Timestamp("2025-01-10 13:30:00", tz="UTC")]) == 2
        assert "Future GDP" in set(stored["event"])

        # 2. Refresh sub-window [2025-01-12, 2025-01-18] where "Cancelled Speech" is removed
        # and replaced by "Rescheduled Speech". Explicit end_date wins over lookahead_days.
        now[0] = datetime(2025, 1, 11, 12, 0, tzinfo=timezone.utc)
        responses.append(
            _make_calendar_df(
                "fake_cal",
                [
                    ("2025-01-16 15:00:00", "US", "Rescheduled Speech", None, "medium"),
                ],
            )
        )
        sub_job = DownloadJob(
            name="cal_sub",
            provider="fake_cal",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 12),
            end_date=date(2025, 1, 18),
            lookahead_days=30,  # explicit end_date must win
        )
        res2 = runner.run_job(sub_job)
        assert res2.all_succeeded
        assert calls[-1] == (date(2025, 1, 12), date(2025, 1, 18))

        stored2, meta2 = storage.read_consistent(
            CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR.value
        )
        events2 = set(stored2["event"])
        assert "Cancelled Speech" not in events2
        assert "Rescheduled Speech" in events2
        # Rows outside [2025-01-12, 2025-01-18] are kept
        assert {"Early Event", "Non Farm Payrolls", "Unemployment Rate", "Future GDP"} <= events2
        assert meta2 is not None and meta2.fetch_end == date(2025, 1, 18)

        # 3. Empty weekend window [2025-01-18, 2025-01-19]: succeeds (NOT PROVIDER_EMPTY),
        # updates last_checked / fetch_start / fetch_end, leaves stored rows intact.
        now[0] = datetime(2025, 1, 12, 9, 0, tzinfo=timezone.utc)
        responses.append(pd.DataFrame())
        weekend_job = DownloadJob(
            name="cal_weekend",
            provider="fake_cal",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 18),
            end_date=date(2025, 1, 19),
        )
        res3 = runner.run_job(weekend_job)
        assert res3.all_succeeded
        assert res3.results[0].error_code is None
        assert res3.results[0].rows_downloaded == 0

        stored3, meta3 = storage.read_consistent(
            CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR.value
        )
        assert len(stored3) == len(stored2)
        assert meta3 is not None
        assert meta3.last_checked == now[0]
        assert meta3.fetch_start == date(2025, 1, 18)
        assert meta3.fetch_end == date(2025, 1, 19)

        # 4. Shrink guard still protects FULL calendar refreshes unless allow_shrink=True
        responses.append(
            _make_calendar_df(
                "fake_cal",
                [("2025-01-10 13:30:00", "US", "Only One Row", 1.0, "high")],
            )
        )
        shrink_job = DownloadJob(
            name="cal_shrink",
            provider="fake_cal",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 31),
        )
        res4 = runner.run_job(shrink_job)
        assert not res4.all_succeeded
        assert res4.results[0].error_code == ErrorCode.REPLACE_GUARD
        stored4, _ = storage.read_consistent(CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR.value)
        assert len(stored4) == len(stored3)


class TestDataClientGetCalendar:
    def _make_client(self, tmp_path, provider_cls, *, clock, jobs=None):
        cfg = AppConfig(output_dir=str(tmp_path / "data"), jobs=jobs or [])
        client = DataClient(cfg, clock=clock)
        client._registry.register(provider_cls)
        return client

    def test_freshness_by_window_max_age_countries_offline_and_errors(self, tmp_path):
        now = [datetime(2025, 1, 12, 12, 0, tzinfo=timezone.utc)]
        calls: list[tuple[date | None, date | None]] = []
        fail_next: list[Exception | None] = [None]
        init_count = 0

        class FakeCalProvider(BaseProvider):
            name = "cal_p"
            supported_data_types = [DataType.ECONOMIC_CALENDAR]

            def __init__(self, config=None):
                nonlocal init_count
                init_count += 1
                super().__init__(config)

            def requires_api_key(self) -> bool:
                return False

            def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
                return RefreshMode.FULL

            def download(self, job, start_override=None):
                calls.append((start_override, job.end_date))
                if fail_next[0] is not None:
                    err = fail_next[0]
                    fail_next[0] = None
                    raise err
                return _make_calendar_df(
                    "cal_p",
                    [
                        ("2025-01-10 13:30:00", "US", "Non Farm Payrolls", 256.0, "high"),
                        ("2025-01-10 13:30:00", "US", "Unemployment Rate", 4.1, "high"),
                        ("2025-01-14 07:00:00", "GB", "GDP MoM", 0.1, "medium"),
                        ("2025-01-15 13:30:00", "US", "CPI YoY", None, "high"),
                    ],
                )

            def get_last_available_date(self, symbol, data_type):
                return None

        client = self._make_client(tmp_path, FakeCalProvider, clock=lambda: now[0])

        # 1. Offline refresh="never" on cold cache -> NOT_CACHED, zero provider init
        miss = client.get_calendar(
            "cal_p", date(2025, 1, 10), date(2025, 1, 15), refresh="never"
        )
        assert miss.df.empty
        assert list(miss.df.columns) == CALENDAR_COLUMNS
        assert miss.df.index.name == "datetime_utc"
        assert miss.error_code == ErrorCode.NOT_CACHED
        assert miss.from_cache is True
        assert init_count == 0

        # 2. Initial sync for [Jan 10, Jan 15] with countries filter on slice only
        f1 = client.get_calendar(
            "cal_p",
            date(2025, 1, 10),
            date(2025, 1, 15),
            countries=["us"],
        )
        assert f1.error_code is None
        assert f1.from_cache is False
        assert calls == [(date(2025, 1, 10), date(2025, 1, 15))]
        assert list(f1.df["country"]) == ["US", "US", "US"]
        assert str(f1.df.index.tz) == "UTC"
        assert f1.df.index.name == "datetime_utc"

        # 3. Narrower window [Jan 13, Jan 15] within max_age -> fresh (0 calls), GB row present!
        now[0] = datetime(2025, 1, 12, 15, 0, tzinfo=timezone.utc)
        f2 = client.get_calendar("cal_p", date(2025, 1, 13), date(2025, 1, 15))
        assert f2.error_code is None
        assert f2.from_cache is True
        assert len(calls) == 1
        assert set(f2.df["country"]) == {"GB", "US"}

        # 4. Wider window [Jan 09, Jan 15] -> stale because fetch_start (Jan 10) > Jan 09
        f3 = client.get_calendar("cal_p", date(2025, 1, 9), date(2025, 1, 15))
        assert f3.from_cache is False
        assert calls[-1] == (date(2025, 1, 9), date(2025, 1, 15))

        # 5. Same window after max_age (6h) elapses -> stale, refetches
        now[0] = datetime(2025, 1, 12, 22, 0, tzinfo=timezone.utc)
        f4 = client.get_calendar("cal_p", date(2025, 1, 10), date(2025, 1, 15))
        assert f4.from_cache is False
        assert len(calls) == 3

        # 6. Sync failure (403 PROVIDER_AUTH) returns cached slice + error_code
        fail_next[0] = ProviderError(ErrorCode.PROVIDER_AUTH, "Paid plan required", retryable=False)
        f5 = client.get_calendar(
            "cal_p",
            date(2025, 1, 10),
            date(2025, 1, 15),
            refresh="always",
            countries=["GB"],
        )
        assert f5.from_cache is True
        assert f5.error_code == ErrorCode.PROVIDER_AUTH
        assert list(f5.df["event"]) == ["GDP MoM"]

        # 7. Missing fetch_start / fetch_end in metadata -> treated as stale
        storage = DataStorage(tmp_path / "data", clock=lambda: now[0])
        meta_path = storage.get_meta_path(CALENDAR_SYMBOL, DataType.ECONOMIC_CALENDAR.value)
        raw_meta = json.loads(meta_path.read_text(encoding="utf-8"))
        raw_meta["fetch_end"] = None
        meta_path.write_text(json.dumps(raw_meta), encoding="utf-8")

        f6 = client.get_calendar("cal_p", date(2025, 1, 10), date(2025, 1, 15))
        assert f6.from_cache is False
        assert len(calls) == 5

    def test_configured_job_subdir_inherited_while_exact_window_overrides_relative_fields(
        self, tmp_path
    ):
        now = datetime(2025, 1, 12, 12, 0, tzinfo=timezone.utc)
        seen_jobs: list[DownloadJob] = []

        class RecordingCalProvider(BaseProvider):
            name = "rec_cal"
            supported_data_types = [DataType.ECONOMIC_CALENDAR]

            def requires_api_key(self) -> bool:
                return False

            def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
                return RefreshMode.FULL

            def download(self, job, start_override=None):
                seen_jobs.append(job)
                return pd.DataFrame()

            def get_last_available_date(self, symbol, data_type):
                return None

        job = DownloadJob(
            name="cal_job",
            provider="rec_cal",
            data_type=DataType.ECONOMIC_CALENDAR,
            symbols=[CALENDAR_SYMBOL],
            output_subdir="calendars",
            lookback_days=7,
            lookahead_days=14,
        )
        client = self._make_client(tmp_path, RecordingCalProvider, clock=lambda: now, jobs=[job])
        frame = client.get_calendar("rec_cal", date(2025, 2, 1), date(2025, 2, 2))
        assert frame.error_code is None
        assert frame.from_cache is False
        assert frame.df.empty
        assert list(frame.df.columns) == CALENDAR_COLUMNS
        assert frame.df.index.name == "datetime_utc"
        assert len(seen_jobs) == 1
        assert seen_jobs[0].output_subdir == "calendars"
        assert seen_jobs[0].start_date == date(2025, 2, 1)
        assert seen_jobs[0].end_date == date(2025, 2, 2)
        assert seen_jobs[0].lookback_days is None
        assert seen_jobs[0].lookahead_days is None

    def test_validation_and_provider_ownership_conflict(self, tmp_path):
        now = datetime(2025, 1, 12, 12, 0, tzinfo=timezone.utc)
        client = DataClient(AppConfig(output_dir=str(tmp_path / "data")), clock=lambda: now)

        # Unsupported provider -> ValueError without instantiation
        with pytest.raises(ValueError, match="does not support"):
            client.get_calendar("yahoo", date(2025, 1, 10), date(2025, 1, 15))

        with pytest.raises(ValueError, match="Invalid refresh"):
            client.get_calendar("eodhd", date(2025, 1, 10), date(2025, 1, 15), refresh="bad")

        with pytest.raises(ValueError, match="must be <="):
            client.get_calendar("eodhd", date(2025, 1, 16), date(2025, 1, 15))

        with pytest.raises(ValueError, match="NaT"):
            client.get_calendar("eodhd", pd.NaT, date(2025, 1, 15))

        with pytest.raises(TypeError, match="start"):
            client.get_calendar("eodhd", None, date(2025, 1, 15))  # type: ignore[arg-type]

        # Seed calendar owned by finnhub at default subdir, then query via eodhd
        storage = DataStorage(tmp_path / "data", clock=lambda: now)
        storage.write(
            _make_calendar_df("finnhub", [("2025-01-10 13:30:00", "US", "NFP", 256.0, "high")]),
            CALENDAR_SYMBOL,
            DataType.ECONOMIC_CALENDAR.value,
            "finnhub",
            meta_updates={"fetch_start": date(2025, 1, 10), "fetch_end": date(2025, 1, 15)},
        )
        conflict = client.get_calendar("eodhd", date(2025, 1, 10), date(2025, 1, 15))
        assert conflict.df.empty
        assert conflict.error_code == ErrorCode.INTERNAL_ERROR
        assert "finnhub" in (conflict.error or "")

        # Finnhub reads its own calendar with datetime / Timestamp args
        ok = client.get_calendar(
            "finnhub",
            datetime(2025, 1, 10, 9, 0),
            pd.Timestamp("2025-01-15 18:00"),
            refresh="never",
        )
        assert ok.error_code is None
        assert list(ok.df["event"]) == ["NFP"]
