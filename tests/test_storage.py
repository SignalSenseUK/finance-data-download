"""Tests for DataStorage module."""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import date, datetime, timezone
from unittest.mock import patch

import pandas as pd
import pytest

from finance_downloader import __version__
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    CURRENT_SCHEMA_VERSION,
    DownloadMetadata,
    ErrorCode,
    StorageFormat,
    sha256_hash,
)
from finance_downloader.core.storage import DataStorage, window_mask


def test_write_and_read_parquet(storage, sample_eod_df):
    """Test writing and reading back a Parquet file."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    result = storage.read("AAPL", "eod_prices")
    assert not result.empty
    assert len(result) == 5
    assert list(result.columns) == ["open", "high", "low", "close", "volume"]


def test_write_and_read_csv(csv_storage, sample_eod_df):
    """Test writing and reading back a CSV file."""
    csv_storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    result = csv_storage.read("AAPL", "eod_prices")
    assert not result.empty
    assert len(result) == 5


def test_metadata_sidecar(storage, sample_eod_df):
    """Test that metadata sidecar is created correctly."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    meta = storage.read_meta("AAPL", "eod_prices")
    assert meta is not None
    assert meta.provider == "yahoo"
    assert meta.symbol == "AAPL"
    assert meta.data_type == "eod_prices"
    assert meta.row_count == 5
    assert meta.last_data_date == date(2024, 1, 8)  # Last business day in range
    assert meta.file_hash.startswith("sha256:")


def test_get_last_data_date(storage, sample_eod_df):
    """Test retrieving last data date from metadata."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    last_date = storage.get_last_data_date("AAPL", "eod_prices")
    assert last_date == date(2024, 1, 8)


def test_get_last_data_date_missing(storage):
    """Test last data date returns None for missing data."""
    assert storage.get_last_data_date("AAPL", "eod_prices") is None


def test_exists(storage, sample_eod_df):
    """Test existence check."""
    assert not storage.exists("AAPL", "eod_prices")
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    assert storage.exists("AAPL", "eod_prices")


def test_append_deduplicates(storage, sample_eod_df):
    """Test that appending deduplicates by date index."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    # Create overlapping new data
    new_dates = pd.date_range("2024-01-08", periods=3, freq="B")
    new_df = pd.DataFrame(
        {
            "open": [155.0, 156.0, 157.0],
            "high": [160.0, 161.0, 162.0],
            "low": [154.0, 155.0, 156.0],
            "close": [159.0, 160.0, 161.0],
            "volume": [1500000, 1600000, 1700000],
        },
        index=pd.DatetimeIndex(new_dates, name="date"),
    )

    storage.append(new_df, "AAPL", "eod_prices", "yahoo")
    result = storage.read("AAPL", "eod_prices")

    # Should have 7 unique dates (5 original + 2 new, 1 overlap)
    assert len(result) == 7
    # The overlapping date should have the new data
    assert result.loc["2024-01-08", "close"] == 159.0


def test_write_empty_df(storage):
    """Test that writing an empty DataFrame is a no-op."""
    empty_df = pd.DataFrame()
    storage.write(empty_df, "AAPL", "eod_prices", "yahoo")

    assert not storage.exists("AAPL", "eod_prices")


def test_list_downloads(storage, sample_eod_df, sample_economic_df):
    """Test listing all downloads."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    storage.write(sample_economic_df, "GDP", "economic", "fred", subdir="macro")

    downloads = storage.list_downloads()
    assert len(downloads) == 2

    symbols = {d["symbol"] for d in downloads}
    assert symbols == {"AAPL", "GDP"}


def test_subdirectory_storage(storage, sample_eod_df):
    """Test writing to a subdirectory."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo", subdir="equities/eod")

    result = storage.read("AAPL", "eod_prices", subdir="equities/eod")
    assert not result.empty
    assert len(result) == 5

    # Should not be found in root
    root_result = storage.read("AAPL", "eod_prices")
    assert root_result.empty


def test_atomic_write_leaves_no_tmp_on_success_or_failure(storage, sample_eod_df):
    """Atomic writes leave no .tmp files on success or mid-write failure."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    data_dir = storage.base_dir
    assert list(data_dir.glob("*.tmp")) == []

    # Simulate a write failure while writing a second update
    original_df = storage.read("AAPL", "eod_prices")
    with patch.object(pd.DataFrame, "to_parquet", side_effect=OSError("disk full")):
        with pytest.raises(OSError, match="disk full"):
            storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    assert list(data_dir.glob("*.tmp")) == []
    # Existing dataset remains intact
    pd.testing.assert_frame_equal(storage.read("AAPL", "eod_prices"), original_df)


def test_data_replaced_before_metadata(storage, sample_eod_df):
    """Data file is atomically replaced before the metadata sidecar."""
    replaced_targets: list[str] = []
    real_replace = os.replace

    def tracking_replace(src, dst):
        replaced_targets.append(os.path.basename(str(dst)))
        return real_replace(src, dst)

    with patch("finance_downloader.core.storage.os.replace", side_effect=tracking_replace):
        storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")

    assert replaced_targets == ["AAPL_eod_prices.parquet", "AAPL_eod_prices.meta.json"]


def test_concurrent_upserts_lose_no_rows(storage):
    """Two threads upserting disjoint rows into one dataset lose nothing."""
    dates_a = pd.date_range("2024-01-01", periods=20, freq="B")
    dates_b = pd.date_range("2024-03-01", periods=20, freq="B")

    df_a = pd.DataFrame({"close": range(20)}, index=pd.DatetimeIndex(dates_a, name="date"))
    df_b = pd.DataFrame({"close": range(100, 120)}, index=pd.DatetimeIndex(dates_b, name="date"))

    barrier = threading.Barrier(2)
    errors: list[Exception] = []

    def worker(df):
        try:
            barrier.wait(timeout=5)
            storage.upsert(df, "AAPL", "eod_prices", "yahoo")
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=worker, args=(df_a,))
    t2 = threading.Thread(target=worker, args=(df_b,))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    assert not errors
    result = storage.read("AAPL", "eod_prices")
    assert len(result) == 40
    meta = storage.read_meta("AAPL", "eod_prices")
    assert meta is not None
    assert meta.row_count == 40
    assert meta.first_data_date == date(2024, 1, 1)
    assert meta.last_data_date == dates_b[-1].date()


def test_exclude_date_drops_rows(storage, sample_eod_df):
    """exclude_date drops rows with index.date >= exclude_date."""
    # sample_eod_df has 2024-01-02, 03, 04, 05, 08
    storage.upsert(
        sample_eod_df,
        "AAPL",
        "eod_prices",
        "yahoo",
        exclude_date=date(2024, 1, 5),
    )

    result = storage.read("AAPL", "eod_prices")
    assert len(result) == 3
    assert result.index.max().date() == date(2024, 1, 4)

    meta = storage.read_meta("AAPL", "eod_prices")
    assert meta is not None
    assert meta.exclude_date == date(2024, 1, 5)
    assert meta.last_data_date == date(2024, 1, 4)


def test_legacy_adj_close_read_as_adjusted_close_and_upsert_merges(storage):
    """Legacy adj_close column is mapped to adjusted_close on read and upsert."""
    dates1 = pd.date_range("2024-01-02", periods=2, freq="B")
    v1_df = pd.DataFrame(
        {"close": [100.0, 101.0], "adj_close": [99.0, 100.0]},
        index=pd.DatetimeIndex(dates1, name="date"),
    )
    # Write raw Parquet file simulating a v0.1 file with adj_close
    data_path = storage.get_data_path("AAPL", "eod_prices")
    v1_df.to_parquet(data_path, engine="pyarrow")

    read_back = storage.read("AAPL", "eod_prices")
    assert "adjusted_close" in read_back.columns
    assert "adj_close" not in read_back.columns
    assert list(read_back["adjusted_close"]) == [99.0, 100.0]

    # Upsert v0.2 data with adjusted_close -> single adjusted_close column, never both
    dates2 = pd.date_range("2024-01-04", periods=2, freq="B")
    v2_df = pd.DataFrame(
        {"close": [102.0, 103.0], "adjusted_close": [101.0, 102.0]},
        index=pd.DatetimeIndex(dates2, name="date"),
    )
    storage.upsert(v2_df, "AAPL", "eod_prices", "yahoo")

    merged = storage.read("AAPL", "eod_prices")
    assert list(merged.columns) == ["close", "adjusted_close"]
    assert "adj_close" not in merged.columns
    assert len(merged) == 4


def test_v1_sidecar_naive_local_to_utc_and_schema_version(storage, sample_eod_df, monkeypatch):
    """v1 sidecar without schema_version parses as 1 and converts naive local time to UTC."""
    # Force a non-UTC local timezone (America/New_York = UTC-5 in Jan) so local != UTC
    monkeypatch.setenv("TZ", "America/New_York")
    if hasattr(time, "tzset"):
        time.tzset()
    try:
        v1_sidecar = {
            "provider": "yahoo",
            "symbol": "AAPL",
            "data_type": "eod_prices",
            "last_downloaded": "2024-01-15T12:00:00",  # naive local EST (17:00 UTC)
            "last_data_date": "2024-01-08",
            "row_count": 5,
            "file_hash": "sha256:abc",
        }
        meta_path = storage.get_meta_path("AAPL", "eod_prices")
        meta_path.write_text(json.dumps(v1_sidecar), encoding="utf-8")

        meta_v1 = storage.read_meta("AAPL", "eod_prices")
        assert meta_v1 is not None
        assert meta_v1.schema_version == 1
        assert meta_v1.last_downloaded.tzinfo == timezone.utc
        expected_utc = datetime(2024, 1, 15, 12, 0, 0).astimezone().astimezone(timezone.utc)
        assert meta_v1.last_downloaded == expected_utc
        if hasattr(time, "tzset"):
            assert meta_v1.last_downloaded == datetime(2024, 1, 15, 17, 0, 0, tzinfo=timezone.utc)
    finally:
        monkeypatch.delenv("TZ", raising=False)
        if hasattr(time, "tzset"):
            time.tzset()

    # v0.2 writes schema_version == 2 with UTC timestamps and package_version
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    meta_v2 = storage.read_meta("AAPL", "eod_prices")
    assert meta_v2 is not None
    assert meta_v2.schema_version == 2
    assert meta_v2.last_downloaded.tzinfo == timezone.utc
    assert meta_v2.last_checked is not None
    assert meta_v2.last_checked.tzinfo == timezone.utc
    assert meta_v2.first_data_date == date(2024, 1, 2)
    assert meta_v2.last_data_date == date(2024, 1, 8)
    assert meta_v2.package_version == __version__


def test_replace_range_preserves_outside_rows_and_duplicate_timestamps(storage):
    """replace_range replaces rows inside [start, end] and preserves outside rows & duplicates."""
    idx = pd.DatetimeIndex(
        [
            "2024-01-01 08:30:00+00:00",
            "2024-01-05 13:30:00+00:00",
            "2024-01-05 13:30:00+00:00",
            "2024-01-15 10:00:00+00:00",
        ],
        name="datetime_utc",
    )
    initial = pd.DataFrame({"event": ["A", "B1", "B2", "C"]}, index=idx)
    storage.replace_range(initial, "economic_calendar", "economic_calendar", "finnhub")

    # Replace [2024-01-03, 2024-01-10] with two events sharing a timestamp
    new_idx = pd.DatetimeIndex(
        [
            "2024-01-06 14:00:00+00:00",
            "2024-01-06 14:00:00+00:00",
        ],
        name="datetime_utc",
    )
    replacement = pd.DataFrame({"event": ["D1", "D2"]}, index=new_idx)
    storage.replace_range(
        replacement,
        "economic_calendar",
        "economic_calendar",
        "finnhub",
        start=date(2024, 1, 3),
        end=date(2024, 1, 10),
    )

    result = storage.read("economic_calendar", "economic_calendar")
    assert list(result["event"]) == ["A", "D1", "D2", "C"]


def test_touch_checked_updates_meta_only_and_skips_missing(tmp_data_dir, sample_eod_df):
    """touch_checked updates last_checked & fetch window without touching data or creating files."""
    t1 = datetime(2025, 1, 10, 12, 0, tzinfo=timezone.utc)
    t2 = datetime(2025, 1, 10, 18, 0, tzinfo=timezone.utc)
    clock_val = [t1]
    st = DataStorage(tmp_data_dir, StorageFormat.PARQUET, clock=lambda: clock_val[0])

    # Non-existent dataset -> creates nothing (not even subdir)
    st.touch_checked("MISSING", "eod_prices", "yahoo", subdir="nonexistent")
    assert not (tmp_data_dir / "nonexistent").exists()

    # Existing dataset -> updates last_checked without changing data file or last_downloaded
    data_path = st.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    mtime_before = data_path.stat().st_mtime_ns
    meta_before = st.read_meta("AAPL", "eod_prices")
    assert meta_before is not None

    clock_val[0] = t2
    st.touch_checked(
        "AAPL",
        "eod_prices",
        "yahoo",
        fetch_start=date(2024, 1, 9),
        fetch_end=date(2025, 1, 10),
    )

    assert data_path.stat().st_mtime_ns == mtime_before
    meta_after = st.read_meta("AAPL", "eod_prices")
    assert meta_after is not None
    assert meta_after.last_downloaded == t1
    assert meta_after.last_checked == t2
    assert meta_after.fetch_start == date(2024, 1, 9)
    assert meta_after.fetch_end == date(2025, 1, 10)
    assert meta_after.file_hash == meta_before.file_hash


def test_read_consistent_retries_on_hash_mismatch(storage, sample_eod_df):
    """read_consistent returns matching pair cleanly and retries + warns on persistent mismatch."""
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    df, meta = storage.read_consistent("AAPL", "eod_prices")
    assert len(df) == 5
    assert meta is not None

    # Corrupt file_hash in metadata to force mismatch retries
    meta_path = storage.get_meta_path("AAPL", "eod_prices")
    bad_meta = DownloadMetadata(
        **{**meta.model_dump(), "file_hash": "sha256:0000000000000000"}
    )
    meta_path.write_text(json.dumps(bad_meta.model_dump(mode="json"), default=str))

    with patch("finance_downloader.core.storage.time.sleep") as mock_sleep:
        df2, meta2 = storage.read_consistent("AAPL", "eod_prices")
        assert len(df2) == 5
        assert meta2 is not None
        assert mock_sleep.call_count == 3


def test_colon_sanitized_in_filename(storage, sample_eod_df):
    """Colons in CFTC-style symbols are sanitized to underscores."""
    path = storage.write(sample_eod_df, "gpe5-46if:13874A", "positioning", "cftc")
    assert path.name == "gpe5-46if_13874A_positioning.parquet"
    assert storage.exists("gpe5-46if:13874A", "positioning")


def test_stale_tmp_cleaned_on_next_write(storage, sample_eod_df):
    """Stale .<filename>.*.tmp files older than 1 hour are removed on next write."""
    data_path = storage.get_data_path("AAPL", "eod_prices")
    stale = data_path.parent / f".{data_path.name}.deadbeef.tmp"
    fresh = data_path.parent / f".{data_path.name}.cafebabe.tmp"
    stale.write_bytes(b"old")
    fresh.write_bytes(b"new")
    old_time = time.time() - 7200
    os.utime(stale, (old_time, old_time))

    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    assert not stale.exists()
    assert fresh.exists()


def test_lock_timeout_raises_provider_error(storage, sample_eod_df):
    """Acquiring lock timeout raises ProviderError(INTERNAL_ERROR)."""
    from filelock import Timeout

    with patch("finance_downloader.core.storage.FileLock") as mock_lock_cls:
        mock_lock_cls.return_value.__enter__.side_effect = Timeout("locked")
        with pytest.raises(ProviderError) as exc_info:
            storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
        assert exc_info.value.code == ErrorCode.INTERNAL_ERROR


# ── Regression tests: incoming adj_close, unreadable files, CSV DST indexes ──


def _v01_parquet_with_adj_close(storage, symbol: str) -> None:
    idx = pd.DatetimeIndex(["2024-01-02", "2024-01-03"], name="date")
    pd.DataFrame({"close": [1.0, 2.0], "adj_close": [0.9, 1.9]}, index=idx).to_parquet(
        storage.get_data_path(symbol, "eod_prices"), engine="pyarrow"
    )


@pytest.mark.parametrize("method", ["upsert", "replace_range"])
def test_incoming_adj_close_merges_into_single_adjusted_close(storage, method):
    """A v0.1 file plus provider rows still named adj_close give one adjusted_close column."""
    _v01_parquet_with_adj_close(storage, "SPY")
    incoming = pd.DataFrame(
        {"close": [3.0], "adj_close": [2.9]},
        index=pd.DatetimeIndex(["2024-01-04"], name="date"),
    )
    kwargs = {"start": date(2024, 1, 4)} if method == "replace_range" else {}
    getattr(storage, method)(incoming, "SPY", "eod_prices", "eodhd", **kwargs)

    merged = storage.read("SPY", "eod_prices")
    assert list(merged.columns) == ["close", "adjusted_close"]
    assert list(merged["adjusted_close"]) == [0.9, 1.9, 2.9]


def test_unreadable_existing_file_is_not_overwritten(storage):
    """A damaged data file makes merges raise instead of silently replacing the history."""
    history = pd.DataFrame(
        {"close": [float(i) for i in range(100)]},
        index=pd.DatetimeIndex(pd.date_range("2020-01-01", periods=100), name="date"),
    )
    storage.upsert(history, "Y", "eod_prices", "p")
    data_path = storage.get_data_path("Y", "eod_prices")
    damaged = data_path.read_bytes()[:200]
    data_path.write_bytes(damaged)

    with pytest.raises(ProviderError) as exc_info:
        storage.upsert(history.iloc[-1:], "Y", "eod_prices", "p")
    assert exc_info.value.code == ErrorCode.INTERNAL_ERROR
    with pytest.raises(ProviderError):
        storage.replace_range(history.iloc[-5:], "Y", "eod_prices", "p", start=date(2020, 4, 1))
    assert data_path.read_bytes() == damaged
    assert storage.read_meta("Y", "eod_prices").row_count == 100

    # An explicit whole-file replace does not merge, so it may still repair the file.
    storage.write(history, "Y", "eod_prices", "p")
    assert len(storage.read("Y", "eod_prices")) == 100


def _ny_index(timestamps: list[str]) -> pd.DatetimeIndex:
    return pd.DatetimeIndex(timestamps).tz_localize("America/New_York").rename("date")


def test_csv_tz_index_spanning_dst_round_trips_and_merges(csv_storage):
    """CSV files whose UTC offset changes across rows still read back as a DatetimeIndex."""
    stored = pd.DataFrame(
        {"close": [1.0, 2.0, 3.0]},
        index=_ny_index(["2024-03-01 09:30", "2024-03-15 09:30", "2024-04-01 09:30"]),
    )
    csv_storage.upsert(stored, "Z", "eod_prices", "yahoo")

    back = csv_storage.read("Z", "eod_prices")
    assert isinstance(back.index, pd.DatetimeIndex)
    assert list(back.index.date) == [date(2024, 3, 1), date(2024, 3, 15), date(2024, 4, 1)]

    # Windowed replace keeps rows outside the window
    replacement = pd.DataFrame({"close": [9.0]}, index=_ny_index(["2024-03-15 09:30"]))
    csv_storage.replace_range(
        replacement, "Z", "eod_prices", "yahoo", start=date(2024, 3, 10), end=date(2024, 3, 20)
    )
    after_replace = csv_storage.read("Z", "eod_prices")
    assert list(after_replace["close"]) == [1.0, 9.0, 3.0]

    # Upsert with New York timestamps de-duplicates against the stored (UTC) index
    revised = pd.DataFrame(
        {"close": [3.5, 4.0]}, index=_ny_index(["2024-04-01 09:30", "2024-04-02 09:30"])
    )
    csv_storage.upsert(revised, "Z", "eod_prices", "yahoo")
    after_upsert = csv_storage.read("Z", "eod_prices")
    assert isinstance(after_upsert.index, pd.DatetimeIndex)
    assert list(after_upsert["close"]) == [1.0, 9.0, 3.5, 4.0]


def test_csv_text_index_is_left_unparsed(csv_storage):
    """Text indexes that are not offset timestamps are not coerced and emit no warnings."""
    import warnings

    df = pd.DataFrame({"value": [1.0, 2.0]}, index=pd.Index(["10-K", "10-Q"], name="form"))
    csv_storage.write(df, "AAPL", "filings", "sec_edgar")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        back = csv_storage.read("AAPL", "filings")
    assert not caught
    assert not isinstance(back.index, pd.DatetimeIndex)
    assert list(back.index) == ["10-K", "10-Q"]


def _strip_index_tz(storage, symbol, data_type):
    """Make a sidecar look like one written before index_tz existed."""
    meta_path = storage.get_meta_path(symbol, data_type)
    data = json.loads(meta_path.read_text(encoding="utf-8"))
    data.pop("index_tz", None)
    meta_path.write_text(json.dumps(data), encoding="utf-8")


@pytest.mark.parametrize(
    ("tz_name", "timestamps", "expected_tz"),
    [
        # Offsets change across the DST switch: parsed as UTC.
        ("Europe/Berlin", ["2024-03-28 00:00", "2024-04-02 00:00"], "UTC"),
        # A single shared offset: parsed as that fixed offset.
        ("America/New_York", ["2024-01-02 00:00", "2024-01-03 00:00"], "UTC-05:00"),
    ],
)
def test_csv_offset_index_without_recorded_tz_reads_without_warnings(
    csv_storage, tz_name, timestamps, expected_tz
):
    """Sidecars with no index_tz still parse offset indexes, warning-free on pandas 2 and 3."""
    import warnings

    idx = pd.DatetimeIndex(timestamps).tz_localize(tz_name).rename("date")
    csv_storage.upsert(pd.DataFrame({"close": [1.0, 2.0]}, index=idx), "OLD", "eod_prices", "p")
    _strip_index_tz(csv_storage, "OLD", "eod_prices")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        back = csv_storage.read("OLD", "eod_prices")
    assert not caught
    assert isinstance(back.index, pd.DatetimeIndex)
    assert str(back.index.tz) == expected_tz
    assert list(back.index) == list(idx)


@pytest.mark.parametrize(
    ("tz_name", "timestamps", "expected_dates"),
    [
        (
            "Europe/London",
            ["2024-03-28 00:00", "2024-04-02 00:00"],
            [date(2024, 3, 28), date(2024, 4, 2)],
        ),
        (
            "Europe/Berlin",
            ["2024-03-28 00:00", "2024-04-02 00:00"],
            [date(2024, 3, 28), date(2024, 4, 2)],
        ),
        (
            "Australia/Sydney",
            ["2024-04-05 00:00", "2024-04-08 00:00"],
            [date(2024, 4, 5), date(2024, 4, 8)],
        ),
    ],
)
def test_csv_positive_utc_yfinance_dst_preserves_local_dates(
    csv_storage, tz_name, timestamps, expected_dates
):
    """Non-US yfinance midnight timestamps spanning DST keep exact local dates in CSV."""
    idx = pd.DatetimeIndex(timestamps).tz_localize(tz_name).rename("date")
    df = pd.DataFrame({"close": [100.0, 101.0]}, index=idx)
    csv_storage.upsert(df, "NONUS", "eod_prices", "yahoo")

    meta = csv_storage.read_meta("NONUS", "eod_prices")
    assert meta is not None
    assert meta.index_tz == tz_name
    assert meta.last_data_date == expected_dates[-1]

    back = csv_storage.read("NONUS", "eod_prices")
    assert isinstance(back.index, pd.DatetimeIndex)
    assert str(back.index.tz) == tz_name
    assert list(back.index.date) == expected_dates

    back_consistent, _ = csv_storage.read_consistent("NONUS", "eod_prices")
    assert list(back_consistent.index.date) == expected_dates


def test_csv_positive_utc_winter_then_summer_upsert_preserves_dates(csv_storage):
    """Writing winter-only Europe/Berlin rows then upserting summer rows keeps exact dates."""
    winter = pd.DataFrame(
        {"close": [150.0]},
        index=pd.DatetimeIndex(["2024-03-28 00:00"]).tz_localize("Europe/Berlin").rename("date"),
    )
    csv_storage.upsert(winter, "SAP.DE", "eod_prices", "yahoo")

    summer = pd.DataFrame(
        {"close": [155.0]},
        index=pd.DatetimeIndex(["2024-04-02 00:00"]).tz_localize("Europe/Berlin").rename("date"),
    )
    csv_storage.upsert(summer, "SAP.DE", "eod_prices", "yahoo")

    merged = csv_storage.read("SAP.DE", "eod_prices")
    assert list(merged.index.date) == [date(2024, 3, 28), date(2024, 4, 2)]
    assert list(merged["close"]) == [150.0, 155.0]
    meta = csv_storage.read_meta("SAP.DE", "eod_prices")
    assert meta is not None
    assert meta.last_data_date == date(2024, 4, 2)


def test_direct_replace_range_clips_incoming_rows_outside_window(storage):
    """Direct replace_range callers cannot create duplicates from out-of-window rows."""
    four_days = pd.DatetimeIndex(
        ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"], name="date"
    )
    storage.write(pd.DataFrame({"close": [1.0, 2.0, 3.0, 4.0]}, index=four_days), "A", "eod", "p")

    incoming = pd.DataFrame({"close": [9.0, 9.0, 9.0, 9.0]}, index=four_days)
    storage.replace_range(
        incoming, "A", "eod", "p", start=date(2024, 1, 3), end=date(2024, 1, 4)
    )

    stored = storage.read("A", "eod")
    assert not stored.index.duplicated().any()
    assert list(stored["close"]) == [1.0, 9.0, 9.0, 4.0]


def test_csv_files_are_opened_with_explicit_utf8(csv_storage, monkeypatch):
    """Text-mode opens in storage name an encoding, so Windows locales cannot change it."""
    import builtins

    import finance_downloader.core.storage as storage_module

    text_opens: list[dict] = []
    real_open = builtins.open

    def recording_open(file, mode="r", *args, **kwargs):
        if "b" not in mode:
            text_opens.append({"file": str(file), "encoding": kwargs.get("encoding")})
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(storage_module, "open", recording_open, raising=False)
    df = pd.DataFrame(
        {"name": ["Société Générale", "Nestlé"]},
        index=pd.DatetimeIndex(["2024-01-02", "2024-01-03"], name="date"),
    )
    csv_storage.write(df, "EU", "filings", "sec_edgar")
    assert text_opens
    assert all(o["encoding"] == "utf-8" for o in text_opens)
    data_path = csv_storage.get_data_path("EU", "filings")
    assert "Société Générale" in data_path.read_bytes().decode("utf-8")


def test_window_mask_bounds_and_non_datetime_index():
    idx = pd.DatetimeIndex(["2024-01-01", "2024-01-05", "2024-01-10"], name="date")
    df = pd.DataFrame({"v": [1, 2, 3]}, index=idx)
    assert list(window_mask(df, date(2024, 1, 5), None)) == [False, True, True]
    assert list(window_mask(df, None, date(2024, 1, 5))) == [True, True, False]
    assert list(window_mask(df, date(2024, 1, 2), date(2024, 1, 9))) == [False, True, False]
    text_index = pd.DataFrame({"v": [1, 2]}, index=pd.Index(["a", "b"]))
    assert list(window_mask(text_index, date(2024, 1, 2), None)) == [True, True]


def test_metadata_hash_matches_shared_hash_format(storage, sample_eod_df):
    storage.write(sample_eod_df, "AAPL", "eod_prices", "yahoo")
    meta = storage.read_meta("AAPL", "eod_prices")
    data = storage.get_data_path("AAPL", "eod_prices").read_bytes()
    assert meta.file_hash == sha256_hash([data])
    assert meta.schema_version == CURRENT_SCHEMA_VERSION
