"""Typed Python read/sync facade (`DataClient`) and immutable dataset snapshots."""

from __future__ import annotations

import io
import json
import os
import re
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Literal, get_args

import pandas as pd
from loguru import logger
from pydantic import BaseModel, field_validator

from finance_downloader import __version__
from finance_downloader.config import load_config
from finance_downloader.core.base_provider import (
    CALENDAR_SYMBOL,
    BaseProvider,
    empty_calendar_frame,
    empty_quotes_frame,
)
from finance_downloader.core.models import (
    AppConfig,
    DataType,
    DownloadJob,
    DownloadMetadata,
    ErrorCode,
    RefreshMode,
    sha256_hash,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.core.storage import DataStorage, fsync_dir, open_synced, window_mask
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.clock import Clock, now_utc, system_clock, to_utc
from finance_downloader.utils.http import redact

RefreshPolicy = Literal["if_stale", "never", "always"]

_SNAPSHOT_KEY_RE = re.compile(r"[A-Za-z0-9._-]+")


@dataclass(frozen=True)
class SeriesFrame:
    """Typed container returned by DataClient.get_series and load_snapshot."""

    provider: str
    symbol: str
    data_type: DataType
    df: pd.DataFrame
    fetched_at: datetime | None
    checked_at: datetime | None
    last_data_date: date | None
    source_file_hash: str | None
    from_cache: bool
    error_code: ErrorCode | None = None
    error: str | None = None


@dataclass(frozen=True)
class QuoteFrame:
    """Typed container returned by DataClient.get_quotes."""

    provider: str
    df: pd.DataFrame
    requested_at: datetime
    errors: dict[str, ErrorCode]


class _SnapshotMetadata(BaseModel):
    """Sidecar schema for immutable Parquet snapshots."""

    schema_version: int = 1
    key: str
    provider: str
    symbol: str
    data_type: DataType
    fetched_at: datetime | None = None
    checked_at: datetime | None = None
    last_data_date: date | None = None
    source_file_hash: str | None = None
    snapshot_file_hash: str
    row_count: int
    slice_start: str | None = None
    slice_end: str | None = None
    from_cache: bool
    error_code: ErrorCode | None = None
    created_at: datetime
    package_version: str | None = None

    @field_validator("fetched_at", "checked_at", "created_at", mode="after")
    @classmethod
    def _ensure_utc(cls, value: datetime | None) -> datetime | None:
        return None if value is None else to_utc(value)


def _validate_snapshot_key(key: str) -> None:
    if not isinstance(key, str) or not _SNAPSHOT_KEY_RE.fullmatch(key) or key in (".", ".."):
        raise ValueError(
            f"Invalid snapshot key {key!r}: must match ^[A-Za-z0-9._-]+$ and not be '.' or '..'"
        )


def _as_date(value: date | datetime | None, name: str) -> date | None:
    """Accept date, datetime or pd.Timestamp for date-valued arguments."""
    if value is None:
        return None
    if value is pd.NaT:
        raise ValueError(f"{name} must not be NaT")
    # datetime (and pd.Timestamp) subclass date, so check it first.
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    raise TypeError(f"{name} must be a date or datetime, got {type(value).__name__}")


def _normalize_and_slice(
    df: pd.DataFrame,
    data_type: DataType,
    start: date | None,
    end: date | None,
) -> pd.DataFrame:
    """Normalize index per §1.2 and apply inclusive [start, end] slicing, returning a copy."""
    if df.empty:
        return empty_calendar_frame() if data_type == DataType.ECONOMIC_CALENDAR else df.copy()

    out = df.copy()
    if isinstance(out.index, pd.DatetimeIndex):
        if data_type == DataType.ECONOMIC_CALENDAR:
            if out.index.tz is None:
                out.index = out.index.tz_localize(timezone.utc)
            else:
                out.index = out.index.tz_convert(timezone.utc)
            out.index.name = "datetime_utc"
        else:
            if out.index.tz is not None:
                # Drop tz without converting to UTC so local trading dates are preserved.
                out.index = out.index.tz_localize(None)
            out.index.name = "date"
        out = out.sort_index(kind="mergesort")
        if start is not None or end is not None:
            out = out[window_mask(out, start, end)].copy()
    return out


def _filter_calendar_countries(
    df: pd.DataFrame, countries: list[str] | None
) -> pd.DataFrame:
    if countries is None or df.empty or "country" not in df.columns:
        return df
    allowed = {c.strip().upper() for c in countries}
    mask = df["country"].fillna("").astype(str).str.strip().str.upper().isin(allowed)
    return df[mask].copy()


def _is_stale(
    df: pd.DataFrame,
    meta: DownloadMetadata | None,
    *,
    now: datetime,
    end: date | None,
    stale_before: date | None,
    max_age: timedelta,
    recheck_interval: timedelta,
) -> bool:
    """Evaluate §1.3 staleness rules for refresh='if_stale'."""
    if meta is None or df.empty:
        return True

    if end is not None and meta.last_data_date is not None and meta.last_data_date >= end:
        return False

    checked = meta.last_checked or meta.last_downloaded

    if stale_before is not None:
        if meta.last_data_date is not None and meta.last_data_date >= stale_before:
            return False
        return checked < now - recheck_interval

    return checked < now - max_age


def _is_calendar_stale(
    df: pd.DataFrame,
    meta: DownloadMetadata | None,
    *,
    now: datetime,
    start: date,
    end: date,
    max_age: timedelta,
) -> bool:
    """Evaluate §2.3 staleness rules for DataClient.get_calendar."""
    if meta is None or df.empty:
        return True
    if meta.fetch_start is None or meta.fetch_end is None:
        return True
    if meta.fetch_start > start or meta.fetch_end < end:
        return True
    checked = meta.last_checked or meta.last_downloaded
    return checked < now - max_age


def _slice_bounds(df: pd.DataFrame, data_type: DataType) -> tuple[str | None, str | None]:
    if df.empty or not isinstance(df.index, pd.DatetimeIndex):
        return None, None
    first = df.index.min()
    last = df.index.max()
    if data_type == DataType.ECONOMIC_CALENDAR or df.index.tz is not None:
        return first.isoformat(), last.isoformat()
    return first.date().isoformat(), last.date().isoformat()


def _write_temp_file(path: Path, data: bytes) -> None:
    with open_synced(path, "wb") as f:
        f.write(data)


class DataClient:
    """Typed, thread-safe access layer over local storage and lazy providers."""

    def __init__(
        self,
        config: AppConfig,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = config
        self._clock: Clock = clock if clock is not None else system_clock
        self._registry = ProviderRegistry()
        self._registry.discover_providers()
        self._storage = DataStorage(
            config.output_dir,
            config.storage_format,
            clock=self._clock,
        )
        self._provider_lock = threading.Lock()
        self._dataset_locks_guard = threading.Lock()
        self._dataset_locks: dict[str, threading.Lock] = {}

    @classmethod
    def from_config(
        cls,
        path: str | Path,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> DataClient:
        """Construct a DataClient from a JSON config file (also loads .env)."""
        return cls(load_config(path), clock=clock)

    def _validate_provider_and_type(
        self, provider: str, data_type: DataType
    ) -> type[BaseProvider]:
        provider_cls = self._registry.get_provider_class(provider)
        if data_type not in provider_cls.supported_data_types:
            raise ValueError(
                f"Provider '{provider}' does not support data type '{data_type.value}'"
            )
        return provider_cls

    def _get_or_create_provider(self, provider: str) -> BaseProvider:
        with self._provider_lock:
            return self._registry.get_provider(provider, self.config.providers.get(provider))

    def _get_dataset_lock(self, subdir: str, symbol: str, data_type: DataType) -> threading.Lock:
        # Keyed by the resolved storage path ({subdir}/{sanitized_symbol}_{data_type}),
        # not by provider, so any two calls targeting the same files share one lock.
        # Case-folded because case-insensitive filesystems map "aapl" and "AAPL" to one file.
        key = str(self._storage.get_data_path(symbol, data_type.value, subdir).resolve()).casefold()
        with self._dataset_locks_guard:
            lock = self._dataset_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._dataset_locks[key] = lock
            return lock

    def _resolve_dataset(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        *,
        subdir: str | None = None,
    ) -> tuple[str, DownloadJob | None]:
        matches = [
            job
            for job in self.config.jobs
            if job.provider == provider
            and job.data_type == data_type
            and symbol in job.symbols
        ]
        if subdir is not None:
            # An explicit subdir only borrows settings from a job writing to that subdir.
            matches = [j for j in matches if j.output_subdir == subdir]
        if len(matches) > 1:
            names = ", ".join(j.name for j in matches)
            hint = (
                "Pass subdir= to disambiguate."
                if subdir is None
                else "Jobs must not share provider, symbol, data type and output_subdir."
            )
            raise ValueError(
                f"Ambiguous config for ({provider}, {symbol}, {data_type.value}"
                + (f", subdir={subdir!r}" if subdir is not None else "")
                + f"): matched jobs [{names}]. {hint}"
            )
        if matches:
            resolved = matches[0]
            return resolved.output_subdir, resolved
        return (subdir if subdir is not None else ""), None

    def _build_sync_job(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        effective_subdir: str,
        resolved_job: DownloadJob | None,
        *,
        refresh_mode: RefreshMode | None = None,
        overlap_days: int | None = None,
    ) -> DownloadJob:
        if resolved_job is not None:
            updates: dict = {
                "symbols": [symbol],
                "output_subdir": effective_subdir,
            }
            if refresh_mode is not None:
                updates["refresh_mode"] = refresh_mode
            if overlap_days is not None:
                updates["overlap_days"] = overlap_days
            # model_copy(update=...) skips validation; rebuild so overrides are checked.
            return DownloadJob.model_validate({**resolved_job.model_dump(), **updates})

        kwargs: dict = {
            "name": f"client:{provider}:{symbol}",
            "provider": provider,
            "data_type": data_type,
            "symbols": [symbol],
            "output_subdir": effective_subdir,
            "refresh_mode": refresh_mode,
        }
        if overlap_days is not None:
            kwargs["overlap_days"] = overlap_days
        return DownloadJob(**kwargs)

    def _build_calendar_sync_job(
        self,
        provider: str,
        effective_subdir: str,
        resolved_job: DownloadJob | None,
        *,
        start: date,
        end: date,
    ) -> DownloadJob:
        updates: dict = {
            "symbols": [CALENDAR_SYMBOL],
            "output_subdir": effective_subdir,
            "refresh_mode": RefreshMode.FULL,
            "start_date": start,
            "end_date": end,
            "lookback_days": None,
            "lookahead_days": None,
        }
        if resolved_job is not None:
            return DownloadJob.model_validate({**resolved_job.model_dump(), **updates})
        return DownloadJob(
            name=f"client:{provider}:{CALENDAR_SYMBOL}",
            provider=provider,
            data_type=DataType.ECONOMIC_CALENDAR,
            **updates,
        )

    def _make_series_frame(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        df: pd.DataFrame,
        meta: DownloadMetadata | None,
        *,
        start: date | None,
        end: date | None,
        from_cache: bool,
        error_code: ErrorCode | None = None,
        error: str | None = None,
        countries: list[str] | None = None,
    ) -> SeriesFrame:
        sliced = _normalize_and_slice(df, data_type, start, end)
        if countries is not None:
            sliced = _filter_calendar_countries(sliced, countries)
        return SeriesFrame(
            provider=provider,
            symbol=symbol,
            data_type=data_type,
            df=sliced,
            fetched_at=meta.last_downloaded if meta is not None else None,
            checked_at=meta.last_checked if meta is not None else None,
            last_data_date=meta.last_data_date if meta is not None else None,
            source_file_hash=(meta.file_hash or None) if meta is not None else None,
            from_cache=from_cache,
            error_code=error_code,
            error=error,
        )

    def _read_dataset(
        self, provider: str, symbol: str, data_type: DataType, subdir: str
    ) -> tuple[pd.DataFrame, DownloadMetadata | None, str | None]:
        """Read the stored dataset, never returning data stored for another provider or symbol.

        Symbol sanitization maps e.g. "AAPL.US" and "AAPL_US" to the same file, so the
        metadata's provider and symbol must both match the request. Symbols are compared
        ignoring case, since case-insensitive filesystems map "aapl" and "AAPL" to one file.

        Returns (df, meta, conflict) where conflict describes the stored owner, if it differs.
        """
        df, meta = self._storage.read_consistent(symbol, data_type.value, subdir)
        if meta is not None and (
            meta.provider != provider or meta.symbol.casefold() != symbol.casefold()
        ):
            return pd.DataFrame(), None, f"provider '{meta.provider}', symbol '{meta.symbol}'"
        return df, meta, None

    def _error_frame(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        error_code: ErrorCode,
        error: str,
    ) -> SeriesFrame:
        empty = (
            empty_calendar_frame()
            if data_type == DataType.ECONOMIC_CALENDAR
            else pd.DataFrame()
        )
        return SeriesFrame(
            provider=provider,
            symbol=symbol,
            data_type=data_type,
            df=empty,
            fetched_at=None,
            checked_at=None,
            last_data_date=None,
            source_file_hash=None,
            from_cache=True,
            error_code=error_code,
            error=error,
        )

    def get_series(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        *,
        start: date | None = None,
        end: date | None = None,
        subdir: str | None = None,
        refresh: RefreshPolicy = "if_stale",
        refresh_mode: RefreshMode | None = None,
        overlap_days: int | None = None,
        stale_before: date | None = None,
        max_age: timedelta = timedelta(hours=24),
        recheck_interval: timedelta = timedelta(hours=6),
        exclude_date: date | None = None,
    ) -> SeriesFrame:
        """Read a historical time series, syncing from the provider if needed."""
        valid_refresh = get_args(RefreshPolicy)
        if refresh not in valid_refresh:
            raise ValueError(f"Invalid refresh={refresh!r}: expected one of {valid_refresh}")
        if data_type == DataType.REALTIME_QUOTE:
            raise ValueError(
                "DataType.REALTIME_QUOTE is not supported by get_series(); use get_quotes()"
            )
        start = _as_date(start, "start")
        end = _as_date(end, "end")
        stale_before = _as_date(stale_before, "stale_before")
        exclude_date = _as_date(exclude_date, "exclude_date")
        self._validate_provider_and_type(provider, data_type)
        effective_subdir, resolved_job = self._resolve_dataset(
            provider, symbol, data_type, subdir=subdir
        )
        # Built up front so invalid overrides raise even when no sync is needed.
        sync_job = self._build_sync_job(
            provider,
            symbol,
            data_type,
            effective_subdir,
            resolved_job,
            refresh_mode=refresh_mode,
            overlap_days=overlap_days,
        )
        location = f"{effective_subdir or '.'}/{symbol}_{data_type.value}"

        if refresh == "never":
            df, meta, conflict = self._read_dataset(provider, symbol, data_type, effective_subdir)
            if meta is None or df.empty:
                detail = f" (stored data belongs to {conflict})" if conflict else ""
                return self._error_frame(
                    provider,
                    symbol,
                    data_type,
                    ErrorCode.NOT_CACHED,
                    f"Dataset not cached locally: {provider}/{symbol}/{data_type.value}{detail}",
                )
            return self._make_series_frame(
                provider, symbol, data_type, df, meta, start=start, end=end, from_cache=True
            )

        with self._get_dataset_lock(effective_subdir, symbol, data_type):
            df, meta, conflict = self._read_dataset(provider, symbol, data_type, effective_subdir)
            if conflict is not None:
                # Syncing would merge this request's rows into another dataset's file.
                return self._error_frame(
                    provider,
                    symbol,
                    data_type,
                    ErrorCode.INTERNAL_ERROR,
                    f"Stored dataset {location} belongs to {conflict}, not provider "
                    f"'{provider}', symbol '{symbol}'; pass a different subdir= to keep them apart",
                )
            now = now_utc(self._clock)

            needs_sync = refresh == "always" or _is_stale(
                df,
                meta,
                now=now,
                end=end,
                stale_before=stale_before,
                max_age=max_age,
                recheck_interval=recheck_interval,
            )

            if not needs_sync:
                return self._make_series_frame(
                    provider, symbol, data_type, df, meta, start=start, end=end, from_cache=True
                )

            # Instantiate the provider under the client lock so the runner reuses it.
            try:
                self._get_or_create_provider(provider)
            except Exception as exc:
                return self._make_series_frame(
                    provider,
                    symbol,
                    data_type,
                    df,
                    meta,
                    start=start,
                    end=end,
                    from_cache=True,
                    error_code=ErrorCode.INTERNAL_ERROR,
                    error=redact(f"Could not create provider '{provider}': {exc}"),
                )

            runner = DownloadRunner(self.config, self._registry, clock=self._clock)
            job_result = runner.run_job(sync_job, exclude_date=exclude_date)
            dl_res = job_result.results[0]

            df_after, meta_after, _ = self._read_dataset(
                provider, symbol, data_type, effective_subdir
            )
            return self._make_series_frame(
                provider,
                symbol,
                data_type,
                df_after,
                meta_after,
                start=start,
                end=end,
                from_cache=not dl_res.success,
                error_code=None if dl_res.success else dl_res.error_code,
                error=None if dl_res.success else dl_res.error,
            )

    def get_calendar(
        self,
        provider: str,
        start: date,
        end: date,
        *,
        countries: list[str] | None = None,
        refresh: RefreshPolicy = "if_stale",
        max_age: timedelta = timedelta(hours=6),
        subdir: str | None = None,
    ) -> SeriesFrame:
        """Read economic calendar events for [start, end], syncing from the provider if needed."""
        valid_refresh = get_args(RefreshPolicy)
        if refresh not in valid_refresh:
            raise ValueError(f"Invalid refresh={refresh!r}: expected one of {valid_refresh}")
        start_date = _as_date(start, "start")
        end_date = _as_date(end, "end")
        if start_date is None:
            raise TypeError("start must be a date or datetime, got NoneType")
        if end_date is None:
            raise TypeError("end must be a date or datetime, got NoneType")
        if start_date > end_date:
            raise ValueError(f"start ({start_date}) must be <= end ({end_date})")

        data_type = DataType.ECONOMIC_CALENDAR
        symbol = CALENDAR_SYMBOL
        self._validate_provider_and_type(provider, data_type)
        effective_subdir, resolved_job = self._resolve_dataset(
            provider, symbol, data_type, subdir=subdir
        )
        sync_job = self._build_calendar_sync_job(
            provider, effective_subdir, resolved_job, start=start_date, end=end_date
        )
        location = f"{effective_subdir or '.'}/{symbol}_{data_type.value}"

        if refresh == "never":
            df, meta, conflict = self._read_dataset(provider, symbol, data_type, effective_subdir)
            if meta is None or df.empty:
                detail = f" (stored data belongs to {conflict})" if conflict else ""
                return self._error_frame(
                    provider,
                    symbol,
                    data_type,
                    ErrorCode.NOT_CACHED,
                    f"Dataset not cached locally: {provider}/{symbol}/{data_type.value}{detail}",
                )
            return self._make_series_frame(
                provider,
                symbol,
                data_type,
                df,
                meta,
                start=start_date,
                end=end_date,
                from_cache=True,
                countries=countries,
            )

        with self._get_dataset_lock(effective_subdir, symbol, data_type):
            df, meta, conflict = self._read_dataset(provider, symbol, data_type, effective_subdir)
            if conflict is not None:
                return self._error_frame(
                    provider,
                    symbol,
                    data_type,
                    ErrorCode.INTERNAL_ERROR,
                    f"Stored dataset {location} belongs to {conflict}, not provider "
                    f"'{provider}', symbol '{symbol}'; pass a different subdir= to keep them apart",
                )
            now = now_utc(self._clock)
            needs_sync = refresh == "always" or _is_calendar_stale(
                df, meta, now=now, start=start_date, end=end_date, max_age=max_age
            )
            if not needs_sync:
                return self._make_series_frame(
                    provider,
                    symbol,
                    data_type,
                    df,
                    meta,
                    start=start_date,
                    end=end_date,
                    from_cache=True,
                    countries=countries,
                )

            try:
                self._get_or_create_provider(provider)
            except Exception as exc:
                return self._make_series_frame(
                    provider,
                    symbol,
                    data_type,
                    df,
                    meta,
                    start=start_date,
                    end=end_date,
                    from_cache=True,
                    error_code=ErrorCode.INTERNAL_ERROR,
                    error=redact(f"Could not create provider '{provider}': {exc}"),
                    countries=countries,
                )

            runner = DownloadRunner(self.config, self._registry, clock=self._clock)
            job_result = runner.run_job(sync_job)
            dl_res = job_result.results[0]

            df_after, meta_after, _ = self._read_dataset(
                provider, symbol, data_type, effective_subdir
            )
            return self._make_series_frame(
                provider,
                symbol,
                data_type,
                df_after,
                meta_after,
                start=start_date,
                end=end_date,
                from_cache=not dl_res.success,
                error_code=None if dl_res.success else dl_res.error_code,
                error=None if dl_res.success else dl_res.error,
                countries=countries,
            )

    def snapshot_to(
        self,
        frame: SeriesFrame,
        target_dir: str | Path,
        key: str,
    ) -> tuple[Path, Path]:
        """Write an immutable Parquet snapshot and metadata sidecar for an in-memory SeriesFrame."""
        _validate_snapshot_key(key)
        out_dir = Path(target_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        parquet_path = out_dir / f"{key}.parquet"
        meta_path = out_dir / f"{key}.meta.json"
        if parquet_path.exists() or meta_path.exists():
            raise FileExistsError(
                f"Snapshot '{key}' already exists in {out_dir}"
            )

        token = uuid.uuid4().hex
        parquet_tmp = out_dir / f".{key}.parquet.{token}.tmp"
        meta_tmp = out_dir / f".{key}.meta.json.{token}.tmp"

        try:
            buf = io.BytesIO()
            frame.df.to_parquet(buf, compression="snappy", index=True, engine="pyarrow")
            parquet_bytes = buf.getvalue()
            _write_temp_file(parquet_tmp, parquet_bytes)

            snapshot_hash = sha256_hash([parquet_bytes])
            slice_start, slice_end = _slice_bounds(frame.df, frame.data_type)
            meta = _SnapshotMetadata(
                schema_version=1,
                key=key,
                provider=frame.provider,
                symbol=frame.symbol,
                data_type=frame.data_type,
                fetched_at=frame.fetched_at,
                checked_at=frame.checked_at,
                last_data_date=frame.last_data_date,
                source_file_hash=frame.source_file_hash,
                snapshot_file_hash=snapshot_hash,
                row_count=len(frame.df),
                slice_start=slice_start,
                slice_end=slice_end,
                from_cache=frame.from_cache,
                error_code=frame.error_code,
                created_at=now_utc(self._clock),
                package_version=__version__,
            )
            meta_bytes = json.dumps(meta.model_dump(mode="json"), indent=2).encode("utf-8")
            _write_temp_file(meta_tmp, meta_bytes)

            os.link(parquet_tmp, parquet_path)
            try:
                os.link(meta_tmp, meta_path)
            except BaseException:
                parquet_path.unlink(missing_ok=True)
                raise

            fsync_dir(out_dir)
        finally:
            parquet_tmp.unlink(missing_ok=True)
            meta_tmp.unlink(missing_ok=True)

        return parquet_path, meta_path

    def load_snapshot(self, target_dir: str | Path, key: str) -> SeriesFrame:
        """Load and hash-verify an immutable snapshot created by snapshot_to()."""
        _validate_snapshot_key(key)
        out_dir = Path(target_dir)
        parquet_path = out_dir / f"{key}.parquet"
        meta_path = out_dir / f"{key}.meta.json"

        with open(meta_path, encoding="utf-8") as f:
            meta = _SnapshotMetadata(**json.load(f))

        raw = parquet_path.read_bytes()
        actual_hash = sha256_hash([raw])
        if actual_hash != meta.snapshot_file_hash:
            raise ValueError(
                f"Snapshot '{key}' hash mismatch: expected {meta.snapshot_file_hash}, "
                f"got {actual_hash}"
            )

        df = pd.read_parquet(io.BytesIO(raw), engine="pyarrow")
        return SeriesFrame(
            provider=meta.provider,
            symbol=meta.symbol,
            data_type=meta.data_type,
            df=df.copy(),
            fetched_at=meta.fetched_at,
            checked_at=meta.checked_at,
            last_data_date=meta.last_data_date,
            source_file_hash=meta.source_file_hash,
            from_cache=True,
            error_code=meta.error_code,
            error=None,
        )

    def get_quotes(self, provider: str, symbols: list[str]) -> QuoteFrame:
        """Fetch live/delayed quotes directly from a provider supporting REALTIME_QUOTE."""
        self._validate_provider_and_type(provider, DataType.REALTIME_QUOTE)
        requested_at = now_utc(self._clock)

        def failed(code: ErrorCode) -> QuoteFrame:
            return QuoteFrame(
                provider=provider,
                df=empty_quotes_frame(),
                requested_at=requested_at,
                errors={sym: code for sym in symbols},
            )

        try:
            prov = self._get_or_create_provider(provider)
        except Exception as exc:
            logger.error(redact(f"Could not create provider '{provider}': {exc}"))
            return failed(ErrorCode.INTERNAL_ERROR)
        if not prov.is_available():
            return failed(ErrorCode.PROVIDER_AUTH)
        df, errors = prov.get_quotes(symbols)
        return QuoteFrame(
            provider=provider,
            df=df.copy(),
            requested_at=requested_at,
            errors=errors,
        )
