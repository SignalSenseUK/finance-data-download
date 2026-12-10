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
from typing import Literal

import pandas as pd
from pydantic import BaseModel, field_validator

from finance_downloader import __version__
from finance_downloader.config import load_config
from finance_downloader.core.base_provider import BaseProvider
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
from finance_downloader.core.storage import DataStorage, _fsync_dir, window_mask
from finance_downloader.providers.eodhd import _empty_quotes_frame
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.clock import Clock, now_utc, system_clock

_SNAPSHOT_KEY_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_VALID_REFRESH_MODES = ("if_stale", "never", "always")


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
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


def _validate_snapshot_key(key: str) -> None:
    if not isinstance(key, str) or not _SNAPSHOT_KEY_RE.match(key) or key in (".", ".."):
        raise ValueError(
            f"Invalid snapshot key {key!r}: must match ^[A-Za-z0-9._-]+$ and not be '.' or '..'"
        )


def _normalize_and_slice(
    df: pd.DataFrame,
    data_type: DataType,
    start: date | None,
    end: date | None,
) -> pd.DataFrame:
    """Normalize index per §1.2 and apply inclusive [start, end] slicing, returning a copy."""
    if df.empty:
        return df.copy()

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
        out = out.sort_index()
        if start is not None or end is not None:
            out = out[window_mask(out, start, end)].copy()
    return out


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


def _slice_bounds(df: pd.DataFrame, data_type: DataType) -> tuple[str | None, str | None]:
    if df.empty or not isinstance(df.index, pd.DatetimeIndex):
        return None, None
    first = df.index.min()
    last = df.index.max()
    if data_type == DataType.ECONOMIC_CALENDAR or df.index.tz is not None:
        return first.isoformat(), last.isoformat()
    return first.date().isoformat(), last.date().isoformat()


def _write_temp_file(path: Path, data: bytes) -> None:
    with open(path, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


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
        self._dataset_locks: dict[tuple[str, str, str, DataType], threading.Lock] = {}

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

    def _get_dataset_lock(
        self, provider: str, subdir: str, symbol: str, data_type: DataType
    ) -> threading.Lock:
        key = (provider, subdir, symbol, data_type)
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
        if len(matches) > 1:
            if subdir is None:
                names = ", ".join(j.name for j in matches)
                raise ValueError(
                    f"Ambiguous config for ({provider}, {symbol}, {data_type.value}): "
                    f"matched jobs [{names}]. Pass subdir= to disambiguate."
                )
            subdir_matches = [j for j in matches if j.output_subdir == subdir]
            resolved = subdir_matches[0] if len(subdir_matches) == 1 else None
            return subdir, resolved
        if len(matches) == 1:
            resolved = matches[0]
            return (subdir if subdir is not None else resolved.output_subdir), resolved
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
            return resolved_job.model_copy(update=updates)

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
    ) -> SeriesFrame:
        sliced = _normalize_and_slice(df, data_type, start, end)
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

    def get_series(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        *,
        start: date | None = None,
        end: date | None = None,
        subdir: str | None = None,
        refresh: Literal["if_stale", "never", "always"] = "if_stale",
        refresh_mode: RefreshMode | None = None,
        overlap_days: int | None = None,
        stale_before: date | None = None,
        max_age: timedelta = timedelta(hours=24),
        recheck_interval: timedelta = timedelta(hours=6),
        exclude_date: date | None = None,
    ) -> SeriesFrame:
        """Read a historical time series, syncing from the provider if needed."""
        if refresh not in _VALID_REFRESH_MODES:
            raise ValueError(
                f"Invalid refresh={refresh!r}: expected one of {_VALID_REFRESH_MODES}"
            )
        if data_type == DataType.REALTIME_QUOTE:
            raise ValueError(
                "DataType.REALTIME_QUOTE is not supported by get_series(); use get_quotes()"
            )
        self._validate_provider_and_type(provider, data_type)
        effective_subdir, resolved_job = self._resolve_dataset(
            provider, symbol, data_type, subdir=subdir
        )

        if refresh == "never":
            df, meta = self._storage.read_consistent(symbol, data_type.value, effective_subdir)
            if meta is None and df.empty:
                return SeriesFrame(
                    provider=provider,
                    symbol=symbol,
                    data_type=data_type,
                    df=pd.DataFrame(),
                    fetched_at=None,
                    checked_at=None,
                    last_data_date=None,
                    source_file_hash=None,
                    from_cache=True,
                    error_code=ErrorCode.NOT_CACHED,
                    error=f"Dataset not cached locally: {provider}/{symbol}/{data_type.value}",
                )
            return self._make_series_frame(
                provider,
                symbol,
                data_type,
                df,
                meta,
                start=start,
                end=end,
                from_cache=True,
            )

        dataset_lock = self._get_dataset_lock(provider, effective_subdir, symbol, data_type)
        with dataset_lock:
            df, meta = self._storage.read_consistent(symbol, data_type.value, effective_subdir)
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
                    provider,
                    symbol,
                    data_type,
                    df,
                    meta,
                    start=start,
                    end=end,
                    from_cache=True,
                )

            # Instantiate provider lazily under the client lock before running the job.
            self._get_or_create_provider(provider)
            sync_job = self._build_sync_job(
                provider,
                symbol,
                data_type,
                effective_subdir,
                resolved_job,
                refresh_mode=refresh_mode,
                overlap_days=overlap_days,
            )
            runner = DownloadRunner(self.config, self._registry, clock=self._clock)
            job_result = runner.run_job(sync_job, exclude_date=exclude_date)
            dl_res = job_result.results[0]

            df_after, meta_after = self._storage.read_consistent(
                symbol, data_type.value, effective_subdir
            )
            if dl_res.success:
                return self._make_series_frame(
                    provider,
                    symbol,
                    data_type,
                    df_after,
                    meta_after,
                    start=start,
                    end=end,
                    from_cache=False,
                )

            return self._make_series_frame(
                provider,
                symbol,
                data_type,
                df_after,
                meta_after,
                start=start,
                end=end,
                from_cache=True,
                error_code=dl_res.error_code,
                error=dl_res.error,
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

            _fsync_dir(out_dir)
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
        prov = self._get_or_create_provider(provider)
        if not prov.is_available():
            return QuoteFrame(
                provider=provider,
                df=_empty_quotes_frame(),
                requested_at=requested_at,
                errors={sym: ErrorCode.PROVIDER_AUTH for sym in symbols},
            )
        df, errors = prov.get_quotes(symbols)
        return QuoteFrame(
            provider=provider,
            df=df.copy(),
            requested_at=requested_at,
            errors=errors,
        )
