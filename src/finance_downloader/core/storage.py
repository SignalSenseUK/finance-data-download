"""Storage module for atomic, locked reading/writing of data files with metadata tracking."""

from __future__ import annotations

import io
import json
import os
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import IO, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
import pandas as pd
from filelock import FileLock, Timeout
from loguru import logger

from finance_downloader import __version__
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    CURRENT_SCHEMA_VERSION,
    DownloadMetadata,
    ErrorCode,
    StorageFormat,
    sha256_hash,
)
from finance_downloader.utils.clock import Clock, now_utc, system_clock

_LOCK_TIMEOUT_SECONDS = 120
_STALE_TMP_AGE_SECONDS = 3600
_CONSISTENT_READ_RETRIES = 3
_CONSISTENT_READ_SLEEP_SECONDS = 0.05
_ISO_NAIVE_RE = r"^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?$"
_ISO_OFFSET_RE = (
    r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})$"
)
_OFFSET_SUFFIX_RE = r"(Z|[+-]\d{2}:?\d{2})$"


def _sanitize_symbol(symbol: str) -> str:
    return (
        symbol.replace("/", "_")
        .replace("\\", "_")
        .replace(".", "_")
        .replace(":", "_")
    )


def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename legacy adj_close column to adjusted_close when adjusted_close is absent."""
    if not df.empty and "adj_close" in df.columns and "adjusted_close" not in df.columns:
        return df.rename(columns={"adj_close": "adjusted_close"})
    return df


def _extract_index_tz(df: pd.DataFrame) -> str | None:
    """Return an IANA timezone name for a tz-aware DatetimeIndex, or None."""
    if not isinstance(df.index, pd.DatetimeIndex) or df.index.tz is None:
        return None
    tz = df.index.tz
    name = getattr(tz, "zone", None) or getattr(tz, "key", None) or str(tz)
    try:
        ZoneInfo(name)
        return name
    except (ZoneInfoNotFoundError, KeyError, ValueError):
        return None


def _parse_csv_index(df: pd.DataFrame, *, index_tz: str | None = None) -> pd.DataFrame:
    """Parse ISO date/timestamp CSV indexes without warning on text indexes.

    When offset timestamps are present and an IANA timezone name is recorded in metadata
    (e.g. Europe/London, Australia/Sydney, America/New_York), convert back to that zone
    so DST transitions and positive-UTC local dates round-trip losslessly.
    """
    if df.empty or isinstance(df.index, pd.DatetimeIndex):
        return df

    values = df.index.astype(str)
    if values.str.match(_ISO_NAIVE_RE).all():
        df = df.copy()
        df.index = pd.DatetimeIndex(
            pd.to_datetime(values, format="ISO8601"), name=df.index.name
        )
        return df

    if values.str.match(_ISO_OFFSET_RE).all():
        df = df.copy()
        if index_tz:
            try:
                zone = ZoneInfo(index_tz)
                utc_idx = pd.DatetimeIndex(
                    pd.to_datetime(values, format="ISO8601", utc=True),
                    name=df.index.name,
                )
                df.index = utc_idx.tz_convert(zone)
                return df
            except (ZoneInfoNotFoundError, KeyError, ValueError):
                pass
        # Without utc=True, pandas 2 warns on mixed offsets and pandas 3 raises, so only a
        # single shared offset is parsed as a fixed-offset index.
        single_offset = values.str.extract(_OFFSET_SUFFIX_RE, expand=False).nunique() == 1
        df.index = pd.DatetimeIndex(
            pd.to_datetime(values, format="ISO8601", utc=not single_offset),
            name=df.index.name,
        )
        return df

    return df


def _align_index_tz(incoming: pd.DataFrame, existing: pd.DataFrame) -> pd.DataFrame:
    """Convert incoming to the stored tz; concat of two different tzs loses the DatetimeIndex."""
    if (
        isinstance(incoming.index, pd.DatetimeIndex)
        and isinstance(existing.index, pd.DatetimeIndex)
        and incoming.index.tz is not None
        and existing.index.tz is not None
    ):
        incoming = incoming.copy()
        incoming.index = incoming.index.tz_convert(existing.index.tz)
    return incoming


def window_mask(df: pd.DataFrame, start: date | None, end: date | None) -> np.ndarray:
    """Boolean mask of rows whose index date is inside inclusive [start, end].

    Either bound may be None (open-ended). Frames without a DatetimeIndex are treated as
    entirely inside the window.
    """
    mask = np.ones(len(df), dtype=bool)
    if not isinstance(df.index, pd.DatetimeIndex):
        return mask
    dates = df.index.date
    if start is not None:
        mask &= dates >= start
    if end is not None:
        mask &= dates <= end
    return mask


def _apply_exclude_date(df: pd.DataFrame, exclude_date: date | None) -> pd.DataFrame:
    """Drop rows with index.date >= exclude_date when the index is a DatetimeIndex."""
    if exclude_date is None or df.empty or not isinstance(df.index, pd.DatetimeIndex):
        return df
    return df[df.index.date < exclude_date]


def fsync_dir(dir_path: Path) -> None:
    """Fsync a directory on POSIX systems to persist rename and link operations."""
    if os.name != "posix":
        return
    try:
        fd = os.open(str(dir_path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        # Some filesystems do not support fsync on directories
        pass


@contextmanager
def open_synced(path: Path, mode: str = "wb", **kwargs: Any) -> Iterator[IO[Any]]:
    """Open a file for writing and flush + fsync it before closing."""
    with open(path, mode, **kwargs) as f:
        yield f
        f.flush()
        os.fsync(f.fileno())


class DataStorage:
    """
    Handles atomic, locked reading and writing of data files with companion metadata sidecars.

    Directory layout:
        {base_dir}/{subdir}/{symbol}_{data_type}.{parquet|csv}
        {base_dir}/{subdir}/{symbol}_{data_type}.meta.json
        {base_dir}/{subdir}/.{symbol}_{data_type}.lock
    """

    def __init__(
        self,
        base_dir: str | Path,
        storage_format: StorageFormat = StorageFormat.PARQUET,
        *,
        clock: Clock = system_clock,
    ):
        self.base_dir = Path(base_dir)
        self.storage_format = storage_format
        self._clock = clock
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _get_dir(self, subdir: str) -> Path:
        path = self.base_dir / subdir if subdir else self.base_dir
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _stem(self, symbol: str, data_type: str) -> str:
        return f"{_sanitize_symbol(symbol)}_{data_type}"

    def _data_filename(self, symbol: str, data_type: str) -> str:
        ext = "parquet" if self.storage_format == StorageFormat.PARQUET else "csv"
        return f"{self._stem(symbol, data_type)}.{ext}"

    def _meta_filename(self, symbol: str, data_type: str) -> str:
        return f"{self._stem(symbol, data_type)}.meta.json"

    def _lock_path(self, symbol: str, data_type: str, subdir: str = "") -> Path:
        return self._get_dir(subdir) / f".{self._stem(symbol, data_type)}.lock"

    def get_data_path(self, symbol: str, data_type: str, subdir: str = "") -> Path:
        return self._get_dir(subdir) / self._data_filename(symbol, data_type)

    def get_meta_path(self, symbol: str, data_type: str, subdir: str = "") -> Path:
        return self._get_dir(subdir) / self._meta_filename(symbol, data_type)

    @contextmanager
    def _dataset_lock(self, symbol: str, data_type: str, subdir: str = ""):
        lock_path = self._lock_path(symbol, data_type, subdir)
        lock = FileLock(str(lock_path), timeout=_LOCK_TIMEOUT_SECONDS)
        try:
            with lock:
                yield
        except Timeout as exc:
            raise ProviderError(
                ErrorCode.INTERNAL_ERROR,
                f"Timed out acquiring storage lock for {symbol}/{data_type}",
                retryable=False,
            ) from exc

    def _cleanup_stale_temps(self, target_path: Path) -> None:
        """Remove .<filename>.*.tmp files older than one hour."""
        now = time.time()
        pattern = f".{target_path.name}.*.tmp"
        for tmp in target_path.parent.glob(pattern):
            try:
                if now - tmp.stat().st_mtime > _STALE_TMP_AGE_SECONDS:
                    tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _atomic_write_df(self, df: pd.DataFrame, data_path: Path) -> None:
        """Write a DataFrame to a temp file, fsync, and atomically replace data_path."""
        self._cleanup_stale_temps(data_path)
        tmp_path = data_path.parent / f".{data_path.name}.{uuid.uuid4().hex}.tmp"
        try:
            if self.storage_format == StorageFormat.PARQUET:
                with open_synced(tmp_path, "wb") as f:
                    df.to_parquet(f, compression="snappy", index=True, engine="pyarrow")
            else:
                with open_synced(tmp_path, "w", newline="", encoding="utf-8") as f:
                    df.to_csv(f, index=True)
            os.replace(tmp_path, data_path)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def _atomic_write_meta(self, meta: DownloadMetadata, meta_path: Path) -> None:
        """Write metadata JSON to a temp file, fsync, and atomically replace meta_path."""
        self._cleanup_stale_temps(meta_path)
        tmp_path = meta_path.parent / f".{meta_path.name}.{uuid.uuid4().hex}.tmp"
        try:
            payload = json.dumps(meta.model_dump(mode="json"), indent=2, default=str)
            with open_synced(tmp_path, "w", encoding="utf-8") as f:
                f.write(payload)
            os.replace(tmp_path, meta_path)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def _write_dataset_locked(
        self,
        df: pd.DataFrame,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str,
        *,
        exclude_date: date | None = None,
        meta_updates: dict[str, Any] | None = None,
    ) -> Path:
        """Write data and metadata atomically. Caller MUST hold _dataset_lock."""
        data_path = self.get_data_path(symbol, data_type, subdir)
        meta_path = self.get_meta_path(symbol, data_type, subdir)

        # 1. Atomically replace data file first
        self._atomic_write_df(df, data_path)

        # 2. Compute date bounds
        first_data_date: date | None = None
        last_data_date: date | None = None
        if isinstance(df.index, pd.DatetimeIndex) and len(df) > 0:
            first_data_date = df.index.min().date()
            last_data_date = df.index.max().date()
        elif "date" in df.columns and len(df) > 0:
            parsed_dates = pd.to_datetime(df["date"])
            first_data_date = parsed_dates.min().date()
            last_data_date = parsed_dates.max().date()

        now = now_utc(self._clock)
        meta_fields: dict[str, Any] = {
            "schema_version": CURRENT_SCHEMA_VERSION,
            "provider": provider,
            "symbol": symbol,
            "data_type": data_type,
            "last_downloaded": now,
            "last_checked": now,
            "first_data_date": first_data_date,
            "last_data_date": last_data_date,
            "row_count": len(df),
            "exclude_date": exclude_date,
            "index_tz": _extract_index_tz(df),
            "package_version": __version__,
        }
        if meta_updates:
            meta_fields.update(meta_updates)

        meta = DownloadMetadata(**meta_fields)
        meta.compute_file_hash(data_path)

        # 3. Atomically replace metadata sidecar after data
        self._atomic_write_meta(meta, meta_path)

        # 4. Fsync parent directory on POSIX
        fsync_dir(data_path.parent)

        logger.debug(f"Wrote {len(df)} rows to {data_path}")
        return data_path

    def _read_from_bytes(
        self, raw: bytes, *, index_tz: str | None = None
    ) -> pd.DataFrame:
        buf = io.BytesIO(raw)
        if self.storage_format == StorageFormat.PARQUET:
            df = pd.read_parquet(buf, engine="pyarrow")
        else:
            df = _parse_csv_index(pd.read_csv(buf, index_col=0), index_tz=index_tz)
        return _normalize_columns(df)

    def _stored_index_tz(self, symbol: str, data_type: str, subdir: str) -> str | None:
        """IANA zone recorded for a CSV dataset's index; Parquet keeps its zone natively."""
        if self.storage_format != StorageFormat.CSV:
            return None
        meta = self.read_meta(symbol, data_type, subdir)
        return meta.index_tz if meta else None

    def _read_unlocked(self, data_path: Path, *, index_tz: str | None = None) -> pd.DataFrame:
        if not data_path.exists():
            return pd.DataFrame()
        try:
            raw = data_path.read_bytes()
            return self._read_from_bytes(raw, index_tz=index_tz)
        except Exception as e:
            logger.error(f"Error reading {data_path}: {e}")
            return pd.DataFrame()

    def _read_existing_for_write(
        self, symbol: str, data_type: str, subdir: str
    ) -> pd.DataFrame:
        """Read the stored dataset for a merge, raising instead of treating damage as empty."""
        data_path = self.get_data_path(symbol, data_type, subdir)
        if not data_path.exists():
            return pd.DataFrame()
        try:
            index_tz = self._stored_index_tz(symbol, data_type, subdir)
            return self._read_from_bytes(data_path.read_bytes(), index_tz=index_tz)
        except Exception as exc:
            raise ProviderError(
                ErrorCode.INTERNAL_ERROR,
                f"Existing data file {data_path} could not be read "
                f"({type(exc).__name__}: {exc}); refusing to overwrite it. "
                "Repair or delete the file and re-run.",
                retryable=False,
            ) from exc

    def count_rows_in_window(
        self,
        symbol: str,
        data_type: str,
        subdir: str = "",
        *,
        start: date | None = None,
        end: date | None = None,
    ) -> int:
        """Count stored rows inside inclusive [start, end], raising ProviderError if unreadable."""
        existing = self._read_existing_for_write(symbol, data_type, subdir)
        if existing.empty:
            return 0
        return int(window_mask(existing, start, end).sum())

    # ── Write ──────────────────────────────────────────────────────────

    def upsert(
        self,
        df: pd.DataFrame,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str = "",
        *,
        exclude_date: date | None = None,
        meta_updates: dict[str, Any] | None = None,
    ) -> Path:
        """Merge rows into an existing dataset, overwriting matching index rows (keep='last')."""
        with self._dataset_lock(symbol, data_type, subdir):
            filtered = _apply_exclude_date(_normalize_columns(df), exclude_date)
            if filtered.empty:
                logger.warning(f"Empty DataFrame for {symbol}/{data_type}, skipping upsert")
                return self.get_data_path(symbol, data_type, subdir)

            existing = self._read_existing_for_write(symbol, data_type, subdir)

            if existing.empty:
                combined = (
                    filtered.sort_index()
                    if isinstance(filtered.index, pd.DatetimeIndex)
                    else filtered
                )
            else:
                filtered = _align_index_tz(filtered, existing)
                combined = pd.concat([existing, filtered])
                if isinstance(combined.index, pd.DatetimeIndex):
                    combined = combined[~combined.index.duplicated(keep="last")]
                    combined = combined.sort_index()
                else:
                    combined = combined.drop_duplicates(keep="last")

            return self._write_dataset_locked(
                combined,
                symbol,
                data_type,
                provider,
                subdir,
                exclude_date=exclude_date,
                meta_updates=meta_updates,
            )

    def replace_range(
        self,
        df: pd.DataFrame,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str = "",
        *,
        start: date | None = None,
        end: date | None = None,
        exclude_date: date | None = None,
        meta_updates: dict[str, Any] | None = None,
    ) -> Path:
        """Replace all stored rows inside [start, end] with df, keeping rows outside the window."""
        with self._dataset_lock(symbol, data_type, subdir):
            filtered = _apply_exclude_date(_normalize_columns(df), exclude_date)
            if (start is not None or end is not None) and isinstance(
                filtered.index, pd.DatetimeIndex
            ):
                filtered = filtered[window_mask(filtered, start, end)]
            if filtered.empty:
                logger.warning(f"Empty DataFrame for {symbol}/{data_type}, skipping replace_range")
                return self.get_data_path(symbol, data_type, subdir)

            if start is None and end is None:
                combined = (
                    filtered.sort_index()
                    if isinstance(filtered.index, pd.DatetimeIndex)
                    else filtered
                )
            else:
                existing = self._read_existing_for_write(symbol, data_type, subdir)
                if existing.empty or not isinstance(existing.index, pd.DatetimeIndex):
                    combined = (
                        filtered.sort_index()
                        if isinstance(filtered.index, pd.DatetimeIndex)
                        else filtered
                    )
                else:
                    outside = existing[~window_mask(existing, start, end)]
                    filtered = _align_index_tz(filtered, existing)
                    if outside.empty:
                        combined = filtered
                    else:
                        combined = pd.concat([outside, filtered])
                    if isinstance(combined.index, pd.DatetimeIndex):
                        combined = combined.sort_index()

            return self._write_dataset_locked(
                combined,
                symbol,
                data_type,
                provider,
                subdir,
                exclude_date=exclude_date,
                meta_updates=meta_updates,
            )

    def touch_checked(
        self,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str = "",
        *,
        fetch_start: date | None = None,
        fetch_end: date | None = None,
    ) -> None:
        """Update last_checked and fetch window in metadata without touching the data file.

        Creates nothing if the dataset does not exist.
        """
        target_dir = self.base_dir / subdir if subdir else self.base_dir
        if (
            not (target_dir / self._meta_filename(symbol, data_type)).exists()
            or not (target_dir / self._data_filename(symbol, data_type)).exists()
        ):
            return

        with self._dataset_lock(symbol, data_type, subdir):
            meta_path = self.get_meta_path(symbol, data_type, subdir)
            data_path = self.get_data_path(symbol, data_type, subdir)
            if not meta_path.exists() or not data_path.exists():
                return

            meta = self.read_meta(symbol, data_type, subdir)
            if meta is None:
                return

            updated = meta.model_copy(
                update={
                    "schema_version": CURRENT_SCHEMA_VERSION,
                    "last_checked": now_utc(self._clock),
                    "fetch_start": fetch_start,
                    "fetch_end": fetch_end,
                    "package_version": __version__,
                }
            )
            self._atomic_write_meta(updated, meta_path)
            fsync_dir(meta_path.parent)

    def write(
        self,
        df: pd.DataFrame,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str = "",
        *,
        exclude_date: date | None = None,
        meta_updates: dict[str, Any] | None = None,
    ) -> Path:
        """Write a DataFrame and its metadata sidecar (alias of replace_range(None, None))."""
        return self.replace_range(
            df,
            symbol,
            data_type,
            provider,
            subdir,
            start=None,
            end=None,
            exclude_date=exclude_date,
            meta_updates=meta_updates,
        )

    def append(
        self,
        new_df: pd.DataFrame,
        symbol: str,
        data_type: str,
        provider: str,
        subdir: str = "",
        *,
        exclude_date: date | None = None,
        meta_updates: dict[str, Any] | None = None,
    ) -> Path:
        """Append new data to an existing file, deduplicating by index (alias of upsert)."""
        return self.upsert(
            new_df,
            symbol,
            data_type,
            provider,
            subdir,
            exclude_date=exclude_date,
            meta_updates=meta_updates,
        )

    # ── Read ───────────────────────────────────────────────────────────

    def read(self, symbol: str, data_type: str, subdir: str = "") -> pd.DataFrame:
        """Read a data file. Returns empty DataFrame if not found."""
        data_path = self.get_data_path(symbol, data_type, subdir)
        return self._read_unlocked(
            data_path, index_tz=self._stored_index_tz(symbol, data_type, subdir)
        )

    def read_meta(self, symbol: str, data_type: str, subdir: str = "") -> DownloadMetadata | None:
        """Read metadata sidecar for a data file."""
        meta_path = self.get_meta_path(symbol, data_type, subdir)
        if not meta_path.exists():
            return None
        try:
            with open(meta_path, encoding="utf-8") as f:
                data = json.load(f)
            return DownloadMetadata(**data)
        except Exception as e:
            logger.error(f"Error reading metadata {meta_path}: {e}")
            return None

    def read_consistent(
        self, symbol: str, data_type: str, subdir: str = ""
    ) -> tuple[pd.DataFrame, DownloadMetadata | None]:
        """Read metadata and data consistently, retrying on file_hash mismatch."""
        data_path = self.get_data_path(symbol, data_type, subdir)
        df = pd.DataFrame()
        meta: DownloadMetadata | None = None

        for attempt in range(_CONSISTENT_READ_RETRIES + 1):
            meta = self.read_meta(symbol, data_type, subdir)
            if not data_path.exists():
                df = pd.DataFrame()
                if meta is None:
                    return df, None
                if attempt < _CONSISTENT_READ_RETRIES:
                    time.sleep(_CONSISTENT_READ_SLEEP_SECONDS)
                    continue
                logger.warning(
                    f"Consistent read for {symbol}/{data_type}: "
                    "metadata exists but data file missing"
                )
                return df, meta

            try:
                raw = data_path.read_bytes()
                actual_hash = sha256_hash([raw])
                df = self._read_from_bytes(raw, index_tz=meta.index_tz if meta else None)
            except Exception as e:
                logger.error(f"Error reading {data_path}: {e}")
                df = pd.DataFrame()
                actual_hash = ""

            if meta is None or not meta.file_hash or actual_hash == meta.file_hash:
                return df, meta

            if attempt < _CONSISTENT_READ_RETRIES:
                time.sleep(_CONSISTENT_READ_SLEEP_SECONDS)

        logger.warning(
            f"Consistent read for {symbol}/{data_type} failed hash verification after "
            f"{_CONSISTENT_READ_RETRIES} retries"
        )
        return df, meta

    # ── Query ──────────────────────────────────────────────────────────

    def exists(self, symbol: str, data_type: str, subdir: str = "") -> bool:
        return self.get_data_path(symbol, data_type, subdir).exists()

    def get_last_data_date(
        self, symbol: str, data_type: str, subdir: str = ""
    ) -> date | None:
        """Get the last data date from metadata, without reading the full file."""
        meta = self.read_meta(symbol, data_type, subdir)
        if meta and meta.last_data_date:
            return meta.last_data_date
        return None

    def list_downloads(self, subdir: str = "") -> list[dict]:
        """List all downloaded files and their metadata in a subdirectory."""
        target_dir = self._get_dir(subdir) if subdir else self.base_dir
        results = []

        for meta_file in sorted(target_dir.rglob("*.meta.json")):
            try:
                with open(meta_file, encoding="utf-8") as f:
                    data = json.load(f)
                meta = DownloadMetadata(**data)
                results.append(
                    {
                        "symbol": meta.symbol,
                        "provider": meta.provider,
                        "data_type": meta.data_type,
                        "last_downloaded": str(meta.last_downloaded),
                        "last_data_date": str(meta.last_data_date) if meta.last_data_date else None,
                        "row_count": meta.row_count,
                        "path": str(meta_file.parent / meta_file.name.replace(".meta.json", "")),
                    }
                )
            except Exception as e:
                logger.warning(f"Error reading {meta_file}: {e}")

        return results
