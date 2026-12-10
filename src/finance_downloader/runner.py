"""Job runner that orchestrates downloads with refresh modes, cutoffs, and provider concurrency."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from loguru import logger

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    SETTLED_DAILY_TYPES,
    AppConfig,
    DataType,
    DownloadJob,
    DownloadResult,
    ErrorCode,
    JobResult,
    RefreshMode,
    parse_settle_after,
)
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.core.storage import DataStorage, window_mask
from finance_downloader.utils.clock import Clock, now_utc, system_clock
from finance_downloader.utils.http import redact


def _failed_job_result(
    job: DownloadJob,
    error_code: ErrorCode,
    message: str,
    elapsed_seconds: float,
) -> JobResult:
    safe_msg = redact(message)
    return JobResult(
        job_name=job.name,
        provider=job.provider,
        data_type=job.data_type.value,
        total_symbols=len(job.symbols),
        failed=len(job.symbols),
        results=[
            DownloadResult(
                symbol=s,
                success=False,
                error_code=error_code,
                error=safe_msg,
            )
            for s in job.symbols
        ],
        elapsed_seconds=elapsed_seconds,
    )


class DownloadRunner:
    """
    Orchestrates download jobs with refresh modes, settled-bar cutoffs,
    classified error isolation, and provider-level concurrency.
    """

    def __init__(
        self,
        config: AppConfig,
        registry: ProviderRegistry,
        *,
        clock: Clock = system_clock,
    ) -> None:
        self.config = config
        self.registry = registry
        self._clock = clock
        self.storage = DataStorage(
            config.output_dir,
            config.storage_format,
            clock=self._clock,
        )

    def _compute_today_and_cutoff(
        self,
        job: DownloadJob,
        *,
        exclude_date_override: date | None = None,
    ) -> tuple[date, date | None]:
        """Compute 'today' in job.settle_tz and the exclusive settled-bar cutoff date."""
        now_local = now_utc(self._clock).astimezone(ZoneInfo(job.settle_tz))
        today = now_local.date()

        if exclude_date_override is not None:
            return today, exclude_date_override

        if not job.exclude_partial_today or job.data_type not in SETTLED_DAILY_TYPES:
            return today, None

        settle_time = parse_settle_after(job.settle_after)
        settled_today = settle_time is not None and now_local.time() >= settle_time
        cutoff = today + timedelta(days=1) if settled_today else today
        return today, cutoff

    def run_all_jobs(self) -> list[JobResult]:
        """Execute all jobs grouped by provider concurrently, returning results in config order."""
        jobs = self.config.jobs
        if not jobs:
            return []

        # Group jobs by provider while preserving config order within each group
        groups: dict[str, list[tuple[int, DownloadJob]]] = {}
        for idx, job in enumerate(jobs):
            groups.setdefault(job.provider, []).append((idx, job))

        # Resolve all provider instances before starting worker threads
        resolved: dict[str, BaseProvider | Exception] = {}
        for provider_name in groups:
            try:
                resolved[provider_name] = self.registry.get_provider(provider_name)
            except Exception as exc:
                resolved[provider_name] = exc

        def _run_group(
            provider_name: str, indexed_jobs: list[tuple[int, DownloadJob]]
        ) -> list[tuple[int, JobResult]]:
            provider_or_err = resolved[provider_name]
            group_results: list[tuple[int, JobResult]] = []
            for idx, job in indexed_jobs:
                start_time = time.time()
                try:
                    job_result = self._run_job_with_provider(job, provider_or_err)
                except Exception as exc:
                    elapsed = time.time() - start_time
                    logger.error(f"Job '{job.name}' failed unexpectedly: {redact(str(exc))}")
                    job_result = _failed_job_result(
                        job, ErrorCode.INTERNAL_ERROR, str(exc), elapsed
                    )
                status = "OK" if job_result.all_succeeded else "PARTIAL FAILURE"
                logger.info(
                    f"Job '{job.name}': {status} — "
                    f"{job_result.successful}/{job_result.total_symbols} symbols "
                    f"in {job_result.elapsed_seconds:.1f}s"
                )
                group_results.append((idx, job_result))
            return group_results

        ordered: list[JobResult | None] = [None] * len(jobs)
        max_workers = min(self.config.max_workers, len(groups))

        if max_workers <= 1:
            for provider_name, indexed_jobs in groups.items():
                for idx, job_result in _run_group(provider_name, indexed_jobs):
                    ordered[idx] = job_result
        else:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_jobs = {
                    executor.submit(_run_group, provider_name, indexed_jobs): indexed_jobs
                    for provider_name, indexed_jobs in groups.items()
                }
                for future in as_completed(future_to_jobs):
                    indexed_jobs = future_to_jobs[future]
                    try:
                        for idx, job_result in future.result():
                            ordered[idx] = job_result
                    except Exception as exc:
                        for idx, job in indexed_jobs:
                            ordered[idx] = _failed_job_result(
                                job, ErrorCode.INTERNAL_ERROR, str(exc), 0.0
                            )

        return [r for r in ordered if r is not None]

    def run_job(
        self,
        job: DownloadJob,
        *,
        exclude_date: date | None = None,
    ) -> JobResult:
        """Execute a single download job across all its symbols."""
        try:
            provider: BaseProvider | Exception = self.registry.get_provider(job.provider)
        except Exception as exc:
            provider = exc
        return self._run_job_with_provider(job, provider, exclude_date_override=exclude_date)

    def _run_job_with_provider(
        self,
        job: DownloadJob,
        provider_or_err: BaseProvider | Exception,
        *,
        exclude_date_override: date | None = None,
    ) -> JobResult:
        start_time = time.time()

        if isinstance(provider_or_err, Exception):
            logger.error(f"Job '{job.name}': {redact(str(provider_or_err))}")
            return _failed_job_result(
                job,
                ErrorCode.INTERNAL_ERROR,
                str(provider_or_err),
                time.time() - start_time,
            )

        provider = provider_or_err

        # Check provider availability
        if not provider.is_available():
            msg = f"Provider '{job.provider}' is not available (missing API key?)"
            logger.error(f"Job '{job.name}': {msg}")
            return _failed_job_result(
                job, ErrorCode.PROVIDER_AUTH, msg, time.time() - start_time
            )

        # Check data type support
        if not provider.supports(job.data_type):
            msg = (
                f"Provider '{job.provider}' does not support data type '{job.data_type.value}'"
            )
            logger.error(f"Job '{job.name}': {msg}")
            return _failed_job_result(
                job, ErrorCode.INTERNAL_ERROR, msg, time.time() - start_time
            )

        result = JobResult(
            job_name=job.name,
            provider=job.provider,
            data_type=job.data_type.value,
            total_symbols=len(job.symbols),
        )

        # Process each symbol serially within the provider
        for symbol in job.symbols:
            dl_result = self._download_symbol(
                job, symbol, provider, exclude_date_override=exclude_date_override
            )
            result.results.append(dl_result)
            if dl_result.success:
                result.successful += 1
            else:
                result.failed += 1

        result.elapsed_seconds = time.time() - start_time
        return result

    def _download_symbol(
        self,
        job: DownloadJob,
        symbol: str,
        provider: BaseProvider,
        *,
        exclude_date_override: date | None = None,
    ) -> DownloadResult:
        """Download data for a single symbol according to refresh mode and cutoff rules."""
        try:
            today, cutoff = self._compute_today_and_cutoff(
                job, exclude_date_override=exclude_date_override
            )
            effective_mode = job.refresh_mode or provider.default_refresh_mode(job.data_type)

            # Base window [S, E]
            base_start: date | None = job.start_date
            if base_start is None and job.lookback_days is not None:
                base_start = today - timedelta(days=job.lookback_days)
            base_end: date | None = job.end_date
            if base_end is None and job.lookahead_days is not None:
                base_end = today + timedelta(days=job.lookahead_days)

            has_local = self.storage.exists(symbol, job.data_type.value, job.output_subdir)
            meta = (
                self.storage.read_meta(symbol, job.data_type.value, job.output_subdir)
                if has_local
                else None
            )
            last_date = meta.last_data_date if meta else None

            # Compute fetch window by mode
            fetch_start: date | None
            fetch_end: date | None = base_end

            if effective_mode == RefreshMode.INCREMENTAL:
                if last_date is not None:
                    incremental_start = last_date + timedelta(days=1)
                    skip_cutoff = cutoff if cutoff is not None else (today + timedelta(days=1))
                    if incremental_start >= skip_cutoff or (
                        base_end is not None and incremental_start > base_end
                    ):
                        logger.info(f"  {symbol}: already up-to-date (last: {last_date})")
                        return DownloadResult(
                            symbol=symbol,
                            success=True,
                            rows_downloaded=0,
                            rows_total=meta.row_count if meta else 0,
                        )
                    fetch_start = incremental_start
                    logger.info(f"  {symbol}: incremental update from {fetch_start}")
                else:
                    fetch_start = base_start
                    logger.info(f"  {symbol}: initial incremental download")
            elif effective_mode == RefreshMode.ROLLING_OVERLAP:
                if last_date is not None:
                    overlap_start = last_date - timedelta(days=job.overlap_days)
                    fetch_start = (
                        max(base_start, overlap_start)
                        if base_start is not None
                        else overlap_start
                    )
                    logger.info(f"  {symbol}: rolling_overlap from {fetch_start}")
                else:
                    fetch_start = base_start
                    logger.info(f"  {symbol}: initial rolling_overlap download")
            else:  # RefreshMode.FULL
                fetch_start = base_start
                logger.info(f"  {symbol}: full refresh from {fetch_start}")

            # Single-symbol job (propagate computed end_date when lookahead_days applies)
            job_updates: dict[str, object] = {"symbols": [symbol]}
            if job.end_date is None and base_end is not None:
                job_updates["end_date"] = base_end
            symbol_job = job.model_copy(update=job_updates)
            df = provider.download(symbol_job, start_override=fetch_start)

            is_datetime_index = not df.empty and isinstance(df.index, pd.DatetimeIndex)

            # Apply settled-bar cutoff before counting or writing
            effective_cutoff = cutoff if is_datetime_index else None
            if effective_cutoff is not None and not df.empty:
                df = df[df.index.date < effective_cutoff]

            # replace_range keeps stored rows outside [S, E]; fetched rows outside it would
            # duplicate them and inflate the shrink-guard count.
            if effective_mode == RefreshMode.FULL and is_datetime_index and not df.empty:
                df = df[window_mask(df, base_start, base_end)]

            # Empty fetch handling
            if df.empty:
                if (
                    effective_mode == RefreshMode.FULL
                    and job.data_type != DataType.ECONOMIC_CALENDAR
                ):
                    msg = (
                        f"Provider '{job.provider}' returned no data "
                        f"for '{symbol}' in full refresh"
                    )
                    logger.error(f"  {symbol}: {msg}")
                    return DownloadResult(
                        symbol=symbol,
                        success=False,
                        error_code=ErrorCode.PROVIDER_EMPTY,
                        error=msg,
                    )
                logger.info(f"  {symbol}: no new data returned")
                self.storage.touch_checked(
                    symbol,
                    job.data_type.value,
                    job.provider,
                    job.output_subdir,
                    fetch_start=fetch_start,
                    fetch_end=fetch_end,
                )
                return DownloadResult(
                    symbol=symbol,
                    success=True,
                    rows_downloaded=0,
                    rows_total=meta.row_count if meta else 0,
                )

            rows_new = len(df)
            meta_updates = {
                "refresh_mode": effective_mode.value,
                "fetch_start": fetch_start,
                "fetch_end": fetch_end,
            }

            # Non-time-series data in ROLLING_OVERLAP behaves as whole-file FULL with shrink guard
            use_replace = (effective_mode == RefreshMode.FULL) or (
                effective_mode == RefreshMode.ROLLING_OVERLAP and not is_datetime_index
            )

            if use_replace:
                win_start = base_start if is_datetime_index else None
                win_end = base_end if is_datetime_index else None

                if has_local and not job.allow_shrink:
                    existing_count = self.storage.count_rows_in_window(
                        symbol,
                        job.data_type.value,
                        job.output_subdir,
                        start=win_start,
                        end=win_end,
                    )
                    if existing_count > 0 and rows_new < 0.5 * existing_count:
                        msg = (
                            f"Shrink guard refused replace for '{symbol}': "
                            f"fetched {rows_new} rows vs {existing_count} stored rows in window"
                        )
                        logger.error(f"  {symbol}: {msg}")
                        return DownloadResult(
                            symbol=symbol,
                            success=False,
                            error_code=ErrorCode.REPLACE_GUARD,
                            error=msg,
                        )

                self.storage.replace_range(
                    df,
                    symbol,
                    job.data_type.value,
                    job.provider,
                    job.output_subdir,
                    start=win_start,
                    end=win_end,
                    exclude_date=effective_cutoff,
                    meta_updates=meta_updates,
                )
            else:
                self.storage.upsert(
                    df,
                    symbol,
                    job.data_type.value,
                    job.provider,
                    job.output_subdir,
                    exclude_date=effective_cutoff,
                    meta_updates=meta_updates,
                )

            updated_meta = self.storage.read_meta(
                symbol, job.data_type.value, job.output_subdir
            )
            total_rows = updated_meta.row_count if updated_meta else rows_new
            date_range = (
                (updated_meta.first_data_date, updated_meta.last_data_date)
                if (
                    updated_meta
                    and updated_meta.first_data_date is not None
                    and updated_meta.last_data_date is not None
                )
                else None
            )

            logger.info(f"  {symbol}: downloaded {rows_new} rows (total: {total_rows})")
            return DownloadResult(
                symbol=symbol,
                success=True,
                rows_downloaded=rows_new,
                rows_total=total_rows,
                data_date_range=date_range,
            )

        except ProviderError as e:
            logger.error(f"  {symbol}: download failed [{e.code.value}] — {e}")
            return DownloadResult(
                symbol=symbol,
                success=False,
                error_code=e.code,
                error=str(e),
            )
        except Exception as e:
            safe_err = redact(str(e))
            logger.error(
                f"  {symbol}: download failed [{ErrorCode.INTERNAL_ERROR.value}] — {safe_err}"
            )
            return DownloadResult(
                symbol=symbol,
                success=False,
                error_code=ErrorCode.INTERNAL_ERROR,
                error=safe_err,
            )

    def run_adhoc(
        self,
        provider_name: str,
        data_type: str,
        symbols: list[str],
        start_date: date | None = None,
        end_date: date | None = None,
        output_subdir: str = "",
        refresh_mode: RefreshMode | None = None,
        overlap_days: int | None = None,
    ) -> JobResult:
        """Run an ad-hoc download (not from config file).

        overlap_days=None keeps the DownloadJob default.
        """
        optional = {"overlap_days": overlap_days} if overlap_days is not None else {}
        job = DownloadJob(
            name="adhoc",
            provider=provider_name,
            data_type=DataType(data_type),
            symbols=symbols,
            start_date=start_date,
            end_date=end_date,
            output_subdir=output_subdir,
            refresh_mode=refresh_mode,
            **optional,
        )
        return self.run_job(job)
