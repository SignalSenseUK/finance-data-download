"""Tests for config loading and validation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from finance_downloader.config import load_config
from finance_downloader.core.models import (
    AppConfig,
    DataType,
    DownloadJob,
    StorageFormat,
)


def test_load_valid_config(tmp_path):
    """Test loading a valid config file."""
    config_data = {
        "output_dir": "./test_data",
        "storage_format": "parquet",
        "providers": {"yahoo": {}},
        "jobs": [
            {
                "name": "test",
                "provider": "yahoo",
                "data_type": "eod_prices",
                "symbols": ["AAPL"],
            }
        ],
    }
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(config_data))

    config = load_config(config_file)
    assert isinstance(config, AppConfig)
    assert config.output_dir == "./test_data"
    assert config.storage_format == StorageFormat.PARQUET
    assert len(config.jobs) == 1
    assert config.jobs[0].symbols == ["AAPL"]


def test_load_config_file_not_found():
    """Test error on missing config file."""
    with pytest.raises(FileNotFoundError):
        load_config("/nonexistent/config.json")


def test_load_invalid_config(tmp_path):
    """Test error on invalid config (bad data type)."""
    config_data = {
        "jobs": [
            {
                "name": "bad",
                "provider": "yahoo",
                "data_type": "invalid_type",
                "symbols": ["AAPL"],
            }
        ]
    }
    config_file = tmp_path / "bad_config.json"
    config_file.write_text(json.dumps(config_data))

    with pytest.raises(ValueError, match="Invalid configuration"):
        load_config(config_file)


def test_load_config_with_defaults(tmp_path):
    """Test that defaults are applied for missing optional fields."""
    config_data = {
        "jobs": [
            {
                "name": "minimal",
                "provider": "yahoo",
                "data_type": "eod_prices",
                "symbols": ["MSFT"],
            }
        ]
    }
    config_file = tmp_path / "minimal.json"
    config_file.write_text(json.dumps(config_data))

    config = load_config(config_file)
    assert config.output_dir == "./data"
    assert config.storage_format == StorageFormat.PARQUET
    assert config.log_level == "INFO"
    assert config.max_workers == 4
    job = config.jobs[0]
    assert job.refresh_mode is None
    assert job.overlap_days == 14
    assert job.lookback_days is None
    assert job.exclude_partial_today is True
    assert job.settle_tz == "America/New_York"
    assert job.settle_after == "17:00"
    assert job.allow_shrink is False


def test_realtime_quote_job_rejected():
    """DownloadJob rejects data_type=REALTIME_QUOTE."""
    with pytest.raises(ValidationError, match="realtime_quote"):
        DownloadJob(
            name="rt",
            provider="eodhd",
            data_type=DataType.REALTIME_QUOTE,
            symbols=["AAPL"],
        )


def test_invalid_settle_tz_and_settle_after_rejected():
    """DownloadJob rejects invalid IANA timezone and invalid settle_after strings."""
    with pytest.raises(ValidationError, match="settle_tz"):
        DownloadJob(
            name="bad_tz",
            provider="yahoo",
            data_type=DataType.EOD_PRICES,
            symbols=["AAPL"],
            settle_tz="Not/A_Zone",
        )

    for bad_time in ("25:00", "17:60", "24:01", "5pm", ""):
        with pytest.raises(ValidationError, match="settle_after"):
            DownloadJob(
                name="bad_time",
                provider="yahoo",
                data_type=DataType.EOD_PRICES,
                symbols=["AAPL"],
                settle_after=bad_time,
            )

    # Valid values including "24:00"
    job = DownloadJob(
        name="crypto",
        provider="eodhd",
        data_type=DataType.EOD_PRICES,
        symbols=["BTC-USD.CC"],
        settle_tz="UTC",
        settle_after="24:00",
    )
    assert job.settle_after == "24:00"


def test_numeric_constraints():
    """overlap_days >= 0, lookback_days > 0, max_workers >= 1."""
    with pytest.raises(ValidationError):
        DownloadJob(
            name="neg_overlap",
            provider="yahoo",
            data_type=DataType.EOD_PRICES,
            symbols=["AAPL"],
            overlap_days=-1,
        )
    with pytest.raises(ValidationError):
        DownloadJob(
            name="zero_lookback",
            provider="yahoo",
            data_type=DataType.EOD_PRICES,
            symbols=["AAPL"],
            lookback_days=0,
        )
    with pytest.raises(ValidationError):
        AppConfig(max_workers=0)


def test_v01_example_config_still_loads():
    """The repository's v0.1 configs/example_config.json loads cleanly in v0.2."""
    repo_root = Path(__file__).resolve().parent.parent
    example = repo_root / "configs" / "example_config.json"
    config = load_config(example)
    assert len(config.jobs) == 4
    assert config.max_workers == 4
    assert all(j.refresh_mode is None for j in config.jobs)
