"""Validation tests for configs/macro_daily.json, ops/ scheduler templates, and release version."""

from __future__ import annotations

import plistlib
import re
import shutil
import subprocess
from pathlib import Path

from finance_downloader import DataType, RefreshMode, __version__
from finance_downloader.config import load_config
from finance_downloader.core.models import AppConfig
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.core.storage import _sanitize_symbol

REPO_ROOT = Path(__file__).resolve().parent.parent
MANIFEST_PATH = REPO_ROOT / "configs" / "macro_daily.json"
OPS_DIR = REPO_ROOT / "ops"
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"


def test_macro_daily_manifest_loads_and_matches_spec():
    config = load_config(MANIFEST_PATH)
    assert isinstance(config, AppConfig)
    assert config.jobs

    reg = ProviderRegistry()
    reg.discover_providers()

    placeholder_re = re.compile(r"\b(todo|tbd|placeholder|example|changeme)\b", re.IGNORECASE)
    jobs_by_name = {job.name: job for job in config.jobs}
    assert len(jobs_by_name) == len(config.jobs), "Job names in macro_daily.json must be unique"

    seen_storage_keys: set[tuple[str, str, DataType]] = set()
    for job in config.jobs:
        provider_cls = reg.get_provider_class(job.provider)
        assert job.data_type in provider_cls.supported_data_types
        assert job.symbols, f"Job {job.name} must have non-empty symbols"
        assert len(set(job.symbols)) == len(job.symbols), f"Duplicate symbols in {job.name}"
        for sym in job.symbols:
            assert sym.strip() == sym and sym, f"Blank symbol in {job.name}"
            assert not placeholder_re.search(sym), f"Placeholder symbol {sym!r} in {job.name}"
            key = (job.output_subdir.casefold(), _sanitize_symbol(sym).casefold(), job.data_type)
            assert key not in seen_storage_keys, f"Storage path collision for {job.name}:{sym}"
            seen_storage_keys.add(key)

    # Verify required jobs and settings from upgrade-spec-v0.3.md §4.1
    idx_job = jobs_by_name["eodhd_indices_fx_vol_yields"]
    assert idx_job.provider == "eodhd"
    assert idx_job.data_type == DataType.EOD_PRICES
    assert idx_job.refresh_mode == RefreshMode.ROLLING_OVERLAP
    assert idx_job.overlap_days == 14
    assert idx_job.lookback_days == 800

    crypto_job = jobs_by_name["eodhd_crypto"]
    assert crypto_job.provider == "eodhd"
    assert crypto_job.refresh_mode == RefreshMode.ROLLING_OVERLAP
    assert crypto_job.overlap_days == 14
    assert crypto_job.lookback_days == 800
    assert crypto_job.settle_tz == "UTC"
    assert crypto_job.settle_after == "24:00"

    etf_job = jobs_by_name["eodhd_etfs"]
    assert etf_job.provider == "eodhd"
    assert etf_job.refresh_mode == RefreshMode.FULL
    assert etf_job.lookback_days == 800
    assert set(etf_job.symbols) >= {
        "SPY", "RSP", "IWM", "IWD", "IWF", "XLI", "XLU", "TLT", "IEF", "HYG", "GLD",
    }

    fred_job = jobs_by_name["fred_macro_rates_credit_liquidity"]
    assert fred_job.provider == "fred"
    assert fred_job.data_type == DataType.ECONOMIC
    assert fred_job.refresh_mode is None  # uses provider default (full)
    assert set(fred_job.symbols) >= {
        "PAYEMS", "PCEPILFE", "ICSA", "GDPNOW", "WRESBAL", "WTREGEN",
    }

    cftc_job = jobs_by_name["cftc_cot_weekly"]
    assert cftc_job.provider == "cftc"
    assert cftc_job.data_type == DataType.POSITIONING
    assert cftc_job.refresh_mode is None  # uses provider default (full)
    assert cftc_job.symbols == [
        "gpe5-46if:13874A",
        "gpe5-46if:043602",
        "gpe5-46if:099741",
        "gpe5-46if:097741",
        "72hh-3qpy:088691",
        "72hh-3qpy:067651",
    ]

    treasury_job = jobs_by_name["us_treasury_curve"]
    assert treasury_job.provider == "treasury"
    assert treasury_job.data_type == DataType.YIELD_CURVE
    assert treasury_job.symbols == ["yield_curve"]
    assert treasury_job.overlap_days == 30


def test_launchd_plist_is_valid_and_uses_absolute_paths():
    plist_path = OPS_DIR / "finance-download.plist"
    raw = plist_path.read_bytes()
    data = plistlib.loads(raw)

    assert data["Label"]
    args = data["ProgramArguments"]
    assert args[0].startswith("/")
    assert args[0].endswith("/.venv/bin/finance-download")
    assert args[1:3] == ["run", "--config"]
    assert args[3].startswith("/")
    assert args[3].endswith("/configs/macro_daily.json")

    assert data["WorkingDirectory"].startswith("/")
    assert data["StandardOutPath"].startswith("/")
    assert data["StandardErrorPath"].startswith("/")

    intervals = data["StartCalendarInterval"]
    assert [entry["Weekday"] for entry in intervals] == [1, 2, 3, 4, 5]
    assert all((entry["Hour"], entry["Minute"]) == (18, 30) for entry in intervals)

    if shutil.which("plutil"):
        proc = subprocess.run(["plutil", "-lint", str(plist_path)], capture_output=True, text=True)
        assert proc.returncode == 0, proc.stdout + proc.stderr


def test_systemd_cron_and_ops_readme_exist_and_document_rules():
    service = (OPS_DIR / "finance-download.service").read_text(encoding="utf-8")
    timer = (OPS_DIR / "finance-download.timer").read_text(encoding="utf-8")
    cron = (OPS_DIR / "finance-download.cron").read_text(encoding="utf-8")
    readme = (OPS_DIR / "README.md").read_text(encoding="utf-8")

    assert "WorkingDirectory=/" in service
    assert "ExecStart=/" in service
    assert "configs/macro_daily.json" in service

    assert "OnCalendar=Mon..Fri 18:30:00 America/New_York" in timer
    assert "Persistent=true" in timer

    assert "configs/macro_daily.json" in cron
    assert "/.venv/bin/finance-download run" in cron

    for expected in (
        "America/New_York",
        "Europe/London",
        "Europe/Athens",
        "launchctl bootstrap",
        "launchctl bootout",
        "plutil -lint",
        "configs/.env",
        "WorkingDirectory",
        "systemctl --user",
    ):
        assert expected in readme, f"ops/README.md missing {expected!r}"


def test_package_version_is_0_3_0_in_pyproject_and_init():
    pyproject = PYPROJECT_PATH.read_text(encoding="utf-8")
    match = re.search(r'^version\s*=\s*"([^"]+)"', pyproject, re.MULTILINE)
    assert match is not None
    assert match.group(1) == "0.3.0"
    assert __version__ == "0.3.0"
