"""Tests for the command-line interface."""

from __future__ import annotations

import json

from finance_downloader.cli import build_parser, cmd_fetch, cmd_providers, cmd_run
from finance_downloader.core.models import (
    DownloadResult,
    ErrorCode,
    JobResult,
    RefreshMode,
)
from finance_downloader.core.registry import ProviderRegistry


def test_cli_fetch_flags_and_error_code_output(capsys, monkeypatch, tmp_path):
    """CLI fetch accepts --refresh-mode and --overlap-days and prints error_code on failure."""
    parser = build_parser()
    args = parser.parse_args(
        [
            "fetch",
            "--provider",
            "yahoo",
            "--symbols",
            "BAD",
            "--data-type",
            "eod_prices",
            "--refresh-mode",
            "rolling_overlap",
            "--overlap-days",
            "30",
            "--output-dir",
            str(tmp_path),
        ]
    )
    assert args.refresh_mode == "rolling_overlap"
    assert args.overlap_days == 30

    recorded: dict = {}

    class FakeRunner:
        def __init__(self, config, reg):
            pass

        def run_adhoc(self, **kwargs):
            recorded.update(kwargs)
            return JobResult(
                job_name="adhoc",
                provider="yahoo",
                data_type="eod_prices",
                total_symbols=1,
                failed=1,
                results=[
                    DownloadResult(
                        symbol="BAD",
                        success=False,
                        error_code=ErrorCode.SYMBOL_UNKNOWN,
                        error="HTTP 404 not found",
                    )
                ],
            )

        def run_all_jobs(self):
            return [
                JobResult(
                    job_name="j1",
                    provider="yahoo",
                    data_type="eod_prices",
                    total_symbols=1,
                    failed=1,
                    results=[
                        DownloadResult(
                            symbol="BAD",
                            success=False,
                            error_code=ErrorCode.PROVIDER_AUTH,
                            error="HTTP 401",
                        )
                    ],
                )
            ]

    monkeypatch.setattr("finance_downloader.cli.DownloadRunner", FakeRunner)
    monkeypatch.setattr("finance_downloader.cli._init_registry", lambda cfg=None: None)

    rc = cmd_fetch(args)
    assert rc == 1
    assert recorded["refresh_mode"] == RefreshMode.ROLLING_OVERLAP
    assert recorded["overlap_days"] == 30
    out = capsys.readouterr().out
    assert "BAD" in out
    assert "SYMBOL_UNKNOWN" in out

    cfg_file = tmp_path / "cfg.json"
    cfg_file.write_text(json.dumps({"jobs": []}))
    run_args = parser.parse_args(["run", "--config", str(cfg_file)])
    rc_run = cmd_run(run_args)
    assert rc_run == 1
    out_run = capsys.readouterr().out
    assert "BAD" in out_run
    assert "PROVIDER_AUTH" in out_run


def test_cli_providers_shows_which_providers_need_keys(capsys):
    """Keyed providers show Yes; FRED (keyless fallback), Yahoo and SEC EDGAR show No."""
    rc = cmd_providers(build_parser().parse_args(["providers"]))
    assert rc == 0
    rows = {
        parts[0]: parts[1]
        for parts in (line.split() for line in capsys.readouterr().out.splitlines())
        if len(parts) >= 2
    }
    for name in ("eodhd", "finnhub", "alpha_vantage", "databento"):
        assert rows[name] == "Yes", name
    for name in ("fred", "yahoo", "sec_edgar", "cftc", "treasury"):
        assert rows[name] == "No", name


def test_cli_fetch_loads_provider_api_key_from_default_env(monkeypatch, tmp_path):
    """fetch builds providers without api_key_env; they must still read their key variable."""
    monkeypatch.setenv("EODHD_API_KEY", "eodhd_fetch_default_key")
    monkeypatch.setattr("finance_downloader.cli.registry", ProviderRegistry())
    seen: dict = {}

    class FakeRunner:
        def __init__(self, config, reg):
            seen["api_key"] = reg.get_provider("eodhd").api_key

        def run_adhoc(self, **kwargs):
            return JobResult(
                job_name="adhoc", provider="eodhd", data_type="eod_prices", total_symbols=0
            )

    monkeypatch.setattr("finance_downloader.cli.DownloadRunner", FakeRunner)
    args = build_parser().parse_args(
        ["fetch", "--provider", "eodhd", "--symbols", "SPY.US", "--data-type", "eod_prices",
         "--output-dir", str(tmp_path)]
    )
    assert cmd_fetch(args) == 0
    assert seen["api_key"] == "eodhd_fetch_default_key"

def test_cli_fetch_loads_dotenv_from_working_directory(monkeypatch, tmp_path):
    """A key that exists only in ./.env must reach providers built by fetch."""
    (tmp_path / ".env").write_text("EODHD_API_KEY=eodhd_dotenv_only_key\n", encoding="utf-8")
    monkeypatch.setenv("EODHD_API_KEY", "placeholder")
    monkeypatch.delenv("EODHD_API_KEY")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("finance_downloader.cli.registry", ProviderRegistry())
    seen: dict = {}

    class FakeRunner:
        def __init__(self, config, reg):
            seen["api_key"] = reg.get_provider("eodhd").api_key

        def run_adhoc(self, **kwargs):
            return JobResult(
                job_name="adhoc", provider="eodhd", data_type="eod_prices", total_symbols=0
            )

    monkeypatch.setattr("finance_downloader.cli.DownloadRunner", FakeRunner)
    args = build_parser().parse_args(
        ["fetch", "--provider", "eodhd", "--symbols", "SPY.US", "--data-type", "eod_prices",
         "--output-dir", str(tmp_path)]
    )
    assert cmd_fetch(args) == 0
    assert seen["api_key"] == "eodhd_dotenv_only_key"
