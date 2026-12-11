# Overnight Scheduling & Operations (`ops/`)

This directory contains example scheduler configurations for running [`configs/macro_daily.json`](../configs/macro_daily.json) once per US trading day:

- [`finance-download.plist`](finance-download.plist) — macOS `launchd` LaunchAgent
- [`finance-download.service`](finance-download.service) + [`finance-download.timer`](finance-download.timer) — Linux `systemd` user unit & timer
- [`finance-download.cron`](finance-download.cron) — POSIX `cron` example

All three are documentation templates; any scheduler that invokes `finance-download run --config <path>` works.

---

## 1. The Overnight Manifest (`configs/macro_daily.json`)

`configs/macro_daily.json` refreshes six dataset groups into `./data/macro/`:

| Job | Provider / Type | Refresh Settings |
|---|---|---|
| `eodhd_indices_fx_vol_yields` | `eodhd` / `eod_prices` | `rolling_overlap`, `overlap_days: 14`, `lookback_days: 800` |
| `eodhd_crypto` | `eodhd` / `eod_prices` | `rolling_overlap`, `overlap_days: 14`, `lookback_days: 800`, `settle_tz: "UTC"`, `settle_after: "24:00"` |
| `eodhd_etfs` | `eodhd` / `eod_prices` | `full`, `lookback_days: 800` (propagates ex-dividend `adjusted_close` restatements) |
| `fred_macro_rates_credit_liquidity` | `fred` / `economic` | provider default (`full`) |
| `cftc_cot_weekly` | `cftc` / `positioning` | provider default (`full`) |
| `us_treasury_curve` | `treasury` / `yield_curve` | provider default (`rolling_overlap`), `overlap_days: 30` |

- **FRED:** Works without an API key (keyless CSV, 30 req/min). Setting `FRED_API_KEY` switches to the JSON API (120 req/min) and is recommended for larger series lists.
- **Optional economic calendar:** If you have a paid Finnhub or EODHD calendar plan, add a job to your copy of the manifest:

```json
{
  "name": "economic_calendar",
  "provider": "eodhd",
  "data_type": "economic_calendar",
  "symbols": ["economic_calendar"],
  "refresh_mode": "full",
  "lookback_days": 7,
  "lookahead_days": 14,
  "output_subdir": "macro/calendar"
}
```

---

## 2. API Keys & `.env` Discovery

`finance-download run` loads `.env` from the **config file's directory** (`configs/.env`) first, falling back to the **working directory** (repository root `.env`). Variables already exported in the environment always win.

Because `launchd` and `systemd` default to `/` (or `$HOME`) rather than the repository directory, the example `plist`, `service`, and `cron` entries all set `WorkingDirectory` (or `cd`) to the repository root so a root `.env` file is picked up automatically. Alternatively, place your keys in `configs/.env`.

Make sure the `logs/` directory exists before enabling any scheduler (`mkdir -p logs`), and replace every `/ABSOLUTE/PATH/TO/finance-data-download` placeholder with your actual checkout path.

---

## 3. Timing Rule & Host Timezones

Run once per US trading day **after** both:

1. **17:00 ET** (`America/New_York`), the default `settle_after` cutoff for US equities, ETFs, and US Treasury yields.
2. **15:30 ET on Fridays**, when the CFTC publishes weekly Commitments of Traders data.

Allow at least a 30-minute margin (for example **18:30 ET**).

### `launchd` Host Timezone Equivalents

`launchd`'s `StartCalendarInterval` evaluates in the **machine's local timezone**. When 18:30 ET falls past local midnight, shift `Weekday` forward by one day (`1` = Monday … `6` = Saturday):

| Host Timezone | Local Time | `Weekday` Values | Equivalent ET (across US/EU DST weeks) |
|---|---|---|---|
| `America/New_York` | `18:30` | `1`–`5` (Mon–Fri) | 18:30 ET |
| `Europe/London` | `23:30` | `1`–`5` (Mon–Fri) | 18:30 or 19:30 ET |
| `Europe/Athens` | `00:30` | `2`–`6` (Tue–Sat) | 17:30 or 18:30 ET |

- **DST:** US and European clocks shift on different dates; the times above stay strictly after 17:00 ET in every week of the year.
- **Crypto (24/7):** `eodhd_crypto` uses `settle_tz: "UTC"` and `settle_after: "24:00"`, keeping the previous completed UTC day and dropping the partial current UTC day.
- **US federal holidays:** In weeks with a US federal holiday, CFTC publishes on the following Monday; the next scheduled run picks it up automatically.
- **Missed runs:** If a Mac is asleep at the scheduled time, `launchd` runs the missed job once on wake (`systemd` achieves the same via `Persistent=true`). Because refreshes are idempotent and guarded by per-dataset file locks, catch-up runs are safe even while `DataClient` is reading the cache.

---

## 4. Installing & Removing

### macOS (`launchd`)

1. Copy and edit the template, replacing `/ABSOLUTE/PATH/TO/finance-data-download` and adjusting `StartCalendarInterval` for your local timezone:

```bash
mkdir -p logs ~/Library/LaunchAgents
cp ops/finance-download.plist ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
# Edit ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
```

2. Validate syntax with `plutil`:

```bash
plutil -lint ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
```

3. Load (install) the LaunchAgent:

```bash
launchctl bootstrap gui/$UID ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
```

4. Trigger an immediate manual test run (optional):

```bash
launchctl kickstart -k gui/$UID/uk.co.signalsense.finance-download
```

5. Unload (remove) the LaunchAgent:

```bash
launchctl bootout gui/$UID ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
rm ~/Library/LaunchAgents/uk.co.signalsense.finance-download.plist
```

### Linux (`systemd --user`)

1. Copy both unit files, replace `/ABSOLUTE/PATH/TO/finance-data-download`, and ensure `logs/` exists:

```bash
mkdir -p logs ~/.config/systemd/user
cp ops/finance-download.service ops/finance-download.timer ~/.config/systemd/user/
# Edit ~/.config/systemd/user/finance-download.service
```

2. Verify, enable, and start the timer:

```bash
systemd-analyze --user verify ~/.config/systemd/user/finance-download.service ~/.config/systemd/user/finance-download.timer
systemctl --user daemon-reload
systemctl --user enable --now finance-download.timer
systemctl --user list-timers finance-download.timer
```

3. Remove the timer:

```bash
systemctl --user disable --now finance-download.timer
rm ~/.config/systemd/user/finance-download.service ~/.config/systemd/user/finance-download.timer
systemctl --user daemon-reload
```

### POSIX `cron`

Edit `ops/finance-download.cron` with your absolute checkout path (and adjust for host timezone if your cron ignores `CRON_TZ`), then append it to your crontab:

```bash
mkdir -p logs
crontab -e
```
