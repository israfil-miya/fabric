# Integration 2: Great Expectations + Discord Bot

Runs Great Expectations (`1.x`) validation suites over Fabric Gold/Silver Audit snapshots synced to Coolify TimescaleDB (`gx_fact_taxi_daily`, `gx_fact_air_quality_daily_*`, `gx_fact_fx_daily`, `gx_etl_run_log`, `gx_silver_*_quality_audit`) plus live weather (`nyc_weather_hourly`), triggered directly from Discord. The deployed Docker image uses TimescaleDB and does not contain CSV snapshots. Local CLI runs can use CSVs when available with `--source csv`; missing required tables are reported as an incomplete/failed run.

## Discord Commands

- `!dq` (or `!dq strict`): Validates all datasets with a 98% PM2.5 coverage SLA (`mostly=0.98`), surfacing the 24 genuine low-coverage dates in `fact_air_quality_daily_citywide` as an explainable failure alongside passing checks.
- `!dq baseline`: Uses a 95% PM2.5 coverage threshold matching the 4-sensor/75% eligibility window (`100% PASS`).
- `!dq <target>`: Run a single suite (`taxi`, `air_quality`, `fx`, `audit`, or `weather`).
- Interactive buttons (`Re-run strict`, `Re-run baseline`) are attached when citywide air quality is included, and `/dq` slash commands work as well.

## Deploy on Coolify

1. Create your bot at [discord.com/developers/applications](https://discord.com/developers/applications) (*Bot -> Reset Token*, enable **Message Content Intent** under *Privileged Gateway Intents*, and invite it with **Send Messages**, **Embed Links**, and **Read Message History**).
2. In Coolify, create a **New Resource -> Public/Private Git Repository -> Docker Compose** with:
   - **Base Directory:** `/integrations`
   - **Docker Compose Location:** `/great-expectations-bot/docker-compose.yml`
3. Set Environment Variables:
   - `DISCORD_BOT_TOKEN`: your Discord bot token
   - `TSDB_HOST` (Coolify TimescaleDB host/IP), `TSDB_PORT=5432`, `TSDB_DB=nyc_analytics`, `TSDB_USER=postgres`, `TSDB_PASSWORD`
   - `TSDB_SSLMODE=prefer` (use `require` if your public endpoint requires TLS) and `DQ_SOURCE=tsdb`
4. In Fabric, create `lh_bronze/Files/_secrets/timescaledb.json` with `host`, `port`, `dbname`, `user`, `password`, and optional `sslmode` values for the same database. Create `lh_bronze/Files/_secrets/dropbox.json` with Dropbox OAuth `app_key`, `app_secret`, `refresh_token`, and optional `target_folder` (or a short-lived `access_token` for a temporary demo). Never commit these files or put secret values in notebook parameters.
5. Publish the new `nb_export_downstream` notebook and updated `pl_nyc_analytics_master` pipeline. Run the master pipeline once with `export_downstream=true`, `export_dropbox=true`, and `sync_timescaledb=true`. This creates/replaces all `gx_*` snapshots transactionally and UPSERTs `fabric_gold_daily`; do not run bot checks until it succeeds.
6. Deploy/restart the bot, then run `!dq` and `!dq weather` in Discord. Missing or empty required snapshots now fail visibly instead of returning a green report.

## Test CLI Locally (inside Python 3.12 container or venv)

```bash
python dq_runner.py --target all --mode baseline --source csv
```

Use `--source tsdb` to check the deployed data path. `--source auto` (the CLI default) uses TimescaleDB when host/password are configured and otherwise uses local CSV files; CSV files are not included in the container image.
