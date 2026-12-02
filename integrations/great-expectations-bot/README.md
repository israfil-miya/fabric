# Integration 2: Great Expectations + Discord Bot

Runs Great Expectations (`1.x`) validation suites over your exported Fabric Gold/Silver Audit CSVs (`integrations/data/*.csv`) and optionally your live Coolify TimescaleDB weather tables (`nyc_weather_hourly`, `weather_sync_log`), triggered directly from Discord.

## Discord Commands

- `!dq` (or `!dq strict`): Validates all datasets with a 98% PM2.5 coverage SLA (`mostly=0.98`), surfacing the 21 genuine low-coverage dates in `fact_air_quality_daily_citywide` as an explainable failure alongside passing checks.
- `!dq baseline`: Uses a 95% PM2.5 coverage threshold matching the 4-sensor/75% eligibility window (`100% PASS`).
- `!dq <target>`: Run a single suite (`taxi`, `air_quality`, `fx`, `audit`, or `weather`).
- Interactive buttons (`Strict (98% SLA)`, `Baseline (95% SLA)`, `Weather Live`) are also attached to every report message, and `/dq` slash commands work as well.

## Deploy on Coolify

1. Create your bot at [discord.com/developers/applications](https://discord.com/developers/applications) (*Bot -> Reset Token*, enable **Message Content Intent** under *Privileged Gateway Intents*, and invite it with **Send Messages**, **Embed Links**, and **Read Message History**).
2. In Coolify, create a **New Resource -> Public/Private Git Repository -> Docker Compose** with:
   - **Base Directory:** `/integrations`
   - **Docker Compose Location:** `/great-expectations-bot/docker-compose.yml`
3. Set Environment Variables:
   - `DISCORD_BOT_TOKEN`: your Discord bot token
   - *(Optional for live weather GX checks)* `TSDB_HOST` (your VPS IP or TimescaleDB host), `TSDB_PORT=5432`, `TSDB_DB=nyc_analytics`, `TSDB_USER=postgres`, `TSDB_PASSWORD`
4. Deploy and send `!dq` in your Discord channel.

## Test CLI Locally (inside Python 3.12 container or venv)

```bash
python dq_runner.py --target all --mode strict
```
