# Integration 1: Enriched NYC Weather + TimescaleDB + Grafana

This stack backfills historical NYC weather from `BACKFILL_START_DATE` (set `2025-01-01` in `.env` / Coolify to match the 21-month Fabric dataset) via the Open-Meteo Archive API, seeds `fabric_gold_daily` (`2025-01`..`2026-09`) plus historical OpenAQ hourly PM2.5, and runs a periodic Python sync job every 15 minutes (`SYNC_INTERVAL_SECONDS=900`) against the Open-Meteo Forecast API, ECB `USD/EUR` FX, and OpenAQ v3 PM2.5 readings. Enriched hourly and daily rows are upserted into TimescaleDB hypertables and visualized in Grafana, alongside a `grafana-image-renderer` sidecar for PNG panel rendering.

## Deploy on Coolify (Recommended)

1. Push the repository to GitHub.
2. In Coolify, add a **New Resource -> Docker Compose** connected to this repository, with:
   - **Base Directory:** `/integrations/weather-grafana`
   - **Docker Compose Location:** `/docker-compose.yml`
3. Set environment variables in Coolify:
   - `TSDB_PASSWORD`: strong PostgreSQL password
   - `GF_ADMIN_PASSWORD`: Grafana login password
   - `GF_SERVER_ROOT_URL`: your Coolify HTTPS URL for Grafana (for example `https://grafana.yourdomain.com`)
   - `GF_RENDERER_TOKEN`: non-default token shared between `grafana` and `renderer` (required by Grafana production settings)
   - `BACKFILL_START_DATE`: `2025-01-01` (Compose fallback is `2025-11-01`)
   - `OPENAQ_API_KEY`: optional OpenAQ v3 key for live PM2.5 enrichment
4. Expose Grafana (`3000`) to your Coolify domain, and keep TimescaleDB (`5432`) bound if your external Great Expectations service needs direct access.
5. Deploy! On first start, `weather_worker` seeds the Fabric Gold daily summary and historical PM2.5 data, backfills Open-Meteo weather through today, and begins polling every 15 minutes. Grafana auto-provisions the **NYC Enriched Weather Analytics** dashboard under **Dashboards -> NYC Weather Analytics**, and supports single-panel PNG exports via `/render/d-solo/...`.

## Run Locally with Docker

```bash
cd integrations/weather-grafana
cp .env.example .env
# Edit TSDB_PASSWORD, GF_ADMIN_PASSWORD, and GF_RENDERER_TOKEN in .env
docker compose up -d --build
```

Open Grafana at `http://localhost:3000`.
