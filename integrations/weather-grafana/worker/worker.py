import argparse
import csv
import io
import os
import signal
import sys
import time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg
import requests

NYC_TZ = ZoneInfo("America/New_York")
NYC_LAT = float(os.getenv("NYC_LAT", "40.7128"))
NYC_LON = float(os.getenv("NYC_LON", "-74.0060"))
BACKFILL_START_DATE = os.getenv("BACKFILL_START_DATE", "2024-01-01")
SYNC_INTERVAL_SECONDS = int(os.getenv("SYNC_INTERVAL_SECONDS", "900"))
OPENAQ_API_KEY = os.getenv("OPENAQ_API_KEY", "").strip()
OPENAQ_SENSOR_IDS = [673, 1097, 1102, 1103, 1152, 1128, 1145, 1146]

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ECB_LATEST_URL = "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A"

HOURLY_VARS = (
    "temperature_2m,relative_humidity_2m,apparent_temperature,"
    "precipitation,rain,snowfall,weather_code,cloud_cover,"
    "pressure_msl,wind_speed_10m,wind_gusts_10m,is_day"
)
DAILY_VARS = (
    "weather_code,temperature_2m_max,temperature_2m_min,temperature_2m_mean,"
    "apparent_temperature_max,apparent_temperature_min,"
    "precipitation_sum,precipitation_hours,wind_speed_10m_max,wind_gusts_10m_max"
)

WMO_CODES = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    56: "Light freezing drizzle",
    57: "Dense freezing drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    66: "Light freezing rain",
    67: "Heavy freezing rain",
    71: "Slight snow",
    73: "Moderate snow",
    75: "Heavy snow",
    77: "Snow grains",
    80: "Slight rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    85: "Slight snow showers",
    86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm with slight hail",
    99: "Thunderstorm with heavy hail",
}

_STOP_REQUESTED = False


def _handle_signal(signum, _frame):
    global _STOP_REQUESTED
    print(f"Received signal {signum}; shutting down after current cycle.")
    _STOP_REQUESTED = True


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


def db_connect_kwargs() -> dict:
    return {
        "host": os.getenv("TSDB_HOST", "timescaledb"),
        "port": int(os.getenv("TSDB_PORT", "5432")),
        "dbname": os.getenv("TSDB_DB", "nyc_analytics"),
        "user": os.getenv("TSDB_USER", "postgres"),
        "password": os.getenv("TSDB_PASSWORD", "postgres"),
    }


def ensure_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS nyc_weather_hourly (
                observed_at TIMESTAMPTZ NOT NULL PRIMARY KEY,
                local_date DATE NOT NULL,
                local_hour SMALLINT NOT NULL,
                temperature_2m_c DOUBLE PRECISION,
                apparent_temperature_c DOUBLE PRECISION,
                feels_like_delta_c DOUBLE PRECISION,
                relative_humidity_pct DOUBLE PRECISION,
                precipitation_mm DOUBLE PRECISION,
                rain_mm DOUBLE PRECISION,
                snowfall_cm DOUBLE PRECISION,
                weather_code INTEGER,
                weather_condition TEXT,
                cloud_cover_pct DOUBLE PRECISION,
                pressure_msl_hpa DOUBLE PRECISION,
                wind_speed_kmh DOUBLE PRECISION,
                wind_gusts_kmh DOUBLE PRECISION,
                is_day BOOLEAN,
                comfort_band TEXT NOT NULL,
                wind_dispersion_tier TEXT NOT NULL,
                precip_tier TEXT NOT NULL,
                is_forecast BOOLEAN NOT NULL,
                ecb_usd_per_eur DOUBLE PRECISION,
                openaq_nyc_pm25_ugm3 DOUBLE PRECISION,
                openaq_active_sensors INTEGER,
                pm25_epa_category TEXT,
                source_api TEXT NOT NULL,
                ingested_at_utc TIMESTAMPTZ NOT NULL
            );
            """
        )
        cur.execute(
            "SELECT create_hypertable('nyc_weather_hourly', 'observed_at', if_not_exists => TRUE);"
        )
        cur.execute(
            "ALTER TABLE nyc_weather_hourly ADD COLUMN IF NOT EXISTS openaq_active_sensors INTEGER;"
        )
        cur.execute(
            "ALTER TABLE nyc_weather_hourly ADD COLUMN IF NOT EXISTS pm25_epa_category TEXT;"
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS nyc_weather_daily (
                local_date DATE NOT NULL PRIMARY KEY,
                weather_code INTEGER,
                weather_condition TEXT,
                temp_max_c DOUBLE PRECISION,
                temp_min_c DOUBLE PRECISION,
                temp_mean_c DOUBLE PRECISION,
                apparent_temp_max_c DOUBLE PRECISION,
                apparent_temp_min_c DOUBLE PRECISION,
                diurnal_temp_range_c DOUBLE PRECISION,
                precipitation_sum_mm DOUBLE PRECISION,
                precipitation_hours DOUBLE PRECISION,
                wind_speed_max_kmh DOUBLE PRECISION,
                wind_gusts_max_kmh DOUBLE PRECISION,
                precip_tier TEXT NOT NULL,
                is_forecast BOOLEAN NOT NULL,
                ecb_usd_per_eur DOUBLE PRECISION,
                openaq_daily_pm25_ugm3 DOUBLE PRECISION,
                pm25_epa_category TEXT,
                source_api TEXT NOT NULL,
                ingested_at_utc TIMESTAMPTZ NOT NULL
            );
            """
        )
        cur.execute(
            "ALTER TABLE nyc_weather_daily ADD COLUMN IF NOT EXISTS openaq_daily_pm25_ugm3 DOUBLE PRECISION;"
        )
        cur.execute(
            "ALTER TABLE nyc_weather_daily ADD COLUMN IF NOT EXISTS pm25_epa_category TEXT;"
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS fabric_gold_daily (
                local_date DATE NOT NULL PRIMARY KEY,
                date_key INTEGER NOT NULL,
                trip_count BIGINT NOT NULL,
                revenue_trip_count BIGINT NOT NULL,
                total_amount_usd DOUBLE PRECISION NOT NULL,
                net_total_amount_usd DOUBLE PRECISION NOT NULL,
                zero_distance_trips BIGINT NOT NULL,
                zero_distance_pct DOUBLE PRECISION,
                avg_distance_miles DOUBLE PRECISION,
                network_mean_pm25 DOUBLE PRECISION,
                eligible_sensor_count BIGINT NOT NULL,
                usd_per_eur_rate DOUBLE PRECISION,
                eur_per_usd_rate DOUBLE PRECISION,
                loaded_at_utc TIMESTAMPTZ NOT NULL
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS weather_sync_log (
                run_id BIGSERIAL PRIMARY KEY,
                run_started_utc TIMESTAMPTZ NOT NULL,
                run_finished_utc TIMESTAMPTZ NOT NULL,
                sync_mode TEXT NOT NULL,
                hourly_rows_upserted INTEGER NOT NULL,
                daily_rows_upserted INTEGER NOT NULL,
                ecb_usd_per_eur DOUBLE PRECISION,
                openaq_nyc_pm25_ugm3 DOUBLE PRECISION,
                status TEXT NOT NULL,
                error_message TEXT
            );
            """
        )
    conn.commit()


def classify_comfort(temp_c: float | None) -> str:
    if temp_c is None:
        return "Unknown"
    if temp_c < 0:
        return "Freezing (<0C)"
    if temp_c < 10:
        return "Cold (0-10C)"
    if temp_c < 18:
        return "Cool (10-18C)"
    if temp_c < 25:
        return "Mild (18-25C)"
    if temp_c < 30:
        return "Warm (25-30C)"
    return "Hot (>=30C)"


def classify_wind(wind_kmh: float | None) -> str:
    if wind_kmh is None:
        return "Unknown"
    if wind_kmh < 8:
        return "Calm (<8 km/h)"
    if wind_kmh < 20:
        return "Moderate (8-20 km/h)"
    if wind_kmh < 35:
        return "Breezy (20-35 km/h)"
    return "High Wind (>=35 km/h)"


def classify_precip(precip_mm: float | None) -> str:
    if precip_mm is None or precip_mm <= 0:
        return "Dry"
    if precip_mm < 2.5:
        return "Light"
    if precip_mm < 10.0:
        return "Moderate"
    return "Heavy"


def classify_pm25_epa(pm25: float | None) -> str:
    if pm25 is None:
        return "Unavailable"
    if pm25 <= 9.0:
        return "Good (<=9.0)"
    if pm25 <= 35.4:
        return "Moderate (9.1-35.4)"
    return "Unhealthy (>35.4)"


def fetch_ecb_fx_map(target_dates: list[date]) -> dict[date, float]:
    """Fetch recent ECB EUR/USD rates and apply last-business-day carry-forward."""
    published: dict[date, float] = {}
    try:
        resp = requests.get(
            ECB_LATEST_URL,
            params={"lastNObservations": "30", "format": "csvdata"},
            timeout=15,
        )
        resp.raise_for_status()
        reader = csv.DictReader(io.StringIO(resp.text))
        for row in reader:
            d_str = row.get("TIME_PERIOD")
            val = row.get("OBS_VALUE")
            if d_str and val:
                published[date.fromisoformat(d_str)] = float(val)
    except Exception as exc:
        print(f"ECB enrichment skipped: {exc}")
        return {}

    if not published:
        return {}

    sorted_pub = sorted(published.items())
    result: dict[date, float] = {}
    for d in sorted(set(target_dates)):
        prior = [v for pub_d, v in sorted_pub if pub_d <= d]
        if prior:
            result[d] = prior[-1]
    return result


def fetch_openaq_hourly_map(start_utc: datetime, end_utc: datetime) -> dict[datetime, tuple[float, int]]:
    """Fetch confirmed-unflagged hourly PM2.5 across the 8 NYC AirNow sensors keyed by UTC hour."""
    if not OPENAQ_API_KEY:
        return {}
    headers = {"X-API-Key": OPENAQ_API_KEY}
    by_hour: dict[datetime, list[float]] = {}
    params = {
        "datetime_from": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "datetime_to": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "limit": 1000,
    }
    for sid in OPENAQ_SENSOR_IDS:
        try:
            resp = requests.get(
                f"https://api.openaq.org/v3/sensors/{sid}/hours",
                headers=headers,
                params=params,
                timeout=15,
            )
            if resp.status_code != 200:
                continue
            for row in resp.json().get("results") or []:
                cov = row.get("coverage") or {}
                flag_info = cov.get("flagInfo") or row.get("flagInfo") or {}
                # Require explicit unflagged confirmation matching Silver quality rules.
                if flag_info.get("hasFlags") is not False:
                    continue
                val = row.get("value")
                period = row.get("period") or {}
                dt_from = (period.get("datetimeFrom") or {}).get("utc")
                if isinstance(val, (int, float)) and val >= 0 and dt_from:
                    ts = datetime.fromisoformat(dt_from.replace("Z", "+00:00")).replace(
                        minute=0, second=0, microsecond=0
                    )
                    by_hour.setdefault(ts, []).append(float(val))
        except Exception:
            continue

    return {
        ts: (round(sum(vals) / len(vals), 2), len(vals))
        for ts, vals in by_hour.items()
        if vals
    }


def fetch_open_meteo(url: str, params: dict) -> dict:
    for attempt in range(1, 4):
        try:
            resp = requests.get(url, params=params, timeout=30)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.json()
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2 * attempt)
    raise RuntimeError("Unreachable retry loop")


def parse_hourly_rows(
    payload: dict,
    source_api: str,
    now_ny: datetime,
    ingested_at_utc: datetime,
    ecb_fx_map: dict[date, float],
    openaq_hourly_map: dict[datetime, tuple[float, int]],
) -> list[tuple]:
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    seen_local = set()
    rows_by_utc = {}
    for idx, ts_str in enumerate(times):
        fold = 1 if ts_str in seen_local else 0
        seen_local.add(ts_str)
        local_dt = datetime.fromisoformat(ts_str).replace(tzinfo=NYC_TZ, fold=fold)
        observed_utc = local_dt.astimezone(timezone.utc)
        temp_c = hourly["temperature_2m"][idx]
        app_c = hourly["apparent_temperature"][idx]
        precip_mm = hourly["precipitation"][idx]
        wmo = hourly["weather_code"][idx]
        wind_kmh = hourly["wind_speed_10m"][idx]
        is_day_val = hourly["is_day"][idx]
        is_fcst = observed_utc > now_ny.astimezone(timezone.utc)

        feels_delta = (
            round(app_c - temp_c, 2)
            if temp_c is not None and app_c is not None
            else None
        )
        pm25_val, active_sensors = openaq_hourly_map.get(observed_utc, (None, None))
        ecb_val = ecb_fx_map.get(local_dt.date()) if not is_fcst else None
        rows_by_utc[observed_utc] = (
            observed_utc,
            local_dt.date(),
            local_dt.hour,
            temp_c,
            app_c,
            feels_delta,
            hourly["relative_humidity_2m"][idx],
            precip_mm,
            hourly["rain"][idx],
            hourly["snowfall"][idx],
            wmo,
            WMO_CODES.get(wmo, f"WMO {wmo}") if wmo is not None else "Unknown",
            hourly["cloud_cover"][idx],
            hourly["pressure_msl"][idx],
            wind_kmh,
            hourly["wind_gusts_10m"][idx],
            bool(is_day_val) if is_day_val is not None else None,
            classify_comfort(temp_c),
            classify_wind(wind_kmh),
            classify_precip(precip_mm),
            is_fcst,
            ecb_val,
            pm25_val if not is_fcst else None,
            active_sensors if not is_fcst else None,
            classify_pm25_epa(pm25_val) if not is_fcst and pm25_val is not None else None,
            source_api,
            ingested_at_utc,
        )
    return list(rows_by_utc.values())


def parse_daily_rows(
    payload: dict,
    source_api: str,
    today_ny: date,
    ingested_at_utc: datetime,
    ecb_fx_map: dict[date, float],
    openaq_daily_map: dict[date, float],
) -> list[tuple]:
    daily = payload.get("daily") or {}
    dates = daily.get("time") or []
    rows = []
    for idx, d_str in enumerate(dates):
        d_obj = date.fromisoformat(d_str)
        tmax = daily["temperature_2m_max"][idx]
        tmin = daily["temperature_2m_min"][idx]
        wmo = daily["weather_code"][idx]
        psum = daily["precipitation_sum"][idx]
        is_fcst = d_obj > today_ny

        diurnal_range = (
            round(tmax - tmin, 2) if tmax is not None and tmin is not None else None
        )
        pm25_day = openaq_daily_map.get(d_obj) if not is_fcst else None
        ecb_day = ecb_fx_map.get(d_obj) if not is_fcst else None
        rows.append(
            (
                d_obj,
                wmo,
                WMO_CODES.get(wmo, f"WMO {wmo}") if wmo is not None else "Unknown",
                tmax,
                tmin,
                daily["temperature_2m_mean"][idx],
                daily["apparent_temperature_max"][idx],
                daily["apparent_temperature_min"][idx],
                diurnal_range,
                psum,
                daily["precipitation_hours"][idx],
                daily["wind_speed_10m_max"][idx],
                daily["wind_gusts_10m_max"][idx],
                classify_precip(psum),
                is_fcst,
                ecb_day,
                pm25_day,
                classify_pm25_epa(pm25_day) if pm25_day is not None else None,
                source_api,
                ingested_at_utc,
            )
        )
    return rows


def upsert_weather(conn: psycopg.Connection, hourly_rows: list[tuple], daily_rows: list[tuple]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO nyc_weather_hourly (
                observed_at, local_date, local_hour,
                temperature_2m_c, apparent_temperature_c, feels_like_delta_c,
                relative_humidity_pct, precipitation_mm, rain_mm, snowfall_cm,
                weather_code, weather_condition, cloud_cover_pct, pressure_msl_hpa,
                wind_speed_kmh, wind_gusts_kmh, is_day,
                comfort_band, wind_dispersion_tier, precip_tier, is_forecast,
                ecb_usd_per_eur, openaq_nyc_pm25_ugm3, openaq_active_sensors, pm25_epa_category,
                source_api, ingested_at_utc
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (observed_at) DO UPDATE SET
                temperature_2m_c = EXCLUDED.temperature_2m_c,
                apparent_temperature_c = EXCLUDED.apparent_temperature_c,
                feels_like_delta_c = EXCLUDED.feels_like_delta_c,
                relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                precipitation_mm = EXCLUDED.precipitation_mm,
                rain_mm = EXCLUDED.rain_mm,
                snowfall_cm = EXCLUDED.snowfall_cm,
                weather_code = EXCLUDED.weather_code,
                weather_condition = EXCLUDED.weather_condition,
                cloud_cover_pct = EXCLUDED.cloud_cover_pct,
                pressure_msl_hpa = EXCLUDED.pressure_msl_hpa,
                wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                wind_gusts_kmh = EXCLUDED.wind_gusts_kmh,
                is_day = EXCLUDED.is_day,
                comfort_band = EXCLUDED.comfort_band,
                wind_dispersion_tier = EXCLUDED.wind_dispersion_tier,
                precip_tier = EXCLUDED.precip_tier,
                is_forecast = EXCLUDED.is_forecast,
                ecb_usd_per_eur = COALESCE(EXCLUDED.ecb_usd_per_eur, nyc_weather_hourly.ecb_usd_per_eur),
                openaq_nyc_pm25_ugm3 = COALESCE(EXCLUDED.openaq_nyc_pm25_ugm3, nyc_weather_hourly.openaq_nyc_pm25_ugm3),
                openaq_active_sensors = COALESCE(EXCLUDED.openaq_active_sensors, nyc_weather_hourly.openaq_active_sensors),
                pm25_epa_category = COALESCE(EXCLUDED.pm25_epa_category, nyc_weather_hourly.pm25_epa_category),
                source_api = EXCLUDED.source_api,
                ingested_at_utc = EXCLUDED.ingested_at_utc;
            """,
            hourly_rows,
        )
        cur.executemany(
            """
            INSERT INTO nyc_weather_daily (
                local_date, weather_code, weather_condition,
                temp_max_c, temp_min_c, temp_mean_c,
                apparent_temp_max_c, apparent_temp_min_c, diurnal_temp_range_c,
                precipitation_sum_mm, precipitation_hours,
                wind_speed_max_kmh, wind_gusts_max_kmh, precip_tier,
                is_forecast, ecb_usd_per_eur, openaq_daily_pm25_ugm3, pm25_epa_category,
                source_api, ingested_at_utc
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (local_date) DO UPDATE SET
                weather_code = EXCLUDED.weather_code,
                weather_condition = EXCLUDED.weather_condition,
                temp_max_c = EXCLUDED.temp_max_c,
                temp_min_c = EXCLUDED.temp_min_c,
                temp_mean_c = EXCLUDED.temp_mean_c,
                apparent_temp_max_c = EXCLUDED.apparent_temp_max_c,
                apparent_temp_min_c = EXCLUDED.apparent_temp_min_c,
                diurnal_temp_range_c = EXCLUDED.diurnal_temp_range_c,
                precipitation_sum_mm = EXCLUDED.precipitation_sum_mm,
                precipitation_hours = EXCLUDED.precipitation_hours,
                wind_speed_max_kmh = EXCLUDED.wind_speed_max_kmh,
                wind_gusts_max_kmh = EXCLUDED.wind_gusts_max_kmh,
                precip_tier = EXCLUDED.precip_tier,
                is_forecast = EXCLUDED.is_forecast,
                ecb_usd_per_eur = COALESCE(EXCLUDED.ecb_usd_per_eur, nyc_weather_daily.ecb_usd_per_eur),
                openaq_daily_pm25_ugm3 = COALESCE(EXCLUDED.openaq_daily_pm25_ugm3, nyc_weather_daily.openaq_daily_pm25_ugm3),
                pm25_epa_category = COALESCE(EXCLUDED.pm25_epa_category, nyc_weather_daily.pm25_epa_category),
                source_api = EXCLUDED.source_api,
                ingested_at_utc = EXCLUDED.ingested_at_utc;
            """,
            daily_rows,
        )
    conn.commit()


def run_sync(conn: psycopg.Connection, force_backfill: bool = False) -> None:
    started_utc = datetime.now(timezone.utc)
    now_ny = started_utc.astimezone(NYC_TZ)
    today_ny = now_ny.date()
    mode = "INCREMENTAL"
    hourly_count = 0
    daily_count = 0
    ecb_rate = None
    openaq_pm25 = None

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), MIN(local_date) FROM nyc_weather_hourly;")
            existing_rows, min_date = cur.fetchone()

        need_backfill = force_backfill or existing_rows == 0 or (
            min_date is not None and min_date > date.fromisoformat(BACKFILL_START_DATE)
        )
        if need_backfill:
            mode = "BACKFILL_AND_LIVE"
            archive_end = (today_ny - timedelta(days=2)).isoformat()
            if archive_end >= BACKFILL_START_DATE:
                arch = fetch_open_meteo(
                    ARCHIVE_URL,
                    {
                        "latitude": NYC_LAT,
                        "longitude": NYC_LON,
                        "start_date": BACKFILL_START_DATE,
                        "end_date": archive_end,
                        "hourly": HOURLY_VARS,
                        "daily": DAILY_VARS,
                        "timezone": "America/New_York",
                    },
                )
                ah = parse_hourly_rows(arch, "open-meteo-archive", now_ny, started_utc, {}, {})
                ad = parse_daily_rows(arch, "open-meteo-archive", today_ny, started_utc, {}, {})
                upsert_weather(conn, ah, ad)
                hourly_count += len(ah)
                daily_count += len(ad)
                print(f"Backfilled archive {BACKFILL_START_DATE}..{archive_end}: {len(ah)} hourly, {len(ad)} daily rows")

        fcst = fetch_open_meteo(
            FORECAST_URL,
            {
                "latitude": NYC_LAT,
                "longitude": NYC_LON,
                "past_days": 7,
                "forecast_days": 2,
                "hourly": HOURLY_VARS,
                "daily": DAILY_VARS,
                "timezone": "America/New_York",
            },
        )
        recent_dates = [today_ny - timedelta(days=i) for i in range(8)]
        ecb_fx_map = fetch_ecb_fx_map(recent_dates)
        openaq_hourly_map = fetch_openaq_hourly_map(
            started_utc - timedelta(days=7),
            started_utc,
        )
        by_day_pm25: dict[date, list[float]] = {}
        for ts_utc, (pm_val, _) in openaq_hourly_map.items():
            by_day_pm25.setdefault(ts_utc.astimezone(NYC_TZ).date(), []).append(pm_val)
        openaq_daily_map = {
            d: round(sum(vals) / len(vals), 2)
            for d, vals in by_day_pm25.items()
            if vals
        }

        ecb_rate = ecb_fx_map.get(today_ny)
        if openaq_hourly_map:
            latest_ts = max(openaq_hourly_map)
            openaq_pm25 = openaq_hourly_map[latest_ts][0]

        fh = parse_hourly_rows(fcst, "open-meteo-forecast", now_ny, started_utc, ecb_fx_map, openaq_hourly_map)
        fd = parse_daily_rows(fcst, "open-meteo-forecast", today_ny, started_utc, ecb_fx_map, openaq_daily_map)
        upsert_weather(conn, fh, fd)
        hourly_count += len(fh)
        daily_count += len(fd)

        finished_utc = datetime.now(timezone.utc)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO weather_sync_log (
                    run_started_utc, run_finished_utc, sync_mode,
                    hourly_rows_upserted, daily_rows_upserted,
                    ecb_usd_per_eur, openaq_nyc_pm25_ugm3, status, error_message
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (started_utc, finished_utc, mode, hourly_count, daily_count, ecb_rate, openaq_pm25, "SUCCEEDED", None),
            )
        conn.commit()
        print(
            f"[{finished_utc.isoformat()}] {mode} SUCCEEDED: "
            f"hourly={hourly_count}, daily={daily_count}, ecb={ecb_rate}, pm25={openaq_pm25}"
        )
    except Exception as exc:
        conn.rollback()
        finished_utc = datetime.now(timezone.utc)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO weather_sync_log (
                    run_started_utc, run_finished_utc, sync_mode,
                    hourly_rows_upserted, daily_rows_upserted,
                    ecb_usd_per_eur, openaq_nyc_pm25_ugm3, status, error_message
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (started_utc, finished_utc, mode, hourly_count, daily_count, ecb_rate, openaq_pm25, "FAILED", str(exc)[:500]),
            )
        conn.commit()
        raise


def wait_for_db() -> psycopg.Connection:
    kwargs = db_connect_kwargs()
    for attempt in range(1, 31):
        try:
            return psycopg.connect(**kwargs)
        except Exception as exc:
            print(f"Waiting for TimescaleDB ({attempt}/30): {exc}")
            time.sleep(2)
    raise RuntimeError("Could not connect to TimescaleDB after 30 attempts.")


def _opt_float(val: str | None) -> float | None:
    if val is None or val.strip() == "":
        return None
    return float(val)


def seed_fabric_gold_daily(conn: psycopg.Connection) -> int:
    seed_dir = os.path.join(os.path.dirname(__file__), "seed_data")
    fact_path = os.path.join(seed_dir, "fact_taxi_air_quality_daily.csv")
    fx_path = os.path.join(seed_dir, "fact_fx_daily.csv")
    if not os.path.exists(fact_path):
        return 0

    fx_by_dk: dict[int, tuple[float | None, float | None]] = {}
    if os.path.exists(fx_path):
        with open(fx_path, "r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r.get("currency_pair") == "EUR/USD" and r.get("date_key"):
                    fx_by_dk[int(r["date_key"])] = (
                        _opt_float(r.get("usd_per_eur_rate")),
                        _opt_float(r.get("eur_per_usd_rate")),
                    )

    now_utc = datetime.now(timezone.utc)
    rows = []
    with open(fact_path, "r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            dk = int(r["date_key"])
            d_str = f"{dk // 10000:04d}-{(dk // 100) % 100:02d}-{dk % 100:02d}"
            usd_per_eur, eur_per_usd = fx_by_dk.get(dk, (None, None))
            rows.append(
                (
                    date.fromisoformat(d_str),
                    dk,
                    int(r["trip_count"]),
                    int(r["revenue_trip_count"]),
                    float(r["total_amount_usd"]),
                    float(r["net_total_amount_usd"]),
                    int(r["zero_distance_trips"]),
                    _opt_float(r.get("zero_distance_pct")),
                    _opt_float(r.get("avg_distance_miles")),
                    _opt_float(r.get("network_mean_pm25")),
                    int(r["eligible_sensor_count"]),
                    usd_per_eur,
                    eur_per_usd,
                    now_utc,
                )
            )

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO fabric_gold_daily (
                local_date, date_key, trip_count, revenue_trip_count,
                total_amount_usd, net_total_amount_usd, zero_distance_trips,
                zero_distance_pct, avg_distance_miles, network_mean_pm25,
                eligible_sensor_count, usd_per_eur_rate, eur_per_usd_rate, loaded_at_utc
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (local_date) DO UPDATE SET
                trip_count = EXCLUDED.trip_count,
                revenue_trip_count = EXCLUDED.revenue_trip_count,
                total_amount_usd = EXCLUDED.total_amount_usd,
                net_total_amount_usd = EXCLUDED.net_total_amount_usd,
                zero_distance_trips = EXCLUDED.zero_distance_trips,
                zero_distance_pct = EXCLUDED.zero_distance_pct,
                avg_distance_miles = EXCLUDED.avg_distance_miles,
                network_mean_pm25 = EXCLUDED.network_mean_pm25,
                eligible_sensor_count = EXCLUDED.eligible_sensor_count,
                usd_per_eur_rate = EXCLUDED.usd_per_eur_rate,
                eur_per_usd_rate = EXCLUDED.eur_per_usd_rate,
                loaded_at_utc = EXCLUDED.loaded_at_utc;
            """,
            rows,
        )
    conn.commit()
    print(f"Seeded fabric_gold_daily: {len(rows)} historical rows")
    return len(rows)


def enrich_historical_from_seed(conn: psycopg.Connection) -> None:
    """Backfill historical OpenAQ PM2.5 and ECB FX onto 2024-01..2026-09 weather rows."""
    seed_dir = os.path.join(os.path.dirname(__file__), "seed_data")
    aq_hourly_path = os.path.join(seed_dir, "fact_air_quality_hourly_citywide.csv")
    fx_path = os.path.join(seed_dir, "fact_fx_daily.csv")

    if os.path.exists(aq_hourly_path):
        aq_rows = []
        with open(aq_hourly_path, "r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                pm = _opt_float(r.get("hourly_network_mean_pm25"))
                if pm is None:
                    continue
                aq_rows.append(
                    (
                        date.fromisoformat(r["local_date"]),
                        int(r["local_hour"]),
                        round(pm, 2),
                        int(r["available_sensor_count"]),
                        classify_pm25_epa(pm),
                    )
                )
        if aq_rows:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE TEMP TABLE tmp_aq_hourly (
                        local_date DATE,
                        local_hour SMALLINT,
                        pm25 DOUBLE PRECISION,
                        sensors INTEGER,
                        epa_cat TEXT
                    ) ON COMMIT DROP;
                    """
                )
                cur.executemany(
                    "INSERT INTO tmp_aq_hourly VALUES (%s, %s, %s, %s, %s);",
                    aq_rows,
                )
                cur.execute(
                    """
                    UPDATE nyc_weather_hourly AS w
                    SET openaq_nyc_pm25_ugm3 = t.pm25,
                        openaq_active_sensors = t.sensors,
                        pm25_epa_category = t.epa_cat
                    FROM tmp_aq_hourly AS t
                    WHERE w.local_date = t.local_date
                      AND w.local_hour = t.local_hour
                      AND w.openaq_nyc_pm25_ugm3 IS NULL;
                    """
                )
                updated_aq = cur.rowcount
            conn.commit()
            print(f"Enriched historical nyc_weather_hourly PM2.5: {updated_aq} rows updated")

    if os.path.exists(fx_path):
        fx_rows = []
        with open(fx_path, "r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r.get("currency_pair") == "EUR/USD" and r.get("full_date"):
                    rate = _opt_float(r.get("usd_per_eur_rate"))
                    if rate is not None:
                        fx_rows.append((date.fromisoformat(r["full_date"]), rate))
        if fx_rows:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TEMP TABLE tmp_fx (local_date DATE, rate DOUBLE PRECISION) ON COMMIT DROP;"
                )
                cur.executemany("INSERT INTO tmp_fx VALUES (%s, %s);", fx_rows)
                cur.execute(
                    """
                    UPDATE nyc_weather_hourly AS w
                    SET ecb_usd_per_eur = f.rate
                    FROM tmp_fx AS f
                    WHERE w.local_date = f.local_date
                      AND w.ecb_usd_per_eur IS NULL;
                    """
                )
                cur.execute(
                    """
                    UPDATE nyc_weather_daily AS d
                    SET ecb_usd_per_eur = f.rate
                    FROM tmp_fx AS f
                    WHERE d.local_date = f.local_date
                      AND d.ecb_usd_per_eur IS NULL;
                    """
                )
            conn.commit()

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE nyc_weather_daily AS d
            SET openaq_daily_pm25_ugm3 = g.network_mean_pm25,
                pm25_epa_category = CASE
                    WHEN g.network_mean_pm25 <= 9.0 THEN 'Good (<=9.0)'
                    WHEN g.network_mean_pm25 <= 35.4 THEN 'Moderate (9.1-35.4)'
                    ELSE 'Unhealthy (>35.4)'
                END
            FROM fabric_gold_daily AS g
            WHERE d.local_date = g.local_date
              AND g.network_mean_pm25 IS NOT NULL
              AND d.openaq_daily_pm25_ugm3 IS NULL;
            """
        )
    conn.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description="Periodic enriched NYC weather sync to TimescaleDB.")
    parser.add_argument("--once", action="store_true", help="Run one sync cycle and exit.")
    parser.add_argument("--backfill", action="store_true", help="Force archive backfill from BACKFILL_START_DATE.")
    args = parser.parse_args()

    with wait_for_db() as conn:
        ensure_schema(conn)
        seed_fabric_gold_daily(conn)
        if args.once:
            run_sync(conn, force_backfill=args.backfill)
            enrich_historical_from_seed(conn)
            return

        first = args.backfill
        seeded_enriched = False
        while not _STOP_REQUESTED:
            try:
                run_sync(conn, force_backfill=first)
                first = False
                if not seeded_enriched:
                    enrich_historical_from_seed(conn)
                    seeded_enriched = True
            except Exception as exc:
                print(f"Sync failed (will retry next interval): {exc}", file=sys.stderr)
            for _ in range(SYNC_INTERVAL_SECONDS):
                if _STOP_REQUESTED:
                    break
                time.sleep(1)


if __name__ == "__main__":
    main()
