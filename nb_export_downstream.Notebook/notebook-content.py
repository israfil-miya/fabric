# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "9d65ce6c-ba84-4650-9668-115a27ff14a7",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "14530c94-9dc4-4ef1-a320-081555064f5d",
# META       "known_lakehouses": [
# META         {
# META           "id": "43446074-db34-4162-b6f2-3289971e64a2"
# META         },
# META         {
# META           "id": "29b14a15-b502-4b45-8d4e-a0b8ee212b0f"
# META         },
# META         {
# META           "id": "9d65ce6c-ba84-4650-9668-115a27ff14a7"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Export Downstream Reports & Sync TimescaleDB
# Produces the Power Automate period JSON report directly from `lh_gold` (archiving to `lh_gold/Files/exports` and uploading to Dropbox) and syncs Gold + Silver audit tables to Coolify TimescaleDB so Grafana and the Great Expectations Discord bot run without local CSV snapshots.

# PARAMETERS CELL ********************

MONTHS_JSON = "[]"
REPORT_MONTH = ""
START_DATE = ""
END_DATE = ""
EXPORT_DROPBOX = True
SYNC_TIMESCALEDB = True
REQUIRE_SECRETS = True
DROPBOX_SECRET_FILE = "Files/_secrets/dropbox.json"
TSDB_SECRET_FILE = "Files/_secrets/timescaledb.json"
DROPBOX_TARGET_FOLDER = "/nyc-analytics-reports"
KEY_VAULT_URL = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import calendar
import json
import math
import re
import subprocess
import sys
from datetime import datetime, timezone
import requests
from pyspark.sql import functions as F

WORKSPACE_ID = "14530c94-9dc4-4ef1-a320-081555064f5d"
BRONZE_LAKEHOUSE_ID = "43446074-db34-4162-b6f2-3289971e64a2"
DROPBOX_TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
DROPBOX_UPLOAD_URL = "https://content.dropboxapi.com/2/files/upload"
EXPORT_FOLDER = "Files/exports"

MONTH_RE = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])")
DATE_RE = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])")


def _to_int(val):
    if val is None:
        return None
    f = float(val)
    return None if math.isnan(f) else int(round(f))


def _to_float(val, decimals=4):
    if val is None:
        return None
    f = float(val)
    return None if math.isnan(f) else round(f, decimals)


def _to_bool(val):
    if val is None:
        return None
    return bool(val)


def _to_str(val):
    return None if val is None else str(val)


def _date_key_to_iso(date_key):
    s = str(int(date_key)).strip()
    if len(s) != 8:
        raise ValueError(f"Invalid date_key: {date_key!r}")
    return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"


def _iso_to_date_key(date_iso):
    return int(date_iso.replace("-", ""))


def _month_bounds(ym):
    year, month = int(ym[:4]), int(ym[5:7])
    last_day = calendar.monthrange(year, month)[1]
    return f"{year:04d}-{month:02d}-01", f"{year:04d}-{month:02d}-{last_day:02d}"


def resolve_export_window():
    s_date = (START_DATE or "").strip()
    e_date = (END_DATE or "").strip()
    r_month = (REPORT_MONTH or "").strip()

    if s_date or e_date:
        if s_date and not DATE_RE.fullmatch(s_date):
            raise ValueError(f"START_DATE must be YYYY-MM-DD, got {s_date!r}")
        if e_date and not DATE_RE.fullmatch(e_date):
            raise ValueError(f"END_DATE must be YYYY-MM-DD, got {e_date!r}")
        for label, value in (("START_DATE", s_date), ("END_DATE", e_date)):
            if value:
                try:
                    datetime.strptime(value, "%Y-%m-%d")
                except ValueError as exc:
                    raise ValueError(f"{label} must be a real calendar date, got {value!r}") from exc
        if s_date and e_date and s_date > e_date:
            raise ValueError(f"START_DATE ({s_date}) must be <= END_DATE ({e_date})")
        return None, s_date or None, e_date or None

    if r_month:
        if not MONTH_RE.fullmatch(r_month):
            raise ValueError(f"REPORT_MONTH must be YYYY-MM, got {r_month!r}")
        start_iso, end_iso = _month_bounds(r_month)
        return r_month, start_iso, end_iso

    months = json.loads(MONTHS_JSON or "[]")
    if isinstance(months, list) and months:
        for m in months:
            if not isinstance(m, str) or not MONTH_RE.fullmatch(m):
                raise ValueError(f"Invalid month in MONTHS_JSON: {m!r}")
        ordered = sorted(set(months))
        if len(ordered) == 1:
            start_iso, end_iso = _month_bounds(ordered[0])
            return ordered[0], start_iso, end_iso
        start_iso, _ = _month_bounds(ordered[0])
        _, end_iso = _month_bounds(ordered[-1])
        return None, start_iso, end_iso

    latest_dk = (
        spark.table("dbo.fact_taxi_air_quality_daily")
        .agg(F.max("date_key").alias("max_dk"))
        .first()["max_dk"]
    )
    if latest_dk is None:
        raise ValueError("dbo.fact_taxi_air_quality_daily has no rows to export.")
    latest_ym = _date_key_to_iso(latest_dk)[:7]
    start_iso, end_iso = _month_bounds(latest_ym)
    return latest_ym, start_iso, end_iso


def _load_secret_json(rel_path, key_vault_secret_name):
    if KEY_VAULT_URL and KEY_VAULT_URL.strip():
        try:
            raw = notebookutils.credentials.getSecret(KEY_VAULT_URL.strip(), key_vault_secret_name)
            if raw and raw.strip():
                return json.loads(raw)
        except Exception as exc:
            print(f"Key Vault lookup for {key_vault_secret_name} skipped: {exc}")

    bronze_abfss = (
        f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/"
        f"{BRONZE_LAKEHOUSE_ID}/{rel_path.lstrip('/')}"
    )
    for candidate in (bronze_abfss, rel_path):
        try:
            raw_text = notebookutils.fs.head(candidate, 65536).strip()
            if raw_text:
                payload = json.loads(raw_text)
                if isinstance(payload, dict):
                    print(f"Loaded secret config from '{candidate}'.")
                    return payload
        except Exception:
            continue
    return None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Build & Upload Power Automate Period JSON Report

# CELL ********************

export_month, export_start, export_end = resolve_export_window()
print(f"Export period resolved: month={export_month}, start={export_start}, end={export_end}")

daily_df = spark.table("dbo.fact_taxi_air_quality_daily")
if export_start:
    daily_df = daily_df.filter(F.col("date_key") >= _iso_to_date_key(export_start))
if export_end:
    daily_df = daily_df.filter(F.col("date_key") <= _iso_to_date_key(export_end))

fx_df = (
    spark.table("dbo.fact_fx_daily")
    .filter(F.col("currency_pair") == "EUR/USD")
    .select(
        F.col("date_key").alias("fx_date_key"),
        F.col("usd_per_eur_rate"),
        F.col("eur_per_usd_rate"),
    )
)

joined_rows = (
    daily_df.join(fx_df, daily_df["date_key"] == fx_df["fx_date_key"], "left")
    .orderBy("date_key")
    .collect()
)
if not joined_rows:
    raise ValueError(f"No rows found in dbo.fact_taxi_air_quality_daily for {export_start}..{export_end}")

report_rows = []
for r in joined_rows:
    date_iso = _date_key_to_iso(r["date_key"])
    total_usd = _to_float(r["total_amount_usd"], decimals=2)
    eur_per_usd = _to_float(r["eur_per_usd_rate"], decimals=6)
    total_eur = (
        round(total_usd * eur_per_usd, 2)
        if total_usd is not None and eur_per_usd is not None
        else None
    )
    report_rows.append(
        {
            "date": date_iso,
            "trip_count": _to_int(r["trip_count"]),
            "revenue_trip_count": _to_int(r["revenue_trip_count"]),
            "total_amount_usd": total_usd,
            "total_amount_eur": total_eur,
            "net_total_amount_usd": _to_float(r["net_total_amount_usd"], decimals=2),
            "avg_distance_miles": _to_float(r["avg_distance_miles"], decimals=2),
            "zero_distance_pct": _to_float(r["zero_distance_pct"], decimals=2),
            "network_mean_pm25": _to_float(r["network_mean_pm25"], decimals=3),
            "eligible_sensor_count": _to_int(r["eligible_sensor_count"]),
            "usd_per_eur_rate": _to_float(r["usd_per_eur_rate"], decimals=6),
        }
    )

total_trips = sum(x["trip_count"] or 0 for x in report_rows)
total_revenue_usd = round(sum(x["total_amount_usd"] or 0.0 for x in report_rows), 2)
eur_vals = [x["total_amount_eur"] for x in report_rows if x["total_amount_eur"] is not None]
total_revenue_eur = round(sum(eur_vals), 2) if eur_vals else None
pm25_vals = [x["network_mean_pm25"] for x in report_rows if x["network_mean_pm25"] is not None]
avg_pm25 = round(sum(pm25_vals) / len(pm25_vals), 3) if pm25_vals else None
fx_vals = [x["usd_per_eur_rate"] for x in report_rows if x["usd_per_eur_rate"] is not None]
avg_fx = round(sum(fx_vals) / len(fx_vals), 6) if fx_vals else None

now_utc = datetime.now(timezone.utc)
period_label = export_month or f"{report_rows[0]['date']}_to_{report_rows[-1]['date']}"
payload = {
    "report_date": now_utc.strftime("%Y-%m-%d"),
    "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
    "period_label": period_label,
    "period_start": report_rows[0]["date"],
    "period_end": report_rows[-1]["date"],
    "record_count": len(report_rows),
    "summary": {
        "total_trips": total_trips,
        "total_revenue_usd": total_revenue_usd,
        "total_revenue_eur": total_revenue_eur,
        "avg_pm25_ugm3": avg_pm25,
        "avg_usd_per_eur_rate": avg_fx,
    },
    "rows": report_rows,
}

filename = f"nyc_analytics_{period_label}_{now_utc.strftime('%Y%m%dT%H%M%SZ')}.json"
json_body = json.dumps(payload, indent=2) + "\n"
onelake_export_path = f"{EXPORT_FOLDER}/{filename}"
notebookutils.fs.put(onelake_export_path, json_body, overwrite=True)
print(
    f"Archived JSON report to lh_gold/{onelake_export_path} "
    f"({payload['record_count']} days, {total_trips:,} trips, ${total_revenue_usd:,.2f} USD)"
)


def _resolve_dropbox_token(cfg):
    refresh_token = str(cfg.get("refresh_token") or cfg.get("DROPBOX_REFRESH_TOKEN") or "").strip()
    app_key = str(cfg.get("app_key") or cfg.get("DROPBOX_APP_KEY") or "").strip()
    app_secret = str(cfg.get("app_secret") or cfg.get("DROPBOX_APP_SECRET") or "").strip()
    access_token = str(cfg.get("access_token") or cfg.get("DROPBOX_ACCESS_TOKEN") or "").strip()

    if refresh_token and app_key and app_secret:
        resp = requests.post(
            DROPBOX_TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": app_key,
                "client_secret": app_secret,
            },
            timeout=30,
        )
        resp.raise_for_status()
        token = str(resp.json().get("access_token") or "").strip()
        if not token:
            raise RuntimeError("Dropbox OAuth response missing access_token")
        return token
    if access_token:
        return access_token
    return ""


def upload_report_to_dropbox():
    dbx_cfg = _load_secret_json(DROPBOX_SECRET_FILE, "dropbox-oauth-config")
    dbx_token = _resolve_dropbox_token(dbx_cfg) if dbx_cfg else ""
    if not dbx_token:
        msg = f"Dropbox credentials not found in '{DROPBOX_SECRET_FILE}'; skipping Dropbox upload."
        if REQUIRE_SECRETS:
            raise FileNotFoundError(msg)
        print(f"WARN: {msg}")
    else:
        folder = str((dbx_cfg or {}).get("target_folder") or DROPBOX_TARGET_FOLDER or "/nyc-analytics-reports").strip("/")
        remote_path = f"/{folder}/{filename}" if folder else f"/{filename}"
        upload_resp = requests.post(
            DROPBOX_UPLOAD_URL,
            headers={
                "Authorization": f"Bearer {dbx_token}",
                "Dropbox-API-Arg": json.dumps(
                    {"path": remote_path, "mode": "add", "autorename": True, "mute": False}
                ),
                "Content-Type": "application/octet-stream",
            },
            data=json_body.encode("utf-8"),
            timeout=60,
        )
        upload_resp.raise_for_status()
        meta = upload_resp.json()
        print(f"Uploaded to Dropbox: {meta.get('path_display', remote_path)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Sync Gold & Silver Audit Tables to TimescaleDB

# CELL ********************

def _ensure_psycopg():
    try:
        import psycopg
        return psycopg
    except ImportError:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "psycopg[binary]>=3.2.0"])
        import psycopg
        return psycopg


def _sync_table(conn, ddl_sql, table_name, insert_sql, rows):
    if not rows:
        raise ValueError(f"Refusing to sync empty source snapshot for {table_name}; existing data is preserved.")
    # The caller owns one connection transaction for the complete snapshot. Any
    # failure rolls back every gx_* replacement together, avoiding mixed runs.
    with conn.cursor() as cur:
        cur.execute(ddl_sql)
        cur.execute(f"TRUNCATE TABLE {table_name};")
        cur.executemany(insert_sql, rows)
    print(f"Synced {table_name}: {len(rows):,} rows")


if SYNC_TIMESCALEDB:
    ts_cfg = _load_secret_json(TSDB_SECRET_FILE, "timescaledb-connection-config")
    ts_host = str((ts_cfg or {}).get("host") or (ts_cfg or {}).get("TSDB_HOST") or "").strip()
    ts_pass = str((ts_cfg or {}).get("password") or (ts_cfg or {}).get("TSDB_PASSWORD") or "").strip()
    if not ts_host or not ts_pass:
        msg = f"TimescaleDB credentials not found in '{TSDB_SECRET_FILE}'; skipping Postgres sync."
        if REQUIRE_SECRETS:
            raise FileNotFoundError(msg)
        print(f"WARN: {msg}")
    else:
        psycopg = _ensure_psycopg()
        ts_port = int((ts_cfg or {}).get("port") or (ts_cfg or {}).get("TSDB_PORT") or 5432)
        ts_db = str((ts_cfg or {}).get("dbname") or (ts_cfg or {}).get("TSDB_DB") or "nyc_analytics").strip()
        ts_user = str((ts_cfg or {}).get("user") or (ts_cfg or {}).get("TSDB_USER") or "postgres").strip()
        ts_ssl = str((ts_cfg or {}).get("sslmode") or "prefer").strip()

        with psycopg.connect(
            host=ts_host,
            port=ts_port,
            dbname=ts_db,
            user=ts_user,
            password=ts_pass,
            sslmode=ts_ssl,
            connect_timeout=15,
        ) as conn:
            # 1. gx_fact_taxi_daily
            taxi_rows = [
                (
                    _to_int(r["date_key"]),
                    _to_int(r["trip_count"]),
                    _to_int(r["revenue_trip_count"]),
                    _to_float(r["total_amount_usd"], 4),
                    _to_float(r["gross_nonnegative_total_amount_usd"], 4),
                    _to_float(r["net_total_amount_usd"], 4),
                    _to_float(r["avg_distance_miles"], 4),
                    _to_int(r["zero_distance_trips"]),
                    _to_float(r["zero_distance_pct"], 4),
                )
                for r in spark.table("dbo.fact_taxi_daily").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_fact_taxi_daily (
                    date_key INTEGER PRIMARY KEY,
                    trip_count BIGINT,
                    revenue_trip_count BIGINT,
                    total_amount_usd DOUBLE PRECISION,
                    gross_nonnegative_total_amount_usd DOUBLE PRECISION,
                    net_total_amount_usd DOUBLE PRECISION,
                    avg_distance_miles DOUBLE PRECISION,
                    zero_distance_trips BIGINT,
                    zero_distance_pct DOUBLE PRECISION
                );
                """,
                "gx_fact_taxi_daily",
                """
                INSERT INTO gx_fact_taxi_daily (
                    date_key, trip_count, revenue_trip_count, total_amount_usd,
                    gross_nonnegative_total_amount_usd, net_total_amount_usd,
                    avg_distance_miles, zero_distance_trips, zero_distance_pct
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                taxi_rows,
            )

            # 2. gx_fact_air_quality_daily_sensor
            sensor_rows = [
                (
                    _to_int(r["sensor_id"]),
                    _to_str(r["local_date"]),
                    _to_int(r["expected_hour_count"]),
                    _to_int(r["valid_hour_count"]),
                    _to_int(r["unflagged_hour_count"]),
                    _to_float(r["hour_coverage_pct"], 4),
                )
                for r in spark.table("dbo.fact_air_quality_daily_sensor").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_fact_air_quality_daily_sensor (
                    sensor_id INTEGER NOT NULL,
                    local_date TEXT NOT NULL,
                    expected_hour_count INTEGER,
                    valid_hour_count INTEGER,
                    unflagged_hour_count INTEGER,
                    hour_coverage_pct DOUBLE PRECISION,
                    PRIMARY KEY (sensor_id, local_date)
                );
                """,
                "gx_fact_air_quality_daily_sensor",
                """
                INSERT INTO gx_fact_air_quality_daily_sensor (
                    sensor_id, local_date, expected_hour_count,
                    valid_hour_count, unflagged_hour_count, hour_coverage_pct
                ) VALUES (%s, %s, %s, %s, %s, %s);
                """,
                sensor_rows,
            )

            # 3. gx_fact_air_quality_daily_citywide
            city_rows = [
                (
                    _to_str(r["local_date"]),
                    _to_int(r["available_sensor_count"]),
                    _to_int(r["eligible_sensor_count"]),
                    _to_float(r["min_sensor_avg_pm25"], 6),
                    _to_float(r["max_sensor_avg_pm25"], 6),
                    _to_float(r["avg_eligible_sensor_coverage_pct"], 4),
                    _to_float(r["network_mean_pm25"], 6),
                    _to_float(r["network_median_pm25"], 6),
                )
                for r in spark.table("dbo.fact_air_quality_daily_citywide").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_fact_air_quality_daily_citywide (
                    local_date TEXT PRIMARY KEY,
                    available_sensor_count INTEGER,
                    eligible_sensor_count INTEGER,
                    min_sensor_avg_pm25 DOUBLE PRECISION,
                    max_sensor_avg_pm25 DOUBLE PRECISION,
                    avg_eligible_sensor_coverage_pct DOUBLE PRECISION,
                    network_mean_pm25 DOUBLE PRECISION,
                    network_median_pm25 DOUBLE PRECISION
                );
                """,
                "gx_fact_air_quality_daily_citywide",
                """
                INSERT INTO gx_fact_air_quality_daily_citywide (
                    local_date, available_sensor_count, eligible_sensor_count,
                    min_sensor_avg_pm25, max_sensor_avg_pm25,
                    avg_eligible_sensor_coverage_pct, network_mean_pm25, network_median_pm25
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """,
                city_rows,
            )

            # 4. gx_fact_fx_daily
            fx_rows = [
                (
                    _to_str(r["full_date"]),
                    _to_int(r["date_key"]),
                    _to_str(r["currency_pair"]),
                    _to_float(r["usd_per_eur_rate"], 8),
                    _to_float(r["eur_per_usd_rate"], 8),
                    _to_str(r["rate_observation_date"]),
                    _to_bool(r["is_carry_forward_rate"]),
                    _to_int(r["days_since_rate_observation"]),
                )
                for r in spark.table("dbo.fact_fx_daily").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_fact_fx_daily (
                    full_date TEXT NOT NULL,
                    date_key INTEGER,
                    currency_pair TEXT NOT NULL,
                    usd_per_eur_rate DOUBLE PRECISION,
                    eur_per_usd_rate DOUBLE PRECISION,
                    rate_observation_date TEXT,
                    is_carry_forward_rate BOOLEAN,
                    days_since_rate_observation INTEGER,
                    PRIMARY KEY (full_date, currency_pair)
                );
                """,
                "gx_fact_fx_daily",
                """
                INSERT INTO gx_fact_fx_daily (
                    full_date, date_key, currency_pair, usd_per_eur_rate,
                    eur_per_usd_rate, rate_observation_date,
                    is_carry_forward_rate, days_since_rate_observation
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """,
                fx_rows,
            )

            # 5. gx_etl_run_log
            log_rows = [
                (
                    _to_str(r["run_id"]),
                    _to_str(r["source_name"]),
                    _to_str(r["selected_month"]),
                    _to_str(r["start_time_utc"]),
                    _to_str(r["end_time_utc"]),
                    _to_str(r["status"]),
                    _to_int(r["records_read"]),
                    _to_int(r["records_written"]),
                )
                for r in spark.table("dbo.etl_run_log").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_etl_run_log (
                    run_id TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    selected_month TEXT NOT NULL,
                    start_time_utc TEXT,
                    end_time_utc TEXT,
                    status TEXT,
                    records_read BIGINT,
                    records_written BIGINT
                );
                """,
                "gx_etl_run_log",
                """
                INSERT INTO gx_etl_run_log (
                    run_id, source_name, selected_month, start_time_utc,
                    end_time_utc, status, records_read, records_written
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """,
                log_rows,
            )

            # 6. gx_silver_taxi_quality_audit
            st_rows = [
                (
                    _to_str(r["source_year_month"]),
                    _to_int(r["bronze_row_count"]),
                    _to_int(r["silver_row_count"]),
                    _to_int(r["quarantine_total_count"]),
                    _to_int(r["reconciliation_diff"]),
                    _to_bool(r["reconciliation_passed"]),
                    _to_str(r["audit_timestamp_utc"]),
                )
                for r in spark.table("lh_silver.dbo.silver_taxi_quality_audit").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_silver_taxi_quality_audit (
                    source_year_month TEXT PRIMARY KEY,
                    bronze_row_count BIGINT,
                    silver_row_count BIGINT,
                    quarantine_total_count BIGINT,
                    reconciliation_diff BIGINT,
                    reconciliation_passed BOOLEAN,
                    audit_timestamp_utc TEXT
                );
                """,
                "gx_silver_taxi_quality_audit",
                """
                INSERT INTO gx_silver_taxi_quality_audit (
                    source_year_month, bronze_row_count, silver_row_count,
                    quarantine_total_count, reconciliation_diff,
                    reconciliation_passed, audit_timestamp_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                st_rows,
            )

            # 7. gx_silver_air_quality_quality_audit
            saq_rows = [
                (
                    _to_str(r["local_year_month"]),
                    _to_int(r["in_scope_bronze_count"]),
                    _to_int(r["accepted_count"]),
                    _to_int(r["quarantined_count"]),
                    _to_int(r["reconciliation_diff"]),
                    _to_bool(r["reconciliation_passed"]),
                    _to_str(r["audit_timestamp_utc"]),
                )
                for r in spark.table("lh_silver.dbo.silver_air_quality_quality_audit").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_silver_air_quality_quality_audit (
                    local_year_month TEXT PRIMARY KEY,
                    in_scope_bronze_count BIGINT,
                    accepted_count BIGINT,
                    quarantined_count BIGINT,
                    reconciliation_diff BIGINT,
                    reconciliation_passed BOOLEAN,
                    audit_timestamp_utc TEXT
                );
                """,
                "gx_silver_air_quality_quality_audit",
                """
                INSERT INTO gx_silver_air_quality_quality_audit (
                    local_year_month, in_scope_bronze_count, accepted_count,
                    quarantined_count, reconciliation_diff,
                    reconciliation_passed, audit_timestamp_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                saq_rows,
            )

            # 8. gx_silver_economics_quality_audit
            sec_rows = [
                (
                    _to_str(r["dataset"]),
                    _to_int(r["bronze_row_count"]),
                    _to_int(r["silver_row_count"]),
                    _to_int(r["quarantine_row_count"]),
                    _to_int(r["reconciliation_diff"]),
                    _to_bool(r["reconciliation_passed"]),
                    _to_str(r["audit_timestamp_utc"]),
                )
                for r in spark.table("lh_silver.dbo.silver_economics_quality_audit").collect()
            ]
            _sync_table(
                conn,
                """
                CREATE TABLE IF NOT EXISTS gx_silver_economics_quality_audit (
                    dataset TEXT PRIMARY KEY,
                    bronze_row_count BIGINT,
                    silver_row_count BIGINT,
                    quarantine_row_count BIGINT,
                    reconciliation_diff BIGINT,
                    reconciliation_passed BOOLEAN,
                    audit_timestamp_utc TEXT
                );
                """,
                "gx_silver_economics_quality_audit",
                """
                INSERT INTO gx_silver_economics_quality_audit (
                    dataset, bronze_row_count, silver_row_count,
                    quarantine_row_count, reconciliation_diff,
                    reconciliation_passed, audit_timestamp_utc
                ) VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                sec_rows,
            )

            # 9. Keep Grafana's shared fabric_gold_daily up to date (non-destructive UPSERT only)
            sync_now_utc = datetime.now(timezone.utc)
            eur_fx_df = (
                spark.table("dbo.fact_fx_daily")
                .filter(F.col("currency_pair") == "EUR/USD")
                .select(
                    F.col("date_key").alias("fx_date_key"),
                    F.col("usd_per_eur_rate"),
                    F.col("eur_per_usd_rate"),
                )
            )
            gold_tbl = spark.table("dbo.fact_taxi_air_quality_daily")
            all_gold_rows = (
                gold_tbl.join(eur_fx_df, gold_tbl["date_key"] == eur_fx_df["fx_date_key"], "left")
                .orderBy("date_key")
                .collect()
            )
            fg_rows = [
                (
                    _date_key_to_iso(r["date_key"]),
                    _to_int(r["date_key"]),
                    _to_int(r["trip_count"]),
                    _to_int(r["revenue_trip_count"]),
                    _to_float(r["total_amount_usd"], 4),
                    _to_float(r["net_total_amount_usd"], 4),
                    _to_int(r["zero_distance_trips"]),
                    _to_float(r["zero_distance_pct"], 4),
                    _to_float(r["avg_distance_miles"], 4),
                    _to_float(r["network_mean_pm25"], 6),
                    _to_int(r["eligible_sensor_count"]),
                    _to_float(r["usd_per_eur_rate"], 6),
                    _to_float(r["eur_per_usd_rate"], 6),
                    sync_now_utc,
                )
                for r in all_gold_rows
            ]
            if fg_rows:
                with conn.transaction():
                    with conn.cursor() as cur:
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
                        cur.executemany(
                            """
                            INSERT INTO fabric_gold_daily (
                                local_date, date_key, trip_count, revenue_trip_count,
                                total_amount_usd, net_total_amount_usd, zero_distance_trips,
                                zero_distance_pct, avg_distance_miles, network_mean_pm25,
                                eligible_sensor_count, usd_per_eur_rate, eur_per_usd_rate, loaded_at_utc
                            ) VALUES (%s::date, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                            fg_rows,
                        )
                print(f"Upserted fabric_gold_daily: {len(fg_rows):,} rows")

# Dropbox is the Power Automate trigger, so upload only after requested DB syncs
# complete successfully. A failed downstream sync must not announce a completed run.
if EXPORT_DROPBOX:
    upload_report_to_dropbox()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
