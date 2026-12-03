"""Generate a period JSON report from NYC Analytics Gold CSVs and upload to Dropbox."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DROPBOX_TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
DROPBOX_UPLOAD_URL = "https://content.dropboxapi.com/2/files/upload"


def _load_dotenv_file(env_path: Path) -> None:
    """Load KEY=VALUE pairs from a local .env file without overriding existing env vars."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _parse_int(value: str | None) -> int | None:
    if value is None or value.strip() == "":
        return None
    try:
        num = float(value)
        return None if math.isnan(num) else int(round(num))
    except ValueError:
        return None


def _parse_float(value: str | None, decimals: int = 4) -> float | None:
    if value is None or value.strip() == "":
        return None
    try:
        num = float(value)
        return None if math.isnan(num) else round(num, decimals)
    except ValueError:
        return None


def _date_key_to_iso(date_key: str) -> str:
    cleaned = date_key.strip()
    if len(cleaned) != 8 or not cleaned.isdigit():
        raise ValueError(f"Invalid date_key format: {date_key!r}")
    return f"{cleaned[0:4]}-{cleaned[4:6]}-{cleaned[6:8]}"


def _load_fx_by_date_key(fx_csv: Path) -> dict[str, dict[str, Any]]:
    fx_map: dict[str, dict[str, Any]] = {}
    if not fx_csv.exists():
        return fx_map
    with fx_csv.open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            key = (row.get("date_key") or "").strip()
            if not key:
                continue
            fx_map[key] = {
                "usd_per_eur_rate": _parse_float(row.get("usd_per_eur_rate"), decimals=6),
                "eur_per_usd_rate": _parse_float(row.get("eur_per_usd_rate"), decimals=6),
                "is_carry_forward_rate": str(row.get("is_carry_forward_rate", "")).lower() == "true",
            }
    return fx_map


def _in_period(date_iso: str, month: str | None, start_date: str | None, end_date: str | None) -> bool:
    if start_date and date_iso < start_date:
        return False
    if end_date and date_iso > end_date:
        return False
    if not start_date and not end_date and month:
        return date_iso.startswith(month)
    return True


def build_period_payload(
    data_dir: Path,
    month: str | None,
    start_date: str | None,
    end_date: str | None,
) -> dict[str, Any]:
    """Read exported Gold CSVs and build a normalized JSON payload for Power Automate."""
    daily_csv = data_dir / "fact_taxi_air_quality_daily.csv"
    fx_csv = data_dir / "fact_fx_daily.csv"
    if not daily_csv.exists():
        raise FileNotFoundError(f"Required input CSV not found: {daily_csv}")

    fx_by_key = _load_fx_by_date_key(fx_csv)
    rows: list[dict[str, Any]] = []

    with daily_csv.open("r", encoding="utf-8", newline="") as handle:
        for raw in csv.DictReader(handle):
            date_key = (raw.get("date_key") or "").strip()
            if not date_key:
                continue
            date_iso = _date_key_to_iso(date_key)
            if not _in_period(date_iso, month=month, start_date=start_date, end_date=end_date):
                continue

            fx = fx_by_key.get(date_key, {})
            total_amount_usd = _parse_float(raw.get("total_amount_usd"), decimals=2)
            eur_per_usd = fx.get("eur_per_usd_rate")
            total_amount_eur = (
                round(total_amount_usd * eur_per_usd, 2)
                if total_amount_usd is not None and eur_per_usd is not None
                else None
            )

            rows.append(
                {
                    "date": date_iso,
                    "trip_count": _parse_int(raw.get("trip_count")),
                    "revenue_trip_count": _parse_int(raw.get("revenue_trip_count")),
                    "total_amount_usd": total_amount_usd,
                    "total_amount_eur": total_amount_eur,
                    "net_total_amount_usd": _parse_float(raw.get("net_total_amount_usd"), decimals=2),
                    "avg_distance_miles": _parse_float(raw.get("avg_distance_miles"), decimals=2),
                    "zero_distance_pct": _parse_float(raw.get("zero_distance_pct"), decimals=2),
                    "network_mean_pm25": _parse_float(raw.get("network_mean_pm25"), decimals=3),
                    "eligible_sensor_count": _parse_int(raw.get("eligible_sensor_count")),
                    "usd_per_eur_rate": fx.get("usd_per_eur_rate"),
                }
            )

    rows.sort(key=lambda r: r["date"])
    if not rows:
        raise ValueError(
            f"No records found for period month={month!r}, start={start_date!r}, end={end_date!r}"
        )

    total_trips = sum(r["trip_count"] or 0 for r in rows)
    total_revenue_usd = round(sum(r["total_amount_usd"] or 0.0 for r in rows), 2)
    eur_values = [r["total_amount_eur"] for r in rows if r["total_amount_eur"] is not None]
    total_revenue_eur = round(sum(eur_values), 2) if eur_values else None
    pm25_values = [r["network_mean_pm25"] for r in rows if r["network_mean_pm25"] is not None]
    avg_pm25 = round(sum(pm25_values) / len(pm25_values), 3) if pm25_values else None
    fx_values = [r["usd_per_eur_rate"] for r in rows if r["usd_per_eur_rate"] is not None]
    avg_fx = round(sum(fx_values) / len(fx_values), 6) if fx_values else None

    now_utc = datetime.now(timezone.utc)
    period_label = month if (not start_date and not end_date and month) else f"{rows[0]['date']}_to_{rows[-1]['date']}"

    return {
        "report_date": now_utc.strftime("%Y-%m-%d"),
        "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "period_label": period_label,
        "period_start": rows[0]["date"],
        "period_end": rows[-1]["date"],
        "record_count": len(rows),
        "summary": {
            "total_trips": total_trips,
            "total_revenue_usd": total_revenue_usd,
            "total_revenue_eur": total_revenue_eur,
            "avg_pm25_ugm3": avg_pm25,
            "avg_usd_per_eur_rate": avg_fx,
        },
        "rows": rows,
    }


def _resolve_dropbox_access_token() -> str:
    refresh_token = os.getenv("DROPBOX_REFRESH_TOKEN", "").strip()
    app_key = os.getenv("DROPBOX_APP_KEY", "").strip()
    app_secret = os.getenv("DROPBOX_APP_SECRET", "").strip()
    direct_token = os.getenv("DROPBOX_ACCESS_TOKEN", "").strip()

    if refresh_token and app_key and app_secret:
        form_data = urllib.parse.urlencode(
            {
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": app_key,
                "client_secret": app_secret,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            DROPBOX_TOKEN_URL,
            data=form_data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Dropbox OAuth token refresh failed ({err.code}): {detail}") from err
        token = str(body.get("access_token", "")).strip()
        if not token:
            raise RuntimeError(f"Dropbox OAuth response missing access_token: {body}")
        return token

    if direct_token:
        return direct_token

    raise RuntimeError(
        "Missing Dropbox credentials. Set DROPBOX_ACCESS_TOKEN (or DROPBOX_REFRESH_TOKEN + "
        "DROPBOX_APP_KEY + DROPBOX_APP_SECRET) in .env or environment variables."
    )


def upload_to_dropbox(local_file: Path, dropbox_folder: str) -> dict[str, Any]:
    """Upload a JSON file to Dropbox using API v2."""
    token = _resolve_dropbox_access_token()
    normalized_folder = "/" + dropbox_folder.strip("/") if dropbox_folder.strip("/") else ""
    remote_path = f"{normalized_folder}/{local_file.name}"

    api_arg = json.dumps(
        {
            "path": remote_path,
            "mode": "add",
            "autorename": True,
            "mute": False,
        }
    )
    headers = {
        "Authorization": f"Bearer {token}",
        "Dropbox-API-Arg": api_arg,
        "Content-Type": "application/octet-stream",
    }

    payload_bytes = local_file.read_bytes()
    req = urllib.request.Request(DROPBOX_UPLOAD_URL, data=payload_bytes, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        detail = err.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Dropbox upload failed ({err.code}): {detail}") from err


def parse_args() -> argparse.Namespace:
    script_dir = Path(__file__).resolve().parent
    default_data_dir = script_dir.parent / "data"
    parser = argparse.ArgumentParser(
        description="Export a period NYC Analytics JSON report and upload it to Dropbox for Power Automate."
    )
    parser.add_argument("--month", default="2026-09", help="Target YYYY-MM month (default: 2026-09).")
    parser.add_argument("--start-date", default=None, help="Optional inclusive start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="Optional inclusive end date (YYYY-MM-DD).")
    parser.add_argument("--data-dir", type=Path, default=default_data_dir, help="Directory with Gold CSV exports.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=script_dir / "exports",
        help="Local directory to write the generated JSON file.",
    )
    parser.add_argument(
        "--dropbox-folder",
        default=None,
        help="Target Dropbox folder (overrides DROPBOX_TARGET_FOLDER, default: /nyc-analytics-reports).",
    )
    parser.add_argument(
        "--no-upload",
        "--dry-run",
        dest="no_upload",
        action="store_true",
        help="Generate local JSON without uploading to Dropbox.",
    )
    return parser.parse_args()


def main() -> int:
    script_dir = Path(__file__).resolve().parent
    _load_dotenv_file(script_dir / ".env")

    args = parse_args()
    payload = build_period_payload(
        data_dir=args.data_dir,
        month=args.month,
        start_date=args.start_date,
        end_date=args.end_date,
    )

    args.output_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_file = args.output_dir / f"nyc_analytics_{payload['period_label']}_{ts}.json"
    out_file.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    print(f"Generated JSON report: {out_file}")
    print(
        f"Period: {payload['period_start']} .. {payload['period_end']} "
        f"({payload['record_count']} days, {payload['summary']['total_trips']:,} trips, "
        f"${payload['summary']['total_revenue_usd']:,.2f} USD)"
    )

    if args.no_upload:
        print("Dry-run mode (--no-upload): skipped Dropbox upload.")
        return 0

    target_folder = args.dropbox_folder or os.getenv("DROPBOX_TARGET_FOLDER", "/nyc-analytics-reports")
    result = upload_to_dropbox(out_file, dropbox_folder=target_folder)
    print(f"Uploaded to Dropbox: {result.get('path_display')} (rev={result.get('rev')}, size={result.get('size')} bytes)")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1)
