import argparse
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import great_expectations as gx
import pandas as pd
import psycopg

DEFAULT_DATA_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))


@dataclass
class CheckResult:
    expectation_type: str
    column: str | None
    success: bool
    summary: str
    sample_failures: list[str] = field(default_factory=list)


@dataclass
class SuiteReport:
    name: str
    row_count: int
    total_checks: int
    passed_checks: int
    failed_checks: int
    success: bool
    checks: list[CheckResult] = field(default_factory=list)
    skipped_reason: str | None = None


def _load_csv(data_dir: Path, filename: str) -> pd.DataFrame:
    path = data_dir / filename
    if not path.exists():
        raise FileNotFoundError(f"Missing dataset file: {path}")
    return pd.read_csv(path)


def _run_pandas_suite(
    suite_name: str,
    df: pd.DataFrame,
    expectations: list[Any],
    df_context_notes: dict[str, list[str]] | None = None,
) -> SuiteReport:
    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas(f"ds_{suite_name}")
    asset = datasource.add_dataframe_asset(name=f"asset_{suite_name}")
    batch_def = asset.add_batch_definition_whole_dataframe(f"batch_{suite_name}")

    suite = gx.ExpectationSuite(name=suite_name)
    for exp in expectations:
        suite.add_expectation(exp)
    context.suites.add(suite)

    val_def = gx.ValidationDefinition(
        name=f"val_{suite_name}",
        data=batch_def,
        suite=suite,
    )
    context.validation_definitions.add(val_def)
    validation = val_def.run(batch_parameters={"dataframe": df})

    checks: list[CheckResult] = []
    passed = 0
    failed = 0
    for evr in validation.results:
        cfg = evr.expectation_config
        exp_type = cfg.type
        col = cfg.kwargs.get("column")
        res = evr.result or {}
        ok = bool(evr.success)
        if ok:
            passed += 1
        else:
            failed += 1

        if "observed_value" in res and res["observed_value"] is not None:
            obs = res["observed_value"]
            obs_str = f"{obs:.4f}" if isinstance(obs, float) else str(obs)
            summary = f"observed={obs_str}"
        elif "unexpected_count" in res:
            u_cnt = int(res.get("unexpected_count") or 0)
            u_pct = float(res.get("unexpected_percent") or 0.0)
            summary = f"unexpected={u_cnt} ({u_pct:.2f}%)"
        else:
            summary = "passed" if ok else "failed"

        samples: list[str] = []
        if not ok:
            if df_context_notes and col in df_context_notes:
                samples = df_context_notes[col][:8]
            elif res.get("partial_unexpected_list"):
                samples = [str(x) for x in res["partial_unexpected_list"][:6]]

        checks.append(
            CheckResult(
                expectation_type=exp_type,
                column=col,
                success=ok,
                summary=summary,
                sample_failures=samples,
            )
        )

    return SuiteReport(
        name=suite_name,
        row_count=len(df),
        total_checks=passed + failed,
        passed_checks=passed,
        failed_checks=failed,
        success=(failed == 0),
        checks=checks,
    )


def validate_taxi(data_dir: Path) -> SuiteReport:
    df = _load_csv(data_dir, "fact_taxi_daily.csv")
    expectations = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=150, max_value=1000),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="date_key"),
        gx.expectations.ExpectColumnValuesToBeUnique(column="date_key"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="trip_count", min_value=10000, max_value=300000),
        gx.expectations.ExpectColumnMeanToBeBetween(column="trip_count", min_value=80000, max_value=160000),
        gx.expectations.ExpectColumnMedianToBeBetween(column="trip_count", min_value=80000, max_value=160000),
        gx.expectations.ExpectColumnValuesToBeBetween(column="gross_nonnegative_total_amount_usd", min_value=0.0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="total_amount_usd", min_value=0.0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="zero_distance_pct", min_value=0.0, max_value=20.0),
    ]
    return _run_pandas_suite("fact_taxi_daily", df, expectations)


def validate_air_quality(data_dir: Path, mode: str) -> list[SuiteReport]:
    reports: list[SuiteReport] = []

    sensor_df = _load_csv(data_dir, "fact_air_quality_daily_sensor.csv")
    sensor_exp = [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="sensor_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="local_date"),
        gx.expectations.ExpectColumnValuesToBeInSet(column="expected_hour_count", value_set=[23, 24, 25]),
        gx.expectations.ExpectColumnValuesToBeBetween(column="hour_coverage_pct", min_value=0.0, max_value=100.0),
        gx.expectations.ExpectColumnMeanToBeBetween(column="hour_coverage_pct", min_value=70.0, max_value=100.0),
    ]
    reports.append(_run_pandas_suite("fact_air_quality_daily_sensor", sensor_df, sensor_exp))

    city_df = _load_csv(data_dir, "fact_air_quality_daily_citywide.csv")
    pm25_mostly = 0.98 if mode == "strict" else 0.95
    null_pm_dates = (
        city_df.loc[city_df["network_mean_pm25"].isna(), "local_date"]
        .astype(str)
        .sort_values()
        .tolist()
    )
    city_exp = [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="local_date"),
        gx.expectations.ExpectColumnValuesToBeUnique(column="local_date"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="network_mean_pm25", mostly=pm25_mostly),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="network_mean_pm25", min_value=0.0, max_value=150.0
        ),
        gx.expectations.ExpectColumnMeanToBeBetween(
            column="network_mean_pm25", min_value=3.0, max_value=20.0
        ),
        gx.expectations.ExpectColumnMedianToBeBetween(
            column="network_mean_pm25", min_value=3.0, max_value=20.0
        ),
    ]
    reports.append(
        _run_pandas_suite(
            "fact_air_quality_daily_citywide",
            city_df,
            city_exp,
            df_context_notes={"network_mean_pm25": null_pm_dates},
        )
    )
    return reports


def validate_fx(data_dir: Path) -> SuiteReport:
    df = _load_csv(data_dir, "fact_fx_daily.csv")
    df["carry_forward_consistent"] = (
        df["is_carry_forward_rate"].astype(bool) == (df["days_since_rate_observation"].astype(int) > 0)
    )
    expectations = [
        gx.expectations.ExpectColumnValuesToNotBeNull(column="full_date"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="eur_per_usd_rate"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="eur_per_usd_rate", min_value=0.75, max_value=1.10),
        gx.expectations.ExpectColumnMeanToBeBetween(column="eur_per_usd_rate", min_value=0.80, max_value=1.00),
        gx.expectations.ExpectColumnValuesToBeInSet(column="carry_forward_consistent", value_set=[True]),
    ]
    return _run_pandas_suite("fact_fx_daily", df, expectations)


def validate_audits(data_dir: Path) -> list[SuiteReport]:
    reports: list[SuiteReport] = []

    log_df = _load_csv(data_dir, "etl_run_log.csv")
    log_exp = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="run_id"),
        gx.expectations.ExpectColumnValuesToBeInSet(column="status", value_set=["SUCCEEDED"]),
    ]
    reports.append(_run_pandas_suite("etl_run_log", log_df, log_exp))

    for fname, name in (
        ("silver_taxi_quality_audit.csv", "silver_taxi_quality_audit"),
        ("silver_air_quality_quality_audit.csv", "silver_air_quality_quality_audit"),
        ("silver_economics_quality_audit.csv", "silver_economics_quality_audit"),
    ):
        adf = _load_csv(data_dir, fname)
        a_exp = [
            gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
            gx.expectations.ExpectColumnValuesToBeInSet(column="reconciliation_diff", value_set=[0]),
            gx.expectations.ExpectColumnValuesToBeInSet(column="reconciliation_passed", value_set=[True]),
        ]
        reports.append(_run_pandas_suite(name, adf, a_exp))

    return reports


def validate_weather_tsdb() -> SuiteReport:
    host = os.getenv("TSDB_HOST", "").strip()
    password = os.getenv("TSDB_PASSWORD", "").strip()
    if not host or not password:
        return SuiteReport(
            name="timescaledb_weather",
            row_count=0,
            total_checks=0,
            passed_checks=0,
            failed_checks=0,
            success=True,
            skipped_reason="TSDB_HOST / TSDB_PASSWORD not configured",
        )

    port = int(os.getenv("TSDB_PORT", "5432"))
    dbname = os.getenv("TSDB_DB", "nyc_analytics")
    user = os.getenv("TSDB_USER", "postgres")

    with psycopg.connect(host=host, port=port, dbname=dbname, user=user, password=password, connect_timeout=10) as conn:
        df = pd.read_sql_query(
            """
            SELECT observed_at, temperature_2m_c, apparent_temperature_c,
                   relative_humidity_pct, wind_speed_kmh, precipitation_mm,
                   comfort_band, wind_dispersion_tier, openaq_nyc_pm25_ugm3, ecb_usd_per_eur
            FROM nyc_weather_hourly
            WHERE observed_at >= NOW() - INTERVAL '30 days'
            """,
            conn,
        )
    for col in ("temperature_2m_c", "relative_humidity_pct", "wind_speed_kmh", "openaq_nyc_pm25_ugm3"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    expectations = [
        gx.expectations.ExpectTableRowCountToBeBetween(min_value=24),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="observed_at"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="comfort_band"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="wind_dispersion_tier"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="temperature_2m_c", min_value=-35.0, max_value=45.0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="relative_humidity_pct", min_value=0.0, max_value=100.0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="wind_speed_kmh", min_value=0.0, max_value=160.0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="openaq_nyc_pm25_ugm3", min_value=0.0, max_value=500.0),
        gx.expectations.ExpectColumnMeanToBeBetween(column="temperature_2m_c", min_value=-15.0, max_value=35.0),
    ]
    return _run_pandas_suite("timescaledb_nyc_weather_hourly", df, expectations)


def run_dq_checks(target: str = "all", mode: str = "strict", data_dir: Path | None = None) -> dict[str, Any]:
    d_dir = data_dir or DEFAULT_DATA_DIR
    target = target.lower().strip()
    mode = mode.lower().strip()
    if mode not in ("strict", "baseline"):
        raise ValueError("mode must be 'strict' or 'baseline'")

    reports: list[SuiteReport] = []
    if target in ("all", "taxi"):
        reports.append(validate_taxi(d_dir))
    if target in ("all", "air_quality", "aq"):
        reports.extend(validate_air_quality(d_dir, mode=mode))
    if target in ("all", "fx"):
        reports.append(validate_fx(d_dir))
    if target in ("all", "audit"):
        reports.extend(validate_audits(d_dir))
    if target in ("all", "weather"):
        reports.append(validate_weather_tsdb())

    if not reports:
        raise ValueError(f"Unknown target '{target}'. Choose all, taxi, air_quality, fx, audit, or weather.")

    active = [r for r in reports if not r.skipped_reason]
    total_checks = sum(r.total_checks for r in active)
    passed_checks = sum(r.passed_checks for r in active)
    failed_checks = sum(r.failed_checks for r in active)

    return {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "target": target,
        "mode": mode,
        "overall_success": failed_checks == 0,
        "total_checks": total_checks,
        "passed_checks": passed_checks,
        "failed_checks": failed_checks,
        "reports": reports,
    }


def format_text_summary(result: dict[str, Any]) -> str:
    status = "PASSED" if result["overall_success"] else "FAILED"
    lines = [
        f"Great Expectations DQ Report [{status}] | target={result['target']} | mode={result['mode']}",
        f"Checks: {result['passed_checks']}/{result['total_checks']} passed ({result['failed_checks']} failed) | {result['generated_at_utc']}",
        "",
    ]
    for r in result["reports"]:
        if r.skipped_reason:
            lines.append(f"- {r.name}: SKIPPED ({r.skipped_reason})")
            continue
        flag = "PASS" if r.success else "FAIL"
        lines.append(f"- {r.name}: {flag} ({r.passed_checks}/{r.total_checks}, rows={r.row_count:,})")
        for c in r.checks:
            if not c.success:
                col_part = f"[{c.column}] " if c.column else ""
                sample_part = f" | samples: {', '.join(c.sample_failures)}" if c.sample_failures else ""
                lines.append(f"    * FAIL {c.expectation_type} {col_part}-> {c.summary}{sample_part}")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Great Expectations checks on NYC analytics datasets.")
    parser.add_argument("--target", default="all", help="all, taxi, air_quality, fx, audit, or weather")
    parser.add_argument("--mode", default="strict", help="strict (98% PM2.5 SLA) or baseline (95% PM2.5 SLA)")
    parser.add_argument("--json", action="store_true", help="Print JSON summary")
    args = parser.parse_args()

    res = run_dq_checks(target=args.target, mode=args.mode)
    if args.json:
        print(json.dumps(res, default=lambda o: o.__dict__, indent=2))
    else:
        print(format_text_summary(res))
