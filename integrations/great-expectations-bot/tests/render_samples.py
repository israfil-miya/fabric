"""Offline verification and JSON embed sample renderer (no Discord posting)."""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, timedelta
from pathlib import Path

BOT_DIR = Path(__file__).resolve().parents[1]
if str(BOT_DIR) not in sys.path:
    sys.path.insert(0, str(BOT_DIR))

import discord  # noqa: E402

from bot import (  # noqa: E402
    EMBED_DESCRIPTION_LIMIT,
    EMBED_FIELD_NAME_LIMIT,
    EMBED_FIELD_VALUE_LIMIT,
    EMBED_MAX_FIELDS,
    EMBED_TITLE_LIMIT,
    EMBED_TOTAL_LIMIT,
    DQActionView,
    build_discord_embed,
    build_discord_report,
    build_report_view,
    collapse_date_ranges,
)
from dq_runner import (  # noqa: E402
    MODE_PM25_MOSTLY,
    CheckResult,
    SuiteReport,
    describe_check,
    run_dq_checks,
)

GENERATED_UTC = "2026-12-03 10:05:00 UTC"

TWENTY_FOUR_NULL_DATES = [
    "2024-02-01",
    "2024-03-20",
    "2024-07-02",
    "2025-09-20",
    "2025-09-21",
    *[date(2025, 11, d).isoformat() for d in range(12, 31)],
]


def _passing_other_tables() -> list[SuiteReport]:
    return [
        SuiteReport(
            name="fact_taxi_daily",
            row_count=1004,
            total_checks=9,
            passed_checks=9,
            failed_checks=0,
            success=True,
            checks=[
                CheckResult(
                    expectation_type="expect_column_mean_to_be_between",
                    column="trip_count",
                    success=True,
                    summary="observed=153200.0000",
                    description=describe_check("expect_column_mean_to_be_between", "trip_count"),
                    min_value=80000,
                    max_value=160000,
                    observed_value=153200.0,
                    element_count=1004,
                ),
                CheckResult(
                    expectation_type="expect_column_median_to_be_between",
                    column="trip_count",
                    success=True,
                    summary="observed=122938.0000",
                    description=describe_check("expect_column_median_to_be_between", "trip_count"),
                    min_value=80000,
                    max_value=160000,
                    observed_value=122938.0,
                    element_count=1004,
                ),
            ],
        ),
        SuiteReport(
            name="fact_air_quality_daily_sensor",
            row_count=8032,
            total_checks=5,
            passed_checks=5,
            failed_checks=0,
            success=True,
            checks=[
                CheckResult(
                    expectation_type="expect_column_mean_to_be_between",
                    column="hour_coverage_pct",
                    success=True,
                    summary="observed=94.4200",
                    description=describe_check("expect_column_mean_to_be_between", "hour_coverage_pct"),
                    min_value=70.0,
                    max_value=100.0,
                    observed_value=94.42,
                    element_count=8032,
                ),
            ],
        ),
        SuiteReport(
            name="fact_fx_daily",
            row_count=1004,
            total_checks=5,
            passed_checks=5,
            failed_checks=0,
            success=True,
            checks=[
                CheckResult(
                    expectation_type="expect_column_mean_to_be_between",
                    column="eur_per_usd_rate",
                    success=True,
                    summary="observed=0.8935",
                    description=describe_check("expect_column_mean_to_be_between", "eur_per_usd_rate"),
                    min_value=0.80,
                    max_value=1.00,
                    observed_value=0.8935,
                    element_count=1004,
                ),
            ],
        ),
        SuiteReport(name="etl_run_log", row_count=211, total_checks=3, passed_checks=3, failed_checks=0, success=True),
        SuiteReport(
            name="silver_taxi_quality_audit", row_count=33, total_checks=3, passed_checks=3, failed_checks=0, success=True
        ),
        SuiteReport(
            name="silver_air_quality_quality_audit",
            row_count=21,
            total_checks=3,
            passed_checks=3,
            failed_checks=0,
            success=True,
        ),
        SuiteReport(
            name="silver_economics_quality_audit",
            row_count=2,
            total_checks=3,
            passed_checks=3,
            failed_checks=0,
            success=True,
        ),
        SuiteReport(
            name="timescaledb_nyc_weather_hourly",
            row_count=720,
            total_checks=9,
            passed_checks=9,
            failed_checks=0,
            success=True,
            checks=[
                CheckResult(
                    expectation_type="expect_column_mean_to_be_between",
                    column="temperature_2m_c",
                    success=True,
                    summary="observed=9.4200",
                    description=describe_check("expect_column_mean_to_be_between", "temperature_2m_c"),
                    min_value=-15.0,
                    max_value=35.0,
                    observed_value=9.42,
                    element_count=720,
                ),
            ],
        ),
    ]


def _citywide_report(strict_fails: bool) -> SuiteReport:
    pm25_mostly = MODE_PM25_MOSTLY["strict"] if strict_fails else MODE_PM25_MOSTLY["baseline"]
    pm_null_chk = CheckResult(
        expectation_type="expect_column_values_to_not_be_null",
        column="network_mean_pm25",
        success=not strict_fails,
        summary="unexpected=24 (2.39%)" if strict_fails else "unexpected=24 (2.39%)",
        sample_failures=list(TWENTY_FOUR_NULL_DATES) if strict_fails else [],
        description=describe_check("expect_column_values_to_not_be_null", "network_mean_pm25"),
        mostly=pm25_mostly,
        unexpected_count=24,
        unexpected_percent=2.3904,
        element_count=1004,
    )
    return SuiteReport(
        name="fact_air_quality_daily_citywide",
        row_count=1004,
        total_checks=6,
        passed_checks=5 if strict_fails else 6,
        failed_checks=1 if strict_fails else 0,
        success=not strict_fails,
        checks=[
            pm_null_chk,
            CheckResult(
                expectation_type="expect_column_mean_to_be_between",
                column="network_mean_pm25",
                success=True,
                summary="observed=7.8200",
                description=describe_check("expect_column_mean_to_be_between", "network_mean_pm25"),
                min_value=3.0,
                max_value=20.0,
                observed_value=7.82,
                element_count=980,
            ),
            CheckResult(
                expectation_type="expect_column_median_to_be_between",
                column="network_mean_pm25",
                success=True,
                summary="observed=6.4700",
                description=describe_check("expect_column_median_to_be_between", "network_mean_pm25"),
                min_value=3.0,
                max_value=20.0,
                observed_value=6.47,
                element_count=980,
            ),
        ],
    )


def sample_all_pass_baseline() -> dict:
    reports = [*_passing_other_tables()[:2], _citywide_report(strict_fails=False), *_passing_other_tables()[2:]]
    total_checks = sum(r.total_checks for r in reports)
    return {
        "generated_at_utc": GENERATED_UTC,
        "target": "all",
        "mode": "baseline",
        "mode_thresholds": dict(MODE_PM25_MOSTLY),
        "overall_success": True,
        "total_checks": total_checks,
        "passed_checks": total_checks,
        "failed_checks": 0,
        "reports": reports,
    }


def sample_strict_21_null() -> dict:
    reports = [*_passing_other_tables()[:2], _citywide_report(strict_fails=True), *_passing_other_tables()[2:]]
    total_checks = sum(r.total_checks for r in reports)
    failed_checks = sum(r.failed_checks for r in reports)
    return {
        "generated_at_utc": GENERATED_UTC,
        "target": "all",
        "mode": "strict",
        "mode_thresholds": dict(MODE_PM25_MOSTLY),
        "overall_success": False,
        "total_checks": total_checks,
        "passed_checks": total_checks - failed_checks,
        "failed_checks": failed_checks,
        "reports": reports,
    }


def sample_weather_only() -> dict:
    weather = _passing_other_tables()[-1]
    return {
        "generated_at_utc": GENERATED_UTC,
        "target": "weather",
        "mode": "strict",
        "mode_thresholds": dict(MODE_PM25_MOSTLY),
        "overall_success": True,
        "total_checks": weather.total_checks,
        "passed_checks": weather.passed_checks,
        "failed_checks": 0,
        "reports": [weather],
    }


def sample_oversized_failure() -> dict:
    # 120 non-contiguous failing dates (every 2 days) plus 28 failing tables to test truncation + attachment
    scattered_dates = [(date(2025, 1, 1) + timedelta(days=i * 2)).isoformat() for i in range(120)]
    many_reports: list[SuiteReport] = []
    for idx in range(28):
        many_reports.append(
            SuiteReport(
                name=f"synthetic_table_{idx:02d}",
                row_count=5000 + idx,
                total_checks=4,
                passed_checks=2,
                failed_checks=2,
                success=False,
                checks=[
                    CheckResult(
                        expectation_type="expect_column_values_to_not_be_null",
                        column="pm25_value",
                        success=False,
                        summary="unexpected=120 (2.40%)",
                        sample_failures=list(scattered_dates),
                        description="pm25_value is not null",
                        mostly=0.99,
                        unexpected_count=120,
                        unexpected_percent=2.40,
                        element_count=5000 + idx,
                    ),
                    CheckResult(
                        expectation_type="expect_column_values_to_be_between",
                        column="sensor_reading",
                        success=False,
                        summary="unexpected=15 (0.30%)",
                        description="sensor_reading is within allowed range",
                        min_value=0.0,
                        max_value=100.0,
                        unexpected_count=15,
                        unexpected_percent=0.30,
                        element_count=5000 + idx,
                    ),
                ],
            )
        )
    return {
        "generated_at_utc": GENERATED_UTC,
        "target": "all",
        "mode": "strict",
        "mode_thresholds": dict(MODE_PM25_MOSTLY),
        "overall_success": False,
        "total_checks": 28 * 4,
        "passed_checks": 28 * 2,
        "failed_checks": 28 * 2,
        "reports": many_reports,
    }


def _assert_embed_limits(embed_dict: dict) -> None:
    title = embed_dict.get("title", "")
    desc = embed_dict.get("description", "")
    footer = (embed_dict.get("footer") or {}).get("text", "")
    fields = embed_dict.get("fields", [])

    assert len(title) <= EMBED_TITLE_LIMIT, f"title exceeded {EMBED_TITLE_LIMIT}: {len(title)}"
    assert len(desc) <= EMBED_DESCRIPTION_LIMIT, f"description exceeded {EMBED_DESCRIPTION_LIMIT}: {len(desc)}"
    assert len(fields) <= EMBED_MAX_FIELDS, f"fields exceeded {EMBED_MAX_FIELDS}: {len(fields)}"

    total = len(title) + len(desc) + len(footer)
    for f in fields:
        assert len(f["name"]) <= EMBED_FIELD_NAME_LIMIT, f"field name too long: {len(f['name'])}"
        assert len(f["value"]) <= EMBED_FIELD_VALUE_LIMIT, f"field value too long: {len(f['value'])}"
        total += len(f["name"]) + len(f["value"])
    assert total <= EMBED_TOTAL_LIMIT, f"total embed chars exceeded {EMBED_TOTAL_LIMIT}: {total}"


async def _assert_views() -> None:
    view = DQActionView()
    buttons = [c for c in view.children if isinstance(c, discord.ui.Button)]
    assert len(buttons) == 2, f"Expected 2 buttons on DQActionView, got {len(buttons)}"
    assert [b.custom_id for b in buttons] == ["dq_strict_btn", "dq_base_btn"]
    assert all(b.style == discord.ButtonStyle.secondary for b in buttons)
    assert all("SLA" not in (b.label or "") for b in buttons)
    assert "2%" in (buttons[0].label or "") and "5%" in (buttons[1].label or "")

    assert build_report_view(sample_all_pass_baseline()) is not None
    assert build_report_view(sample_weather_only()) is None
    taxi_only = {
        "target": "taxi",
        "mode": "strict",
        "reports": [_passing_other_tables()[0]],
    }
    assert build_report_view(taxi_only) is None


def run_assertions() -> dict[str, dict]:
    asyncio.run(_assert_views())

    # Date collapsing test
    collapsed_24, was_cut = collapse_date_ranges(TWENTY_FOUR_NULL_DATES, max_chars=500)
    assert not was_cut
    assert (
        collapsed_24
        == "2024-02-01, 2024-03-20, 2024-07-02, 2025-09-20 to 2025-09-21, 2025-11-12 to 2025-11-30 (24 days)"
    ), collapsed_24

    samples = {
        "a_all_pass_baseline": sample_all_pass_baseline(),
        "b_strict_24_null": sample_strict_21_null(),
        "c_weather_only": sample_weather_only(),
        "d_oversized_failure": sample_oversized_failure(),
    }

    outputs: dict[str, dict] = {}
    for key, res in samples.items():
        embed, attachment = build_discord_report(res, verbose=False)
        d = embed.to_dict()
        _assert_embed_limits(d)
        raw_text = json.dumps(d)
        assert "expect_" not in raw_text, f"Raw expect_ leaked in non-verbose {key}: {raw_text}"
        outputs[key] = d

        # Also validate verbose embed stays within limits and keeps human-readable output
        v_embed, _ = build_discord_report(res, verbose=True)
        v_dict = v_embed.to_dict()
        _assert_embed_limits(v_dict)
        assert "expect_" not in json.dumps(v_dict), f"Raw expect_ leaked in verbose {key}"

        if key == "d_oversized_failure":
            assert attachment is not None, "Expected .txt overflow attachment for oversized case"

    # Case-specific behavioral assertions
    a_d = outputs["a_all_pass_baseline"]
    assert a_d["title"] == "Data quality: all 46 checks passed"
    assert "baseline (PM2.5 null tolerance 5%)" in a_d["description"]
    assert a_d["footer"]["text"] == GENERATED_UTC
    assert len(a_d.get("fields", [])) == 1  # only near-boundary metric field, no per-table boilerplate
    assert "trip_count mean 153,200 (allowed 80,000 to 160,000)" in a_d["fields"][0]["value"]
    assert "eur_per_usd_rate" not in a_d["fields"][0]["value"]  # non-boundary metric omitted

    b_d = outputs["b_strict_24_null"]
    assert b_d["title"] == "Data quality: 1 of 46 checks failed"
    assert "strict (PM2.5 null tolerance 2%)" in b_d["description"]
    fail_val = b_d["fields"][0]["value"]
    assert "`fact_air_quality_daily_citywide`" in fail_val
    assert "24 of 1,004 rows (2.39%)" in fail_val
    assert "Strict allows 2%; baseline allows 5%, so it passes under baseline." in fail_val
    assert "2024-02-01, 2024-03-20, 2024-07-02, 2025-09-20 to 2025-09-21, 2025-11-12 to 2025-11-30 (24 days)" in fail_val
    assert b_d["fields"][1]["value"] == "8 other tables passed."

    c_d = outputs["c_weather_only"]
    assert "mode" not in c_d["description"].lower()
    assert "strict" not in c_d["description"].lower()
    assert "baseline" not in c_d["description"].lower()
    assert c_d.get("fields", []) == []

    # Check range-boundary truncation in (d) never splits YYYY-MM-DD mid-token
    d_first_val = outputs["d_oversized_failure"]["fields"][0]["value"]
    assert " more)" in d_first_val
    # Confirm every partial date prefix before " (" has complete 10-char dates
    date_line = [ln for ln in d_first_val.splitlines() if ln.startswith("Dates/values:")][0]
    body = date_line.removeprefix("Dates/values: ").rsplit(" (", 1)[0]
    for tok in body.split(", "):
        assert len(tok) in (10, 24), f"Cut mid-token: {tok!r}"

    # Verify live CSV DQ runner (baseline & strict) renders cleanly within Discord limits
    live_base = run_dq_checks(target="all", mode="baseline")
    assert live_base["overall_success"] is True, live_base
    assert live_base["total_checks"] == 46, live_base["total_checks"]
    for verb in (False, True):
        live_embed, _ = build_discord_report(live_base, verbose=verb)
        live_dict = live_embed.to_dict()
        _assert_embed_limits(live_dict)
        assert "expect_" not in json.dumps(live_dict), f"Raw expect_ leaked in live baseline verbose={verb}"

    return outputs


if __name__ == "__main__":
    rendered = run_assertions()
    print(json.dumps(rendered, indent=2))
    print("\nALL_ASSERTIONS_PASSED")
