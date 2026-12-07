# NYC Urban Mobility, Air Quality & Macroeconomic Analytics

This Microsoft Fabric project connects three datasets that rarely sit in the same warehouse: New York City Yellow Taxi trips, hourly PM2.5 readings from OpenAQ v3 air-quality monitors, and macroeconomic series from the European Central Bank and the World Bank. Over a 33-month window (`2024-01` through `2026-09`), the pipeline explores how urban ridership moves alongside daily and hourly particulate matter, how daily taxi revenue translates between USD and EUR across market holidays, and how recent U.S. and Eurozone GDP sits as long-run context behind short-term city data.

Working across these sources together exposes real data-engineering problems that isolated toy datasets skip. Yellow Taxi Parquet files contain 2.96 to 4.59 million trips per month, mixed with DST clock anomalies, zero-distance rides, negative fares (both reversal pairs and pre-`2025-12` `VendorID = 2` Flex Fare residuals), and stray out-of-month timestamps. Street-level air-quality data comes from sparse monitoring stations with sensor dropouts and maintenance flags, and ECB exchange rates pause on weekends and holidays while taxis run every day. Rather than smoothing these quirks away before loading, the pipeline preserves source accountability from Bronze through Gold and exposes both metrics and quality flags downstream.

---

## How the Pipeline Works

One master Fabric pipeline (`pl_nyc_analytics_master`) coordinates the entire flow around a single month selection resolved at startup by `nb_resolve_taxi_months`. Downstream notebooks ingest only the requested months, isolate anomalies into Silver quarantine tables without dropping records, rebuild month-scoped Gold star-schema facts, and run cross-layer reconciliation before writing run status to `etl_run_log`.

```mermaid
flowchart LR
    subgraph Sources["External Data Sources"]
        TLC["NYC TLC Parquet + Zone CSV"]
        OAQ["OpenAQ v3 API (8 AirNow Monitors)"]
        WB["World Bank v2 API (NY.GDP.MKTP.CD)"]
        ECB["ECB Data API (EXR/D.USD.EUR.SP00.A)"]
    end

    subgraph Master["Orchestration: pl_nyc_analytics_master"]
        RES["nb_resolve_taxi_months"]
    end

    subgraph Bronze["lh_bronze (Files + Normalized Delta)"]
        B1["Files/taxi/*.parquet + taxi_zone_lookup.csv"]
        B2["nb_ingest_openaq -> raw JSON + bronze_openaq_*"]
        B3["nb_ingest_world_bank -> bronze_world_bank_gdp"]
        B4["nb_ingest_ecb_fx -> bronze_ecb_fx"]
    end

    subgraph Silver["lh_silver (Classified + Quarantined + Audited)"]
        S1["nb_taxi_silver -> silver_taxi + quarantine + audit"]
        S2["nb_build_silver_air_quality -> silver_air_quality_* + audit"]
        S3["nb_build_silver_economics -> silver_world_bank_gdp + silver_ecb_fx + audit"]
    end

    subgraph Gold["lh_gold (Star Schema + Run Log)"]
        G1["nb_taxi_gold -> dim_date, dim_taxi_zone, fact_taxi_daily, fact_taxi_hourly_zone"]
        G2["nb_air_quality_gold -> dim_air_quality_sensor, fact_air_quality_*"]
        G3["nb_economics_gold -> dim_currency, dim_country, fact_gdp_annual, fact_fx_daily"]
        G4["nb_taxi_air_quality_gold -> fact_taxi_air_quality_daily"]
        VAL["nb_validate_pipeline_run -> etl_run_log"]
    end

    subgraph Serve["Warehouse & Notebook Insights"]
        WH["wh_nyc_analytics (18 SQL Views)"]
        VIS["nb_analytics_insights (Charts & KPIs)"]
    end

    RES --> TLC & OAQ & WB & ECB
    TLC --> B1 --> S1 --> G1
    OAQ --> B2 --> S2 --> G2
    WB --> B3 --> S3 --> G3
    ECB --> B4 --> S3
    G1 & G2 --> G4
    G4 & G3 --> VAL
    G1 & G2 & G3 & G4 & VAL --> WH
    G1 & G2 & G3 & G4 --> VIS
```

---

## Key Engineering & Analytical Choices

Every monthly Silver and Gold table writes through Delta `replaceWhere` bounded to the active months (for example `local_date >= month_start AND local_date < month_end` or integer `date_key` ranges). Single-month backfills and nonconsecutive re-runs therefore leave unrelated history untouched and avoid duplicate rows.

Source records are never silently dropped. Trips with invalid timelines (such as dropoffs recorded before pickups during DST fall-back) or out-of-month timestamps go to quarantine tables rather than failing quietly or corrupting adjacent months. Valid edge cases stay in Silver with explicit boolean flags, and every Bronze-to-Silver and Silver-to-Gold boundary verifies zero unexplained row-count drift. Across the 33-month dataset, that preserves long-distance, long-duration, and clock-skew records that typical pre-filters discard.

Taxi financial reporting keeps gross and net accounting separate. Negative `fare_amount` and `total_amount` values in raw TLC files come from two distinct sources: paired reversal records (`payment_type` `3` no-charge and `4` dispute rows) and an 11-month reporting shift (`2024-12-30` through `2025-11-30`) in `VendorID = 2` `payment_type = 0` (Flex Fare) trips, where reported fares and totals ran roughly half as high per mile (`85k–347k` negative rows per month) before returning to `0.36%–1.14%` overall negative rates from `2025-12` onward (`2025-11-30` marks a structural break; upstream vendor reason unconfirmed). Gold facts publish both gross nonnegative totals and signed net totals side by side alongside counts by `payment_type`. Zero-distance rides likewise stay `0.0` inside `avg_distance_miles`, paired with `avg_positive_distance_miles` for comparison.

For air quality and foreign exchange, the models prefer explicit gaps and provenance over silent interpolation. The air-quality layer reads eight validated AirNow reference monitors rather than mixing uncalibrated sensors or coercing missing flag metadata to unflagged. Daily citywide PM2.5 requires at least 4 sensors meeting 75% valid hourly coverage (on DST-aware 23-, 24-, or 25-hour local days), leaving days below threshold as `NULL` instead of `0`. Because ECB does not publish `EUR/USD` rates on weekends or TARGET holidays, `fact_fx_daily` uses a 14-day Bronze lookback window to carry forward the most recent business-day rate while storing `rate_observation_date` and `is_carry_forward_rate` for auditing.

---

## What the Data Shows and Current Limitations

Across `33` months (`2024-01` through `2026-09`, `1,004` calendar days, `123.5M` trips, and `980` days meeting air-quality coverage after `24` low-coverage days), the charts in [nb_analytics_insights](nb_analytics_insights.Notebook/notebook-content.py) tell a clear story alongside explicit data boundaries:

- **Taxi ridership does not drive daily citywide PM2.5:** Across all `980` reliable days, daily trip counts and network PM2.5 show almost no linear relationship (`Pearson r = -0.024`). The highest pollution spike in the dataset (`82.85 µg/m³` on `2026-07-16`) occurred during an ordinary `132k`-trip day (consistent with regional haze/weather rather than extra cabs), while the sharpest ridership drops (`26,039` trips on `2026-02-23` and `44,858` on `2026-01-25`) aligned with winter weather and holidays. What *does* align is the daily clock: taxi demand peaks at `18:00`, whereas network PM2.5 follows a bimodal curve (morning rush around `07:00`, midday atmospheric mixing dip between `12:00` and `15:00`, and an evening buildup peaking around `21:00`).
- **Higher USD trip revenue was largely offset in Euros by exchange rates:** Average USD revenue per eligible trip climbed in `2025–2026`, yet EUR revenue per trip remained comparatively flat (`~€25–€28`) because the Euro strengthened `+17.4%` against the US dollar from `1.0198` (`2025-01-13`) to `1.1974` (`2026-01-28`).
- **Why keeping raw edge cases visible mattered:** Preserving negative fares, zero-distance rides, and sensor gaps rather than pre-filtering them revealed both the `24` low-coverage monitor days (`3` in 2024, `2` in September 2025, `19` in mid-to-late November 2025) and the `2024-12-30`–`2025-11-30` `VendorID = 2` Flex Fare break that would otherwise masquerade as sudden 3.5× December revenue growth.

Coverage still bounds what can be claimed from external sources. Eight fixed AirNow monitors measure a citywide monitoring-network average rather than neighborhood pollution across 260+ taxi zones, so `fact_taxi_hourly_zone` supports demand analysis without implying zone-level pollution causality, and World Bank annual GDP sits strictly as a multi-year macro backdrop behind a 33-month operational window.

On the serving side, Power BI semantic models and live dashboards have not been built inside Fabric yet. Visual analysis currently runs inside [nb_analytics_insights](nb_analytics_insights.Notebook/notebook-content.py), [wh_nyc_analytics](wh_nyc_analytics.Warehouse/wh_nyc_analytics.sqlproj) exposes all 18 dimension, fact, and audit views over T-SQL, and the `integrations/` stack adds live Grafana weather monitoring, Great Expectations Discord checks, and Power Automate reporting.

Column-level schemas and grain definitions are documented in [Data Dictionary & Source-to-Target Lineage](docs/data_dictionary_and_lineage.md), and data-quality rules are detailed in [Governance, Data Quality Rules & Analytical Assumptions](docs/governance_and_quality_rules.md).

---

## Project Structure

| Component | Purpose | Location |
| --- | --- | --- |
| Master Pipeline | Resolves months, runs parallel ingestion, Silver, Gold, and final checks | [pl_nyc_analytics_master](pl_nyc_analytics_master.DataPipeline/pipeline-content.json) |
| Taxi Ingestion Pipeline | Downloads monthly NYC TLC Parquet files into Bronze with retries | [pl_ingest_taxi](pl_ingest_taxi.DataPipeline/pipeline-content.json) |
| Month Resolver | Validates `MONTHS_JSON` or discovers existing Bronze Parquet months | [nb_resolve_taxi_months](nb_resolve_taxi_months.Notebook/notebook-content.py) |
| OpenAQ Ingestion | Fetches OpenAQ v3 sensor metadata, hourly readings, and flags | [nb_ingest_openaq](nb_ingest_openaq.Notebook/notebook-content.py) |
| World Bank & ECB Ingestion | Fetches `NY.GDP.MKTP.CD` annual GDP and daily ECB `USD/EUR` FX | [nb_ingest_world_bank](nb_ingest_world_bank.Notebook/notebook-content.py), [nb_ingest_ecb_fx](nb_ingest_ecb_fx.Notebook/notebook-content.py) |
| Silver Layer Notebooks | Schema enforcement, flag classification, quarantine routing, and audit tables | [nb_taxi_silver](nb_taxi_silver.Notebook/notebook-content.py), [nb_build_silver_air_quality](nb_build_silver_air_quality.Notebook/notebook-content.py), [nb_build_silver_economics](nb_build_silver_economics.Notebook/notebook-content.py) |
| Gold Layer Notebooks | Star-schema dimensions, daily/hourly facts, FX carry-forward, combined daily fact | [nb_taxi_gold](nb_taxi_gold.Notebook/notebook-content.py), [nb_air_quality_gold](nb_air_quality_gold.Notebook/notebook-content.py), [nb_economics_gold](nb_economics_gold.Notebook/notebook-content.py), [nb_taxi_air_quality_gold](nb_taxi_air_quality_gold.Notebook/notebook-content.py) |
| Run Validation & Logging | Cross-layer reconciliation writing status rows to `lh_gold.dbo.etl_run_log` | [nb_validate_pipeline_run](nb_validate_pipeline_run.Notebook/notebook-content.py) |
| Analytical Notebook | Generates five visualization panels answering the core project questions | [nb_analytics_insights](nb_analytics_insights.Notebook/notebook-content.py) |
| Fabric Warehouse | SQL database project exposing 18 star-schema and audit views | [wh_nyc_analytics](wh_nyc_analytics.Warehouse/wh_nyc_analytics.sqlproj) |
| Technical Documentation | Schema contracts, lineage, data-quality policies, and operational notes | [Data Dictionary](docs/data_dictionary_and_lineage.md), [Governance & Quality Rules](docs/governance_and_quality_rules.md) |
| Downstream Integrations | Grafana + TimescaleDB weather analytics, Great Expectations Discord bot, and Power Automate Dropbox export | [Weather + Grafana](integrations/weather-grafana/README.md), [Great Expectations Bot](integrations/great-expectations-bot/README.md), [Power Automate Export](integrations/power-automate-export/README.md) |

---

## Running in Microsoft Fabric

1. Store the OpenAQ API token in `lh_bronze/Files/_secrets/openaq.json` (or configure Azure Key Vault settings as described in [Governance & Quality Rules](docs/governance_and_quality_rules.md#4-operations-secrets-and-monitoring)).
2. Trigger `pl_nyc_analytics_master` in one of two mutually exclusive month modes (`nb_resolve_taxi_months` fails fast when both `months` and `discover_months: true` are supplied):

   To ingest and process an explicit list of months:

   ```json
   {
     "months": ["2026-07", "2026-08", "2026-09"],
     "discover_months": false,
     "ingest_taxi": true,
     "ingest_openaq": true,
     "ingest_economics": true
   }
   ```

   To reprocess every valid Yellow Taxi Parquet month already in `lh_bronze/Files/taxi` without re-downloading TLC files (set `ingest_taxi` to `false` explicitly, since its pipeline default is `true`):

   ```json
   {
     "months": [],
     "discover_months": true,
     "ingest_taxi": false,
     "ingest_openaq": true,
     "ingest_economics": true
   }
   ```

3. Downstream publishing is opt-in (`export_downstream` defaults to `false` to preserve existing pipeline behavior). After configuring Dropbox and TimescaleDB secrets, set `export_downstream=true`; leave `export_dropbox=true` and/or `sync_timescaledb=true` enabled as needed. The report period follows the resolved `months` selection unless `export_month` or `export_start_date` / `export_end_date` overrides it. See the [Power Automate export guide](integrations/power-automate-export/README.md) for secret formats and first-run order. Dropbox upload triggers the existing Power Automate flow automatically; no cron job is needed. To publish on every scheduled Fabric pipeline run, enable downstream publishing in that pipeline schedule/configuration.
4. Once Gold validation finishes, run [nb_analytics_insights](nb_analytics_insights.Notebook/notebook-content.py) interactively with `MONTHS_JSON = "[]"` to visualize all available months, or supply a JSON array to inspect a subset.
