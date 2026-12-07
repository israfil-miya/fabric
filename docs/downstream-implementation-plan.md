# Downstream Integration Completion Plan

## Goal

Complete the Fabric-to-Dropbox-to-Power Automate report path and the Fabric-to-TimescaleDB-to-Discord DQ path while preserving the existing `fabric_gold_daily` Grafana feed and keeping local CSVs as an optional development/offline fallback only.

## Implementation checklist

- [x] Review the current uncommitted integration, notebook, pipeline, schema, and deployment changes.
- [x] Verify JSON payload keys and nullability against `parse_json_schema.json` and preserve the existing Dropbox trigger contract.
- [x] Verify the period precedence and ensure invalid calendar dates/ranges fail before export.
- [x] Make the eight `gx_*` table snapshots commit or roll back as one database transaction; fail on empty source snapshots rather than silently retaining stale rows.
- [x] Make requested Dropbox upload and TimescaleDB sync fail clearly when credentials are missing; allow disabling either action explicitly.
- [x] Upload to Dropbox last so the Power Automate trigger fires only after the requested TimescaleDB/Grafana sync work succeeds.
- [x] Ensure missing/empty TimescaleDB datasets are reported as incomplete/failed DQ results, not successful skipped checks.
- [x] Make the deployed bot require TimescaleDB by default; keep CSV fallback for local/offline use when present and explicitly selected/available.
- [x] Keep `fabric_gold_daily` writes as non-destructive UPSERTs and verify the table contract against the weather/Grafana worker.
- [x] Align deployment documentation with the Fabric-first export and specify all Fabric secret formats, pipeline controls, bot environment, first-run order, and Power Automate trigger behavior.
- [ ] Run edited Python syntax checks and local fallback executions (unavailable here: `python.exe`/`py.exe` resolve to inaccessible Windows Store aliases).
- [x] Run static JSON parsing, pipeline-to-notebook ID and parameter checks, payload-schema coverage checks, DQ-to-sync table-name checks, and `git diff --check`.
- [x] Record the external setup/deployment actions that require the user's Fabric/Coolify/Dropbox/Discord accounts; these remain pending and are not claimed as performed.

## External completion steps (after repository changes)

1. Publish `nb_export_downstream` and the updated master pipeline to the Fabric workspace; confirm the notebook's logical ID matches the pipeline reference.
2. Add `lh_bronze/Files/_secrets/dropbox.json` and `lh_bronze/Files/_secrets/timescaledb.json` in Fabric, using the documented property names and actual Coolify endpoint/credentials.
3. Verify Fabric can reach Dropbox and the TimescaleDB host/port; run the downstream notebook with Dropbox upload and DB sync enabled.
4. Confirm an uploaded JSON file appears in the Power Automate Dropbox trigger folder and the flow completes its existing Parse JSON, email, and Slack steps.
5. Redeploy the Discord bot with its TSDB connection variables; run `!dq` and individual targets and confirm no required suite is skipped.
6. Confirm Grafana still reads `fabric_gold_daily` and weather tables after sync.

## Safety/acceptance criteria

- No edits to the Power Automate flow contract/schema unless required to preserve compatibility.
- Fabric snapshot failures leave all prior `gx_*` snapshots intact; they never leave a partial mixture of old/new tables.
- `fabric_gold_daily` is never truncated or cleared by this integration.
- A run cannot be reported as successful when a requested downstream action or required DQ dataset was skipped.
- Local CSV export remains an explicitly documented fallback and is not required by the deployed bot image.
- External account actions are listed as pending if not possible from this workspace.
