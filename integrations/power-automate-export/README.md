# Integration 3: Power Automate Cloud Flow (Dropbox -> SMTP Email -> Mobile Alert)

This integration exports a normalized period JSON report from the NYC Analytics Gold dataset (`fact_taxi_air_quality_daily` joined with `fact_fx_daily`), uploads it via the Dropbox API v2, and triggers the existing **Power Automate** cloud flow that:

1. Detects the newly uploaded JSON file in Dropbox
2. Reads and parses the JSON payload
3. Sends a formatted HTML summary email via **SMTP** (e.g., Resend SMTP or Gmail SMTP) containing the report date in the Subject, KPI totals, and the first 5 daily rows in an HTML table
4. Sends an instant mobile push alert via **Slack (`Post message (V2)`)** (Standard connector requiring no Office 365 / Teams subscription, replacing the retired `flowpush` mobile connector)

---

## Architecture

- **Primary (Fabric -> Dropbox -> Power Automate):** `nb_export_downstream` runs at the end of `pl_nyc_analytics_master` (or standalone with `REPORT_MONTH` / `START_DATE` / `END_DATE` parameters), builds the period JSON directly from `lh_gold.dbo.fact_taxi_air_quality_daily` + `lh_gold.dbo.fact_fx_daily`, archives it under `lh_gold/Files/exports/`, and uploads directly to Dropbox `/nyc-analytics-reports` (using `lh_bronze/Files/_secrets/dropbox.json`).
- **Offline fallback:** `export_and_upload.py` can use local `integrations/data/*.csv` snapshots when Fabric is unavailable and those snapshots exist. This is not required by the Discord bot.

```
Fabric lh_gold (local CSV script is an optional offline fallback)
   │
   ▼  Dropbox (/nyc-analytics-reports/nyc_analytics_<period>_<ts>.json)
   │
   ▼  Power Automate Trigger: Dropbox - When a file is created (properties only)
   ├──▶ Dropbox - Get file content (File: body/Id)
   ├──▶ Data Operation - Parse JSON (parse_json_schema.json)
   ├──▶ Data Operation - Select + Create HTML table (first 5 rows)
   ├──▶ SMTP - Send Email (V3) (Subject includes report_date + period_label)
   └──▶ Slack - Post message (V2) (Mobile push notification to super-admin Slack)
```

---

## Step 1: Configure Dropbox credentials in Fabric

1. Sign in to [Dropbox App Console](https://www.dropbox.com/developers/apps) and click **Create app**.
2. Choose:
   - **API**: `Scoped access`
   - **Type of access**: `Full Dropbox` (recommended so `/nyc-analytics-reports` is easy to browse directly in Dropbox and Power Automate) *or* `App folder` (stores files under `/Apps/<YourAppName>/nyc-analytics-reports`).
   - **Name**: e.g., `nyc-analytics-exporter`
3. Open the **Permissions** tab, check:
   - `files.content.write`
   - `files.content.read`
   - `files.metadata.read`
   Click **Submit**.
4. For unattended runs, use OAuth refresh-token credentials. In the Dropbox OAuth authorization URL, request `token_access_type=offline`; exchange the returned authorization code at `/oauth2/token` and securely keep the returned `refresh_token`. See the [Dropbox OAuth guide](https://developers.dropbox.com/oauth-guide). Store it in the git-ignored Fabric file `lh_bronze/Files/_secrets/dropbox.json` with `app_key`, `app_secret`, `refresh_token`, and optional `target_folder`. A generated `access_token` works for a short demo but expires. Keep credentials out of Git and notebook parameters.
5. If syncing TimescaleDB for the Discord bot, also create `lh_bronze/Files/_secrets/timescaledb.json` with `host`, `port`, `dbname`, `user`, `password`, and optional `sslmode`.

---

## Step 2: Publish and run the Fabric export

Publish `nb_export_downstream` and the updated `pl_nyc_analytics_master` pipeline to the same Fabric workspace. The notebook logical ID must match the pipeline reference. The master pipeline passes `MONTHS_JSON` from `Resolve months` by default; `export_month` or `export_start_date`/`export_end_date` override it. Date ranges must be real calendar dates. With no period override, the notebook uses the latest complete month in Gold.

The new `export_downstream` pipeline parameter defaults to `false` so existing master-pipeline runs keep their prior behavior until setup is complete. After secrets are configured, run the master pipeline with `export_downstream=true`, `export_dropbox=true`, and `sync_timescaledb=true`. Confirm the JSON is archived in `lh_gold/Files/exports/`, uploaded to Dropbox, and the TimescaleDB sync succeeds. Dropbox upload triggers the existing flow; no cron job is needed. Keep `export_downstream` enabled in the Fabric run/schedule configuration to publish on regular pipeline runs.

## Optional: Local export fallback when Fabric is unavailable

The local fallback requires Gold CSV snapshots and is separate from the Fabric-first flow. Copy `.env.example` to `.env` and fill in the Dropbox fields only if you plan to upload (the dry run does not need them). Verify a local export with:

```powershell
# Local dry-run (writes to integrations/power-automate-export/exports/ only)
python integrations/power-automate-export/export_and_upload.py --month 2026-09 --no-upload

# Live upload to Dropbox (first upload creates /nyc-analytics-reports)
python integrations/power-automate-export/export_and_upload.py --month 2026-09
```

You can export a month (`--month 2026-08`) or custom date range (`--start-date 2026-07-01 --end-date 2026-09-30`). The Dropbox folder must exist and the local script needs its own local Dropbox credentials.

---

## Step 3: Verify the existing Power Automate Cloud Flow (or create it once)

If the flow already exists, do not create a duplicate. Verify it is enabled, watches the Dropbox folder configured above, and its Parse JSON / email / Slack actions still match the payload contract below. The remaining instructions describe the flow to build if it has not yet been created.

Open [make.powerautomate.com](https://make.powerautomate.com) using a **Work or School (Microsoft Entra ID)** account (e.g., your `.onmicrosoft.com` admin account — personal `@gmail.com` / `@outlook.com` accounts are rejected by the Power Automate portal).

Go to **Create -> Automated cloud flow**:
- **Flow name**: `NYC Analytics Period Report`
- **Trigger**: Search `Dropbox` -> select **When a file is created (properties only)** -> click **Create**.

*(Keep the exact default action titles below so dynamic expressions resolve cleanly.)*

### 1. Trigger — `When a file is created (properties only)` (Dropbox)
- Sign in to your Dropbox account when prompted (does not need to match your Power Automate login email).
- **Folder**: Pick `/nyc-analytics-reports` *(or `/Apps/<YourAppName>/nyc-analytics-reports`)*.

### 2. Action — `Get file content` (Dropbox)
- Add action -> **Dropbox -> Get file content**.
- **File**: Dynamic content **`body/Id`** (*"The unique id of the file or folder."*) from the trigger.
- **Infer Content Type**: `Yes` (default).

### 3. Action — `Parse JSON` (Data Operation)
- Add action -> **Data Operation -> Parse JSON**.
- **Content**: Dynamic content **`File content`** from `Get file content` *(or expression `json(string(body('Get_file_content')))` if needed)*.
- **Schema**: Paste the full contents of [`parse_json_schema.json`](parse_json_schema.json) (allows `null` values cleanly for optional metrics).

### 4. Action — `Select` (Data Operation — first 5 daily rows)
- Add action -> **Data Operation -> Select**.
- **From** (`fx` Expression tab):
  ```text
  take(body('Parse_JSON')?['rows'], 5)
  ```
- **Map** (Key / `fx` Expression value):
  | Key | Expression |
  | --- | --- |
  | `Date` | `item()?['date']` |
  | `Trips` | `item()?['trip_count']` |
  | `Revenue USD` | `item()?['total_amount_usd']` |
  | `Revenue EUR` | `item()?['total_amount_eur']` |
  | `Mean PM2.5` | `item()?['network_mean_pm25']` |

### 5. Action — `Create HTML table` (Data Operation)
- Add action -> **Data Operation -> Create HTML table**.
- **From**: Dynamic content **`Output`** from `Select` (`Columns`: `Automatic`).

### 6. Action — `Send Email (V3)` (SMTP)
> **Why SMTP instead of Gmail or Mail connectors?**  
> Google blocks consumer `@gmail.com` accounts on the Power Automate **Gmail** connector from running in flows alongside third-party connectors such as Dropbox, and Microsoft's **Mail (`Send an email notification (V3)`)** connector returns `401 Unauthorized` on newer Entra tenants. The **SMTP** Standard connector works cleanly alongside Dropbox with no connector restrictions.

- Add action -> search **`SMTP`** -> **Send Email (V3)**.
- Configure connection with your SMTP server (for example Resend SMTP `smtp.resend.com` or Gmail `smtp.gmail.com` with App Password, port `587` / `465`, **Enable SSL**: `Yes`).
- **From Address** / **To Address**: sender and recipient addresses.
- **Subject**:
  ```text
  [NYC Analytics] Period Report Ready - @{body('Parse_JSON')?['report_date']} (@{body('Parse_JSON')?['period_label']})
  ```
- **Body**: Toggle **`</>` (Code View)** and paste:
  ```html
  <p>A new NYC Analytics period report has been uploaded to Dropbox.</p>
  <ul>
    <li><b>Period:</b> @{body('Parse_JSON')?['period_start']} to @{body('Parse_JSON')?['period_end']} (@{body('Parse_JSON')?['record_count']} days)</li>
    <li><b>Total Trips:</b> @{body('Parse_JSON')?['summary']?['total_trips']}</li>
    <li><b>Total Revenue (USD):</b> $@{body('Parse_JSON')?['summary']?['total_revenue_usd']}</li>
    <li><b>Total Revenue (EUR):</b> €@{body('Parse_JSON')?['summary']?['total_revenue_eur']}</li>
    <li><b>Avg PM2.5 (ug/m3):</b> @{body('Parse_JSON')?['summary']?['avg_pm25_ugm3']}</li>
  </ul>
  <p><b>First 5 Daily Rows:</b></p>
  @{body('Create_HTML_table')}
  ```
- Under **Advanced parameters**, set **Body is HTML**: **`Yes`**.

### 7. Action — `Post message (V2)` (Slack — Mobile Push Replacement for Retired `flowpush`)
Microsoft retired the standalone Power Automate mobile app and the **`Notifications` (`flowpush`) -> `Send me a mobile notification`** action on **August 31, 2026**. Because bare `.onmicrosoft.com` Entra accounts without an Office 365 license also lack Microsoft Teams mailboxes, use **Slack** (a **Standard / free** Power Automate connector) for guaranteed phone push alerts:
- Add action -> search **`Slack`** -> **Post message (V2)**.
- Sign into your Slack workspace and select your alert channel (e.g., `#admin-alerts`).
- Set **Message Text** using Dynamic Content from `Parse JSON`:
  ```text
  NYC Analytics report @{body('Parse_JSON')?['period_label']} (@{body('Parse_JSON')?['report_date']}) uploaded to Dropbox & emailed! Total trips: @{body('Parse_JSON')?['summary']?['total_trips']}
  ```
- Install the **Slack** mobile app on your phone (with notifications enabled) to receive the live push alert. *(Alternatively, if your tenant has an Office 365 license, use **Microsoft Teams -> `Post message in a chat or channel`**.)*

---

## Step 4: Recording the Silent Demo Video

1. Show `make.powerautomate.com` with the flow **On** and actions expanded.
2. Run the Fabric master pipeline with a specific `export_month` (for example `2026-09`) or date range and downstream export enabled. For an ad-hoc period without rerunning ETL, set `REPORT_MONTH` (or `START_DATE` and `END_DATE`) on `nb_export_downstream` and run it. If Fabric is unavailable and local snapshots exist, use:
   ```powershell
   python integrations/power-automate-export/export_and_upload.py --month 2026-09
   ```
3. Show the `.json` file landing in the configured Dropbox folder.
4. Show Power Automate run history -> **Succeeded** run.
5. Show the received HTML email (date in subject, KPI totals, first 5 daily rows) and Slack mobile push notification.
