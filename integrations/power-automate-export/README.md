# Integration 3: Power Automate Cloud Flow (Dropbox -> SMTP Email -> Mobile Alert)

This integration exports a normalized period JSON report from the NYC Analytics Gold dataset (`fact_taxi_air_quality_daily.csv` joined with `fact_fx_daily.csv`), uploads it via the Dropbox API v2, and triggers an automated **Power Automate** cloud flow that:

1. Detects the newly uploaded JSON file in Dropbox
2. Reads and parses the JSON payload
3. Sends a formatted HTML summary email via **SMTP** (e.g., Resend SMTP or Gmail SMTP) containing the report date in the Subject, KPI totals, and the first 5 daily rows in an HTML table
4. Sends an instant mobile push alert via **Slack (`Post message (V2)`)** (Standard connector requiring no Office 365 / Teams subscription, replacing the retired `flowpush` mobile connector)

---

## Architecture

```
integrations/data/*.csv
   │
   ▼  python export_and_upload.py --month 2026-09
Dropbox (/nyc-analytics-reports/nyc_analytics_2026-09_<ts>.json)
   │
   ▼  Power Automate Trigger: Dropbox - When a file is created (properties only)
   ├──▶ Dropbox - Get file content (File: body/Id)
   ├──▶ Data Operation - Parse JSON (parse_json_schema.json)
   ├──▶ Data Operation - Select + Create HTML table (first 5 rows)
   ├──▶ SMTP - Send Email (V3) (Subject includes report_date + period_label)
   └──▶ Slack - Post message (V2) (Mobile push notification to super-admin Slack)
```

---

## Step 1: Create a Free Dropbox App & Get an Upload Token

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
4. Return to the **Settings** tab -> **OAuth 2 -> Generated access token** -> click **Generate**.
5. Copy `.env.example` to `.env`:
   ```powershell
   cd integrations/power-automate-export
   Copy-Item .env.example .env
   ```
   Paste the token into `DROPBOX_ACCESS_TOKEN=` inside `.env`.

---

## Step 2: Test Local Export & Dropbox Upload

No third-party Python packages are required (standard library only). Verify the JSON export locally first:

```powershell
# Local dry-run (writes to integrations/power-automate-export/exports/ only)
python integrations/power-automate-export/export_and_upload.py --month 2026-09 --no-upload

# Live upload to Dropbox (first upload creates /nyc-analytics-reports)
python integrations/power-automate-export/export_and_upload.py --month 2026-09
```

You can also export any month (`--month 2026-08`) or custom multi-month range (`--start-date 2026-07-01 --end-date 2026-09-30`). Run one upload **before** building the flow so `/nyc-analytics-reports` exists in Dropbox.

---

## Step 3: Build the Power Automate Cloud Flow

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
2. Run:
   ```powershell
   python integrations/power-automate-export/export_and_upload.py --month 2026-09
   ```
   *(or pass `--start-date 2026-07-01 --end-date 2026-09-30` for a multi-month period).*
3. Show the `.json` file landing in Dropbox `/nyc-analytics-reports`.
4. Show Power Automate **28-day run history** -> **Succeeded** run.
5. Show the received HTML email (with the date in the Subject, KPI totals, and first 5 daily rows table) and the **Slack** mobile push notification arriving on your phone.
