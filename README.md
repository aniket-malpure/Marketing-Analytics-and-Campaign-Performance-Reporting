# Marketing Analytics & Campaign Performance Reporting

End-to-end marketing analytics platform ingesting **5M+ daily campaign events**
from five source systems into PostgreSQL, maintaining **10+ marketing KPIs** in
Google Sheets and Excel, powering three Tableau dashboards, and handling
**ad-hoc data requests** with 95%+ SLA compliance.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  SOURCE SYSTEMS                                             │
│  Marketo · Salesforce · Google Ads · HubSpot · LinkedIn    │
└───────────────────┬─────────────────────────────────────────┘
                    │ 5M+ events/day
                    ▼
┌─────────────────────────────────────────────────────────────┐
│  pipelines/etl_pipeline.py                                  │
│  · Parallel extraction per source                           │
│  · Bulk-insert to raw.campaign_events (50k row batches)     │
│  · Aggregation → curated.campaign_daily_metrics             │
│  · Refresh Tableau materialized views                       │
└───────────────────┬─────────────────────────────────────────┘
                    │
         ┌──────────┼────────────┐
         ▼          ▼            ▼
┌──────────────┐ ┌───────────┐ ┌──────────────────────────┐
│ kpi_tracker  │ │  Tableau  │ │  adhoc_reports.py        │
│ .py          │ │ connector │ │  Priority: urgent/std/low │
│              │ │ .py       │ │  Formats: Excel/CSV/      │
│ Google Sheets│ │           │ │           GSheets/JSON    │
│ Excel export │ │ 3 data    │ │  SLA tracking in DB       │
│ DB snapshots │ │ sources   │ │                          │
└──────────────┘ └───────────┘ └──────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────┐
│  utils/data_quality.py  (runs after every ETL load)        │
│  · Row count anomaly detection                              │
│  · Null rate checks per critical column                     │
│  · KPI sanity bounds (CTR ≤ 100%, spend ≥ 0, etc.)        │
│  · Source coverage verification                             │
│  · Spend WoW delta anomaly (>50% flags)                    │
└─────────────────────────────────────────────────────────────┘
```

---

## File Structure

```
marketing-analytics/
├── config/
│   └── config.py              # All config via env vars
├── sql/
│   ├── schema.sql             # PostgreSQL schema + materialized views
│   └── queries.sql            # Core SQL queries for all dashboards
├── pipelines/
│   ├── etl_pipeline.py        # Nightly ETL: extract → load → aggregate
│   └── kpi_tracker.py        # Weekly KPI maintenance (Sheets + Excel + DB)
├── reporting/
│   ├── adhoc_reports.py       # Ad-hoc request handler with SLA tracking
│   └── tableau_connector.py  # Hyper extract publisher to Tableau Server
├── utils/
│   └── data_quality.py       # Post-load DQ checks (8 check types)
├── requirements.txt
└── README.md
```

---

## Setup

### 1. Environment variables

```bash
# Database
export DB_HOST=your-db-host
export DB_PORT=5432
export DB_NAME=marketing_analytics
export DB_USER=marketing_user
export DB_PASSWORD=your-password

# Google Sheets
export GOOGLE_CREDENTIALS_PATH=credentials/gcp_sa.json
export SHEETS_KPI_TRACKER_ID=your-spreadsheet-id
export SHEETS_WEEKLY_SCORECARD_ID=your-spreadsheet-id
export SHEETS_CHANNEL_REPORT_ID=your-spreadsheet-id

# Tableau Server
export TABLEAU_SERVER_URL=https://tableau.yourcompany.com
export TABLEAU_SITE_ID=marketing
export TABLEAU_TOKEN_NAME=marketing-analytics-sa
export TABLEAU_TOKEN_VALUE=your-pat-token

# Paths
export EXPORT_DIR=exports
export HYPER_DIR=hyper_extracts
export LOG_DIR=logs
export LOG_LEVEL=INFO
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Initialise schema

```bash
psql $DATABASE_URL -f sql/schema.sql
```

---

## Usage

### Run nightly ETL

```bash
# Previous day (default)
python -m pipelines.etl_pipeline

# Backfill a specific range
python -m pipelines.etl_pipeline \
  --since 2025-01-01T00:00:00 \
  --until 2025-01-31T00:00:00 \
  --backfill-days 31
```

### Run weekly KPI tracker

```bash
python -m pipelines.kpi_tracker
```

### Publish Tableau data sources

```bash
python -m reporting.tableau_connector
```

### Run data quality checks

```bash
# Today
python utils/data_quality.py

# Specific date
python utils/data_quality.py 2025-06-15
```

### Fulfill an ad-hoc request

```python
from reporting.adhoc_reports import AdHocRequest, Priority, ExportFormat, fulfill_request
from datetime import date

req = AdHocRequest(
    requester_name = "Sarah Chen",
    requester_team = "Marketing Leadership",
    request_type   = "data_export",
    description    = "Q2 channel performance for board deck",
    priority       = Priority.URGENT,
    export_format  = ExportFormat.EXCEL,
    query_template = "channel_comparison",
    params         = {"start_date": date(2025, 4, 1), "end_date": date(2025, 6, 30)},
)
result = fulfill_request(req)
print(result)
```

---

## KPIs Tracked (12 total)

| KPI | Category | Target |
|-----|----------|--------|
| Click-Through Rate | Engagement | 2.5% |
| Cost Per Lead | Acquisition | $45 |
| Cost Per Acquisition | Acquisition | $120 |
| MQL Conversion Rate | Conversion | 25% |
| SQL Conversion Rate | Conversion | 40% |
| Return on Ad Spend | Revenue | 3.5× |
| Pipeline Generated | Revenue | — |
| Lead Velocity Rate | Acquisition | 5%/mo |
| Campaign ROI | Revenue | 200% |
| Cost Per Mille | Acquisition | $8 |
| Channel Attribution Share | Engagement | — |
| Funnel Drop-off Rate | Conversion | — |

---

## Airflow DAG (reference)

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from pipelines.etl_pipeline import run_pipeline
from pipelines.kpi_tracker import run_kpi_tracker
from reporting.tableau_connector import refresh_all_tableau_sources
from utils.data_quality import run_quality_checks

with DAG("marketing_analytics", schedule_interval="0 2 * * *",
         start_date=datetime(2025, 1, 1), catchup=False) as dag:

    etl    = PythonOperator(task_id="etl_pipeline",         python_callable=run_pipeline)
    dq     = PythonOperator(task_id="data_quality",         python_callable=run_quality_checks)
    kpi    = PythonOperator(task_id="kpi_tracker",          python_callable=run_kpi_tracker)
    tab    = PythonOperator(task_id="tableau_publish",      python_callable=refresh_all_tableau_sources)

    etl >> dq >> [kpi, tab]
```
