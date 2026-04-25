"""
config/config.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Centralised configuration — all credentials pulled from
environment variables; never hardcoded.
"""

import os
from dataclasses import dataclass, field
from typing import List


# ─────────────────────────────────────────
# Database
# ─────────────────────────────────────────

@dataclass
class DBConfig:
    host:     str = os.getenv("DB_HOST", "localhost")
    port:     int = int(os.getenv("DB_PORT", 5432))
    database: str = os.getenv("DB_NAME", "marketing_analytics")
    user:     str = os.getenv("DB_USER", "marketing_user")
    password: str = os.getenv("DB_PASSWORD", "")
    pool_min: int = 2
    pool_max: int = 10

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


# ─────────────────────────────────────────
# Google Sheets
# ─────────────────────────────────────────

@dataclass
class SheetsConfig:
    credentials_path: str  = os.getenv("GOOGLE_CREDENTIALS_PATH", "credentials/gcp_sa.json")
    scopes: List[str]      = field(default_factory=lambda: [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ])

    # Spreadsheet IDs (set in environment per workspace)
    kpi_tracker_id:        str = os.getenv("SHEETS_KPI_TRACKER_ID", "")
    weekly_scorecard_id:   str = os.getenv("SHEETS_WEEKLY_SCORECARD_ID", "")
    channel_report_id:     str = os.getenv("SHEETS_CHANNEL_REPORT_ID", "")

    # Named sheet tabs
    kpi_tab:               str = "KPI Dashboard"
    weekly_tab:            str = "Weekly Scorecard"
    channel_tab:           str = "Channel Attribution"
    funnel_tab:            str = "Funnel Analysis"
    raw_tab:               str = "Raw Export"


# ─────────────────────────────────────────
# Excel / Local exports
# ─────────────────────────────────────────

@dataclass
class ExcelConfig:
    export_dir: str  = os.getenv("EXPORT_DIR", "exports")
    max_rows:   int  = 1_048_576   # Excel row limit

    # Standard filename templates (date injected at runtime)
    weekly_scorecard_template: str = "marketing_weekly_scorecard_{date}.xlsx"
    adhoc_export_template:     str = "adhoc_{request_id}_{date}.xlsx"
    kpi_report_template:       str = "kpi_report_{month}.xlsx"


# ─────────────────────────────────────────
# Tableau Server (Hyper / REST API)
# ─────────────────────────────────────────

@dataclass
class TableauConfig:
    server_url:  str = os.getenv("TABLEAU_SERVER_URL", "https://tableau.company.com")
    site_id:     str = os.getenv("TABLEAU_SITE_ID", "marketing")
    token_name:  str = os.getenv("TABLEAU_TOKEN_NAME", "marketing-analytics-sa")
    token_value: str = os.getenv("TABLEAU_TOKEN_VALUE", "")

    # Published data source names
    campaign_ds:  str = "Marketing Campaign Performance"
    kpi_ds:       str = "Marketing KPI Scorecard"
    funnel_ds:    str = "Marketing Funnel Analysis"

    # Hyper extract paths
    hyper_dir:    str = os.getenv("HYPER_DIR", "hyper_extracts")


# ─────────────────────────────────────────
# SLA thresholds for ad-hoc requests
# ─────────────────────────────────────────

@dataclass
class SLAConfig:
    urgent_hours:   int = 2
    standard_hours: int = 24
    low_hours:      int = 72

    # Alert if utilisation > threshold (%)
    utilisation_alert_pct: float = 80.0


# ─────────────────────────────────────────
# Pipeline / Scheduler
# ─────────────────────────────────────────

@dataclass
class PipelineConfig:
    batch_size:          int = 50_000     # rows per DB insert batch
    max_retries:         int = 3
    retry_backoff_secs:  int = 30
    log_dir:             str = os.getenv("LOG_DIR", "logs")
    log_level:           str = os.getenv("LOG_LEVEL", "INFO")

    # Source systems ingested by the ETL pipeline
    source_systems = [
        "marketo",
        "salesforce",
        "google_ads",
        "hubspot",
        "linkedin_ads",
    ]


# ─────────────────────────────────────────
# Singleton accessor
# ─────────────────────────────────────────

class Config:
    db       = DBConfig()
    sheets   = SheetsConfig()
    excel    = ExcelConfig()
    tableau  = TableauConfig()
    sla      = SLAConfig()
    pipeline = PipelineConfig()


config = Config()
