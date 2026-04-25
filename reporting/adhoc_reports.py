"""
reporting/adhoc_reports.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Handles ad-hoc data requests from marketing stakeholders with:
  - Priority-based SLA enforcement (urgent=2h, standard=24h, low=72h)
  - Multi-format exports: CSV, Excel, Google Sheets, Tableau-ready
  - 95%+ SLA compliance tracking logged to ops.adhoc_request_log
  - Parameterized query templates for common request patterns
"""

import io
import logging
import os
import uuid
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import psycopg2
import psycopg2.extras
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.utils.dataframe import dataframe_to_rows

from config.config import config

logger = logging.getLogger("adhoc_reports")


# ─────────────────────────────────────────
# Enums & Constants
# ─────────────────────────────────────────

class Priority(str, Enum):
    URGENT   = "urgent"    # SLA: 2 hours
    STANDARD = "standard"  # SLA: 24 hours
    LOW      = "low"       # SLA: 72 hours


class ExportFormat(str, Enum):
    CSV           = "csv"
    EXCEL         = "excel"
    GOOGLE_SHEETS = "google_sheets"
    JSON          = "json"


SLA_HOURS: Dict[Priority, int] = {
    Priority.URGENT:   config.sla.urgent_hours,
    Priority.STANDARD: config.sla.standard_hours,
    Priority.LOW:      config.sla.low_hours,
}

# ─────────────────────────────────────────
# Query Templates (parameterized)
# Each template is a named query pattern commonly requested
# ─────────────────────────────────────────

QUERY_TEMPLATES: Dict[str, str] = {

    "campaign_performance_range": """
        SELECT
            report_date,
            campaign_name,
            channel,
            campaign_type,
            region,
            segment,
            impressions,
            clicks,
            leads,
            mqls,
            conversions,
            ROUND(total_spend_usd, 2)    AS spend_usd,
            ROUND(total_revenue_usd, 2)  AS revenue_usd,
            ROUND(ctr * 100, 2)          AS ctr_pct,
            ROUND(cpl, 2)                AS cost_per_lead,
            ROUND(cpa, 2)                AS cost_per_acquisition,
            ROUND(roas, 2)               AS roas
        FROM curated.campaign_daily_metrics
        WHERE report_date BETWEEN %(start_date)s AND %(end_date)s
          AND (%(channel)s IS NULL     OR channel = %(channel)s)
          AND (%(segment)s IS NULL     OR segment = %(segment)s)
          AND (%(region)s IS NULL      OR region = %(region)s)
          AND (%(campaign_type)s IS NULL OR campaign_type = %(campaign_type)s)
        ORDER BY report_date DESC, total_spend_usd DESC
    """,

    "channel_comparison": """
        SELECT
            channel,
            SUM(impressions)                                                   AS impressions,
            SUM(clicks)                                                        AS clicks,
            SUM(leads)                                                         AS leads,
            SUM(conversions)                                                   AS conversions,
            ROUND(SUM(total_spend_usd), 2)                                     AS total_spend,
            ROUND(SUM(total_revenue_usd), 2)                                   AS total_revenue,
            ROUND(SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100, 2) AS ctr_pct,
            ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)             AS cpl,
            ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2) AS roas
        FROM curated.campaign_daily_metrics
        WHERE report_date BETWEEN %(start_date)s AND %(end_date)s
        GROUP BY 1
        ORDER BY total_spend DESC
    """,

    "segment_funnel": """
        SELECT
            segment,
            SUM(impressions)   AS impressions,
            SUM(clicks)        AS clicks,
            SUM(leads)         AS leads,
            SUM(mqls)          AS mqls,
            SUM(sqls)          AS sqls,
            SUM(conversions)   AS conversions,
            ROUND(SUM(mqls)::NUMERIC / NULLIF(SUM(leads), 0) * 100, 2)        AS mql_rate_pct,
            ROUND(SUM(sqls)::NUMERIC / NULLIF(SUM(mqls), 0) * 100, 2)         AS sql_rate_pct,
            ROUND(SUM(conversions)::NUMERIC / NULLIF(SUM(clicks), 0) * 100, 2) AS cvr_pct
        FROM curated.campaign_daily_metrics
        WHERE report_date BETWEEN %(start_date)s AND %(end_date)s
        GROUP BY 1
        ORDER BY total_leads DESC
    """,

    "top_campaigns_by_roi": """
        SELECT
            campaign_name,
            channel,
            segment,
            ROUND(SUM(total_spend_usd), 2)     AS spend,
            ROUND(SUM(total_revenue_usd), 2)    AS revenue,
            SUM(leads)                          AS leads,
            SUM(conversions)                    AS conversions,
            ROUND(
                (SUM(total_revenue_usd) - SUM(total_spend_usd))
                / NULLIF(SUM(total_spend_usd), 0) * 100, 2
            )                                   AS roi_pct,
            ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2) AS roas
        FROM curated.campaign_daily_metrics
        WHERE report_date BETWEEN %(start_date)s AND %(end_date)s
        GROUP BY 1, 2, 3
        HAVING SUM(total_spend_usd) > 0
        ORDER BY roi_pct DESC
        LIMIT %(limit)s
    """,

    "weekly_trend": """
        SELECT
            DATE_TRUNC('week', report_date)::DATE   AS week_start,
            COALESCE(%(dimension)s, 'overall')       AS dimension,
            SUM(impressions)                         AS impressions,
            SUM(clicks)                              AS clicks,
            SUM(leads)                               AS leads,
            SUM(conversions)                         AS conversions,
            ROUND(SUM(total_spend_usd), 2)           AS spend,
            ROUND(SUM(total_revenue_usd), 2)         AS revenue,
            ROUND(SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100, 2) AS ctr_pct,
            ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)             AS cpl,
            ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2) AS roas
        FROM curated.campaign_daily_metrics
        WHERE report_date BETWEEN %(start_date)s AND %(end_date)s
        GROUP BY 1, 2
        ORDER BY 1 DESC
    """,

    "kpi_trend": """
        SELECT
            snapshot_date,
            kpi_name,
            actual_value,
            target_value,
            pct_vs_target,
            status
        FROM curated.kpi_snapshots ks
        JOIN curated.kpi_definitions kd ON ks.kpi_id = kd.kpi_id
        WHERE snapshot_date BETWEEN %(start_date)s AND %(end_date)s
          AND (%(kpi_name)s IS NULL OR kd.kpi_name = %(kpi_name)s)
        ORDER BY snapshot_date DESC, kd.kpi_name
    """,
}


# ─────────────────────────────────────────
# Request Model
# ─────────────────────────────────────────

class AdHocRequest:
    def __init__(
        self,
        requester_name:  str,
        requester_team:  str,
        request_type:    str,
        description:     str,
        priority:        Priority            = Priority.STANDARD,
        export_format:   ExportFormat        = ExportFormat.EXCEL,
        query_template:  Optional[str]       = None,
        custom_sql:      Optional[str]       = None,
        params:          Optional[Dict]      = None,
        sheet_tab_name:  Optional[str]       = None,
    ):
        self.request_id    = str(uuid.uuid4())[:8].upper()
        self.requested_at  = datetime.utcnow()
        self.requester_name = requester_name
        self.requester_team = requester_team
        self.request_type  = request_type
        self.description   = description
        self.priority      = priority
        self.export_format = export_format
        self.query_template = query_template
        self.custom_sql    = custom_sql
        self.params        = params or {}
        self.sheet_tab_name = sheet_tab_name or f"Ad-hoc {self.request_id}"
        self.sla_hours     = SLA_HOURS[priority]
        self.due_at        = self.requested_at + timedelta(hours=self.sla_hours)

    def __repr__(self) -> str:
        return (f"<AdHocRequest id={self.request_id} "
                f"priority={self.priority.value} "
                f"due={self.due_at.strftime('%Y-%m-%d %H:%M')} UTC>")


# ─────────────────────────────────────────
# Data Fetcher
# ─────────────────────────────────────────

def execute_request_query(request: AdHocRequest) -> pd.DataFrame:
    """
    Runs parameterized template or custom SQL.
    Defaults missing date params to last 30 days.
    """
    if request.query_template and request.custom_sql:
        raise ValueError("Provide either query_template or custom_sql, not both.")

    if request.query_template:
        if request.query_template not in QUERY_TEMPLATES:
            raise ValueError(f"Unknown template: {request.query_template}. "
                             f"Available: {list(QUERY_TEMPLATES)}")
        sql = QUERY_TEMPLATES[request.query_template]
    elif request.custom_sql:
        # Validate: only SELECT statements allowed (no DDL/DML)
        stripped = request.custom_sql.strip().upper()
        if not stripped.startswith("SELECT") and not stripped.startswith("WITH"):
            raise PermissionError("Only SELECT/WITH queries are permitted for ad-hoc requests.")
        sql = request.custom_sql
    else:
        raise ValueError("Must provide query_template or custom_sql.")

    # Inject default params
    params = {
        "start_date":    date.today() - timedelta(days=30),
        "end_date":      date.today(),
        "channel":       None,
        "segment":       None,
        "region":        None,
        "campaign_type": None,
        "limit":         50,
        "kpi_name":      None,
        "dimension":     None,
        **request.params,
    }

    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn, params=params)
        logger.info("[%s] Query returned %d rows", request.request_id, len(df))
        return df
    finally:
        conn.close()


# ─────────────────────────────────────────
# Export Builders
# ─────────────────────────────────────────

def _to_csv(df: pd.DataFrame, request: AdHocRequest) -> bytes:
    return df.to_csv(index=False).encode("utf-8")


def _to_json(df: pd.DataFrame, request: AdHocRequest) -> bytes:
    return df.to_json(orient="records", date_format="iso", indent=2).encode("utf-8")


def _to_excel(df: pd.DataFrame, request: AdHocRequest) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "Data"

    # Metadata block at top
    ws["A1"] = "Request ID"   ; ws["B1"] = request.request_id
    ws["A2"] = "Requested By" ; ws["B2"] = f"{request.requester_name} ({request.requester_team})"
    ws["A3"] = "Description"  ; ws["B3"] = request.description
    ws["A4"] = "Generated At" ; ws["B4"] = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    ws["A5"] = "Row Count"    ; ws["B5"] = len(df)

    for row in range(1, 6):
        ws.cell(row=row, column=1).font = Font(bold=True)

    # Data starting at row 7
    START_ROW = 7
    ws.append([])
    ws.append(df.columns.tolist())

    header_row = ws[START_ROW]
    for cell in header_row:
        cell.fill      = PatternFill("solid", fgColor="213786")
        cell.font      = Font(color="FFFFFF", bold=True)
        cell.alignment = Alignment(horizontal="center")

    for r in dataframe_to_rows(df.fillna(""), index=False, header=False):
        ws.append(r)

    for col_cells in ws.columns:
        max_len = max((len(str(c.value or "")) for c in col_cells), default=10)
        ws.column_dimensions[get_column_letter(col_cells[0].column)].width = min(max_len + 3, 40)

    ws.freeze_panes = f"A{START_ROW + 1}"

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _to_google_sheets(df: pd.DataFrame, request: AdHocRequest) -> str:
    """Writes df to a new tab in the channel report spreadsheet. Returns sheet URL."""
    import gspread
    from google.oauth2.service_account import Credentials

    creds  = Credentials.from_service_account_file(
        config.sheets.credentials_path, scopes=config.sheets.scopes
    )
    client = gspread.authorize(creds)
    ss     = client.open_by_key(config.sheets.channel_report_id)

    try:
        ws = ss.worksheet(request.sheet_tab_name)
        ws.clear()
    except gspread.WorksheetNotFound:
        ws = ss.add_worksheet(title=request.sheet_tab_name, rows=max(len(df) + 10, 100), cols=30)

    header = [df.columns.tolist()]
    data   = df.fillna("").values.tolist()
    ws.update(values=header + data, range_name="A1")
    ws.format("A1:Z1", {"textFormat": {"bold": True}, "backgroundColor": {"red": 0.13, "green": 0.27, "blue": 0.53}})

    url = f"https://docs.google.com/spreadsheets/d/{config.sheets.channel_report_id}/edit#gid={ws.id}"
    logger.info("[%s] Written to Google Sheets: %s", request.request_id, url)
    return url


EXPORT_BUILDERS = {
    ExportFormat.CSV:           (_to_csv,           "csv"),
    ExportFormat.EXCEL:         (_to_excel,         "xlsx"),
    ExportFormat.JSON:          (_to_json,           "json"),
    ExportFormat.GOOGLE_SHEETS: (_to_google_sheets,  None),
}


# ─────────────────────────────────────────
# SLA Logger
# ─────────────────────────────────────────

def log_request(request: AdHocRequest) -> int:
    """Inserts the ad-hoc request into ops.adhoc_request_log. Returns row PK."""
    conn = psycopg2.connect(config.db.dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.adhoc_request_log
                        (requested_at, requester_name, requester_team, request_type,
                         description, priority, sla_hours, due_at, export_format, status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'in_progress')
                    RETURNING request_id
                    """,
                    (
                        request.requested_at, request.requester_name,
                        request.requester_team, request.request_type,
                        request.description, request.priority.value,
                        request.sla_hours, request.due_at,
                        request.export_format.value,
                    ),
                )
                pk = cur.fetchone()[0]
        return pk
    finally:
        conn.close()


def mark_fulfilled(db_pk: int, row_count: int, output_path: str) -> None:
    conn = psycopg2.connect(config.db.dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE ops.adhoc_request_log
                    SET fulfilled_at = NOW(),
                        row_count    = %s,
                        status       = 'fulfilled',
                        notes        = %s
                    WHERE request_id = %s
                    """,
                    (row_count, f"Output: {output_path}", db_pk),
                )
    finally:
        conn.close()


def compute_sla_compliance_rate() -> Dict[str, Any]:
    """Returns SLA compliance % per priority tier — target is 95%+."""
    sql = """
    SELECT
        priority,
        COUNT(*)                                                   AS total_requests,
        COUNT(*) FILTER (WHERE fulfilled_at <= due_at)            AS fulfilled_on_time,
        ROUND(
            COUNT(*) FILTER (WHERE fulfilled_at <= due_at)::NUMERIC
            / NULLIF(COUNT(*), 0) * 100, 1
        )                                                          AS sla_compliance_pct
    FROM ops.adhoc_request_log
    WHERE status = 'fulfilled'
      AND requested_at >= CURRENT_DATE - INTERVAL '90 days'
    GROUP BY 1
    ORDER BY 1;
    """
    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn)
        return df.to_dict("records")
    finally:
        conn.close()


# ─────────────────────────────────────────
# Main Handler
# ─────────────────────────────────────────

def fulfill_request(request: AdHocRequest) -> Dict[str, Any]:
    """
    End-to-end fulfillment:
      1. Log request + SLA deadline to DB
      2. Execute SQL query
      3. Build export in requested format
      4. Save to disk (for CSV/Excel) or write to Sheets
      5. Mark request as fulfilled in DB

    Returns metadata dict with output path, row count, SLA status.
    """
    logger.info("Fulfilling %s | priority=%s | due=%s",
                request, request.priority.value, request.due_at)

    result: Dict[str, Any] = {
        "request_id":    request.request_id,
        "priority":      request.priority.value,
        "due_at":        request.due_at.isoformat(),
        "export_format": request.export_format.value,
    }

    db_pk = log_request(request)

    try:
        # 1. Fetch data
        df = execute_request_query(request)
        result["row_count"] = len(df)

        if df.empty:
            logger.warning("[%s] Query returned 0 rows", request.request_id)
            result["status"] = "empty"
            return result

        # 2. Export
        build_fn, extension = EXPORT_BUILDERS[request.export_format]

        if request.export_format == ExportFormat.GOOGLE_SHEETS:
            url = _to_google_sheets(df, request)
            result["output"] = url
            output_path = url
        else:
            output_bytes = build_fn(df, request)
            filename = (
                config.excel.adhoc_export_template
                .format(
                    request_id=request.request_id,
                    date=date.today().strftime("%Y%m%d"),
                )
                .replace(".xlsx", f".{extension}")
            )
            os.makedirs(config.excel.export_dir, exist_ok=True)
            filepath = os.path.join(config.excel.export_dir, filename)
            with open(filepath, "wb") as f:
                f.write(output_bytes)
            result["output"] = filepath
            output_path = filepath
            logger.info("[%s] Saved to %s", request.request_id, filepath)

        # 3. SLA check
        fulfilled_at = datetime.utcnow()
        met_sla      = fulfilled_at <= request.due_at
        result["met_sla"]        = met_sla
        result["fulfilled_at"]   = fulfilled_at.isoformat()
        result["minutes_to_sla"] = round((request.due_at - fulfilled_at).total_seconds() / 60, 1)
        result["status"]         = "fulfilled"

        mark_fulfilled(db_pk, len(df), output_path)

        if not met_sla:
            logger.warning("[%s] SLA BREACHED — due=%s, fulfilled=%s",
                           request.request_id, request.due_at, fulfilled_at)

    except Exception as exc:
        logger.error("[%s] Fulfillment failed: %s", request.request_id, exc)
        result["status"] = "error"
        result["error"]  = str(exc)

    return result


# ─────────────────────────────────────────
# CLI / Quick-run helpers
# ─────────────────────────────────────────

def quick_channel_export(
    start_date: date,
    end_date:   date,
    requester:  str   = "marketing_leadership",
    fmt:        ExportFormat = ExportFormat.EXCEL,
) -> Dict:
    """Convenience wrapper for the most common ad-hoc export."""
    req = AdHocRequest(
        requester_name  = requester,
        requester_team  = "marketing",
        request_type    = "data_export",
        description     = f"Channel comparison {start_date} to {end_date}",
        priority        = Priority.STANDARD,
        export_format   = fmt,
        query_template  = "channel_comparison",
        params          = {"start_date": start_date, "end_date": end_date},
    )
    return fulfill_request(req)


def quick_top_campaigns(
    top_n:     int  = 10,
    requester: str  = "growth_team",
    fmt:       ExportFormat = ExportFormat.EXCEL,
) -> Dict:
    req = AdHocRequest(
        requester_name  = requester,
        requester_team  = "growth",
        request_type    = "custom_report",
        description     = f"Top {top_n} campaigns by ROI — last 30 days",
        priority        = Priority.STANDARD,
        export_format   = fmt,
        query_template  = "top_campaigns_by_roi",
        params          = {
            "start_date": date.today() - timedelta(days=30),
            "end_date":   date.today(),
            "limit":      top_n,
        },
    )
    return fulfill_request(req)


if __name__ == "__main__":
    import json

    # Example: urgent channel comparison for VP of Marketing
    req = AdHocRequest(
        requester_name  = "Sarah Chen",
        requester_team  = "Marketing Leadership",
        request_type    = "data_export",
        description     = "Q2 channel performance vs Q1 for board deck",
        priority        = Priority.URGENT,
        export_format   = ExportFormat.EXCEL,
        query_template  = "channel_comparison",
        params          = {
            "start_date": date(2025, 4, 1),
            "end_date":   date(2025, 6, 30),
        },
    )

    print(f"Request logged: {req}")
    result = fulfill_request(req)
    print(json.dumps(result, indent=2, default=str))

    # Print SLA compliance
    print("\nSLA Compliance (last 90 days):")
    print(json.dumps(compute_sla_compliance_rate(), indent=2))
