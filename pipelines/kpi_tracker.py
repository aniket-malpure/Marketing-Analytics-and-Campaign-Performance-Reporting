"""
pipelines/kpi_tracker.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Maintains 10+ marketing KPI definitions and snapshots across:
  - Google Sheets (live dashboards for stakeholders)
  - Excel workbooks (leadership weekly distribution)
  - curated.kpi_snapshots table (historical tracking)

Runs weekly on Monday 06:00 UTC via Airflow.
"""

import io
import logging
import os
from datetime import date, datetime
from typing import Dict, List, Optional

import gspread
import pandas as pd
import psycopg2
from google.oauth2.service_account import Credentials
from openpyxl import Workbook
from openpyxl.styles import (
    Alignment, Font, PatternFill, Border, Side,
)
from openpyxl.utils import get_column_letter
from openpyxl.utils.dataframe import dataframe_to_rows

from config.config import config

logger = logging.getLogger("kpi_tracker")


# ─────────────────────────────────────────
# Google Sheets client
# ─────────────────────────────────────────

def _get_sheets_client() -> gspread.Client:
    creds = Credentials.from_service_account_file(
        config.sheets.credentials_path,
        scopes=config.sheets.scopes,
    )
    return gspread.authorize(creds)


# ─────────────────────────────────────────
# Data fetchers (from DB)
# ─────────────────────────────────────────

def fetch_kpi_snapshot(snapshot_date: Optional[date] = None) -> pd.DataFrame:
    """
    Pulls live KPI actuals and compares against targets.
    Returns one row per KPI with actual, target, status, delta_pct.
    """
    if snapshot_date is None:
        snapshot_date = date.today()

    sql = """
    WITH actuals AS (
        SELECT
            SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100   AS ctr_pct,
            SUM(total_spend_usd) / NULLIF(SUM(leads), 0)               AS cpl,
            SUM(total_spend_usd) / NULLIF(SUM(conversions), 0)         AS cpa,
            SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0)   AS roas,
            SUM(mqls)::NUMERIC / NULLIF(SUM(leads), 0) * 100           AS mql_rate_pct,
            SUM(sqls)::NUMERIC / NULLIF(SUM(mqls), 0) * 100            AS sql_rate_pct,
            (SUM(total_revenue_usd) - SUM(total_spend_usd))
                / NULLIF(SUM(total_spend_usd), 0) * 100                AS roi_pct,
            SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0)   AS roas_raw,
            SUM(total_spend_usd) / NULLIF(SUM(impressions), 0) * 1000  AS cpm,
            SUM(total_revenue_usd)                                       AS pipeline_generated,
            SUM(leads) - LAG(SUM(leads)) OVER (ORDER BY DATE_TRUNC('month', report_date))
                / NULLIF(LAG(SUM(leads)) OVER (ORDER BY DATE_TRUNC('month', report_date)), 0)
                * 100                                                   AS lead_velocity_rate
        FROM curated.campaign_daily_metrics
        WHERE report_date >= DATE_TRUNC('week', %(snapshot_date)s::date)
          AND report_date <= %(snapshot_date)s::date
    )
    SELECT
        k.kpi_id,
        k.kpi_name,
        k.kpi_category,
        k.unit,
        k.target_value,
        k.warning_threshold,
        k.critical_threshold,
        k.owner_team,
        k.reporting_cadence,
        CASE k.kpi_name
            WHEN 'Click-Through Rate'    THEN ROUND(a.ctr_pct, 2)
            WHEN 'Cost Per Lead'         THEN ROUND(a.cpl, 2)
            WHEN 'Cost Per Acquisition'  THEN ROUND(a.cpa, 2)
            WHEN 'Return on Ad Spend'    THEN ROUND(a.roas_raw, 4)
            WHEN 'MQL Conversion Rate'   THEN ROUND(a.mql_rate_pct, 2)
            WHEN 'SQL Conversion Rate'   THEN ROUND(a.sql_rate_pct, 2)
            WHEN 'Campaign ROI'          THEN ROUND(a.roi_pct, 2)
            WHEN 'Cost Per Mille'        THEN ROUND(a.cpm, 2)
            WHEN 'Pipeline Generated'    THEN ROUND(a.pipeline_generated, 2)
        END                                                          AS actual_value
    FROM curated.kpi_definitions k
    CROSS JOIN actuals a
    WHERE k.is_active = TRUE
    ORDER BY k.kpi_category, k.kpi_name;
    """

    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn, params={"snapshot_date": snapshot_date})
    finally:
        conn.close()

    # Compute delta and status
    df["delta_vs_target"] = df.apply(_compute_delta, axis=1)
    df["status"]          = df.apply(_compute_status, axis=1)
    df["status_emoji"]    = df["status"].map({
        "on_track": "🟢", "warning": "🟡", "critical": "🔴", "no_target": "⚪"
    })
    return df


def fetch_weekly_scorecard() -> pd.DataFrame:
    """Pulls 13-week weekly aggregates for the scorecard tab."""
    sql = """
    SELECT
        DATE_TRUNC('week', report_date)::DATE   AS week_start,
        SUM(impressions)                         AS impressions,
        SUM(clicks)                              AS clicks,
        SUM(leads)                               AS leads,
        SUM(mqls)                                AS mqls,
        SUM(sqls)                                AS sqls,
        SUM(conversions)                         AS conversions,
        ROUND(SUM(total_spend_usd), 2)           AS spend_usd,
        ROUND(SUM(total_revenue_usd), 2)         AS revenue_usd,
        ROUND(SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100, 2) AS ctr_pct,
        ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)             AS cpl,
        ROUND(SUM(total_spend_usd) / NULLIF(SUM(conversions), 0), 2)       AS cpa,
        ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2) AS roas
    FROM curated.campaign_daily_metrics
    WHERE report_date >= CURRENT_DATE - INTERVAL '13 weeks'
    GROUP BY 1
    ORDER BY 1 DESC;
    """
    conn = psycopg2.connect(config.db.dsn)
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


def fetch_channel_breakdown() -> pd.DataFrame:
    sql = """
    SELECT
        channel,
        ROUND(SUM(total_spend_usd), 2)                                             AS spend_usd,
        SUM(leads)                                                                  AS leads,
        SUM(conversions)                                                            AS conversions,
        ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)                     AS cpl,
        ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2)         AS roas,
        ROUND(SUM(total_spend_usd) / SUM(SUM(total_spend_usd)) OVER () * 100, 1)   AS spend_share_pct
    FROM curated.campaign_daily_metrics
    WHERE report_date >= CURRENT_DATE - INTERVAL '4 weeks'
    GROUP BY 1
    ORDER BY spend_usd DESC;
    """
    conn = psycopg2.connect(config.db.dsn)
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


# ─────────────────────────────────────────
# KPI helpers
# ─────────────────────────────────────────

# KPIs where "lower is better" (cost metrics)
LOWER_IS_BETTER = {"Cost Per Lead", "Cost Per Acquisition", "Cost Per Mille"}


def _compute_delta(row: pd.Series) -> Optional[float]:
    if pd.isna(row["actual_value"]) or pd.isna(row["target_value"]):
        return None
    actual = float(row["actual_value"])
    target = float(row["target_value"])
    if target == 0:
        return None
    return round((actual - target) / target * 100, 2)


def _compute_status(row: pd.Series) -> str:
    if pd.isna(row["actual_value"]) or pd.isna(row["target_value"]):
        return "no_target"
    actual = float(row["actual_value"])
    target = float(row["target_value"])
    warning = float(row["warning_threshold"]) if not pd.isna(row["warning_threshold"]) else None
    lower_better = row["kpi_name"] in LOWER_IS_BETTER

    if lower_better:
        if actual <= target:                        return "on_track"
        if warning and actual <= warning:           return "warning"
        return "critical"
    else:
        if actual >= target:                        return "on_track"
        if warning and actual >= warning:           return "warning"
        return "critical"


# ─────────────────────────────────────────
# Google Sheets writer
# ─────────────────────────────────────────

class GoogleSheetsWriter:

    def __init__(self):
        self.client = _get_sheets_client()

    def _open_sheet(self, spreadsheet_id: str, tab_name: str) -> gspread.Worksheet:
        ss = self.client.open_by_key(spreadsheet_id)
        try:
            return ss.worksheet(tab_name)
        except gspread.WorksheetNotFound:
            return ss.add_worksheet(title=tab_name, rows=5000, cols=30)

    def write_kpi_dashboard(self, df: pd.DataFrame) -> None:
        """Writes KPI snapshot to the KPI Dashboard tab — clears and rewrites."""
        ws = self._open_sheet(config.sheets.kpi_tracker_id, config.sheets.kpi_tab)
        ws.clear()

        header_row = ["KPI", "Category", "Unit", "Target", "Actual", "Δ vs Target (%)", "Status", "Owner", "Cadence"]
        output_cols = [
            "kpi_name", "kpi_category", "unit", "target_value",
            "actual_value", "delta_vs_target", "status_emoji", "owner_team", "reporting_cadence",
        ]
        data = [header_row] + df[output_cols].fillna("—").values.tolist()

        ws.update(values=data, range_name="A1")
        # Bold header
        ws.format("A1:I1", {"textFormat": {"bold": True}, "backgroundColor": {"red": 0.13, "green": 0.27, "blue": 0.53}})
        logger.info("Google Sheets KPI dashboard updated (%d KPIs)", len(df))

    def write_weekly_scorecard(self, df: pd.DataFrame) -> None:
        ws = self._open_sheet(config.sheets.weekly_scorecard_id, config.sheets.weekly_tab)
        ws.clear()
        data = [df.columns.tolist()] + df.fillna("—").values.tolist()
        ws.update(values=data, range_name="A1")
        ws.format("A1:M1", {"textFormat": {"bold": True}})
        logger.info("Google Sheets weekly scorecard updated (%d weeks)", len(df))

    def write_channel_breakdown(self, df: pd.DataFrame) -> None:
        ws = self._open_sheet(config.sheets.channel_report_id, config.sheets.channel_tab)
        ws.clear()
        data = [df.columns.tolist()] + df.fillna("—").values.tolist()
        ws.update(values=data, range_name="A1")
        ws.format("A1:G1", {"textFormat": {"bold": True}})
        logger.info("Google Sheets channel breakdown updated")


# ─────────────────────────────────────────
# Excel workbook builder
# ─────────────────────────────────────────

HEADER_FILL    = PatternFill("solid", fgColor="213786")
HEADER_FONT    = Font(color="FFFFFF", bold=True, size=11)
ON_TRACK_FILL  = PatternFill("solid", fgColor="C6EFCE")
WARNING_FILL   = PatternFill("solid", fgColor="FFEB9C")
CRITICAL_FILL  = PatternFill("solid", fgColor="FFC7CE")
THIN_BORDER    = Border(
    left=Side(style="thin"), right=Side(style="thin"),
    top=Side(style="thin"),  bottom=Side(style="thin"),
)

STATUS_FILL_MAP = {
    "on_track":  ON_TRACK_FILL,
    "warning":   WARNING_FILL,
    "critical":  CRITICAL_FILL,
    "no_target": PatternFill("solid", fgColor="EDEDED"),
}


def _style_header_row(ws, col_count: int) -> None:
    for cell in ws[1]:
        if cell.column <= col_count:
            cell.fill      = HEADER_FILL
            cell.font      = HEADER_FONT
            cell.alignment = Alignment(horizontal="center", wrap_text=True)
            cell.border    = THIN_BORDER


def _auto_width(ws) -> None:
    for col_cells in ws.columns:
        max_len = max((len(str(c.value or "")) for c in col_cells), default=10)
        ws.column_dimensions[get_column_letter(col_cells[0].column)].width = min(max_len + 4, 40)


def build_excel_kpi_report(
    kpi_df: pd.DataFrame,
    scorecard_df: pd.DataFrame,
    channel_df: pd.DataFrame,
    report_month: str,
) -> bytes:
    """
    Builds a multi-sheet Excel workbook:
      Sheet 1 — KPI Scorecard (traffic-light coloured)
      Sheet 2 — Weekly Performance Scorecard
      Sheet 3 — Channel Breakdown
      Sheet 4 — Metadata

    Returns workbook as bytes (ready for email attachment or S3 upload).
    """
    wb = Workbook()
    wb.remove(wb.active)   # remove default sheet

    # ── Sheet 1: KPI Scorecard ──
    ws_kpi = wb.create_sheet("KPI Scorecard")
    kpi_export_cols = ["kpi_name", "kpi_category", "unit", "target_value",
                       "actual_value", "delta_vs_target", "status", "owner_team"]
    kpi_display = kpi_df[kpi_export_cols].copy()
    kpi_display.columns = ["KPI", "Category", "Unit", "Target", "Actual",
                           "Δ vs Target (%)", "Status", "Owner"]

    ws_kpi.append(kpi_display.columns.tolist())
    for _, row in kpi_display.iterrows():
        ws_kpi.append(row.tolist())

    _style_header_row(ws_kpi, len(kpi_display.columns))

    for i, row_cells in enumerate(ws_kpi.iter_rows(min_row=2), start=1):
        status = kpi_df.iloc[i - 1]["status"]
        fill   = STATUS_FILL_MAP.get(status, PatternFill())
        for cell in row_cells:
            cell.border    = THIN_BORDER
            cell.alignment = Alignment(horizontal="center")
        row_cells[-2].fill = fill   # colour the Status column cell

    ws_kpi.freeze_panes = "A2"
    _auto_width(ws_kpi)

    # ── Sheet 2: Weekly Scorecard ──
    ws_weekly = wb.create_sheet("Weekly Scorecard")
    ws_weekly.append(scorecard_df.columns.tolist())
    for r in dataframe_to_rows(scorecard_df.fillna(""), index=False, header=False):
        ws_weekly.append(r)
    _style_header_row(ws_weekly, len(scorecard_df.columns))
    for row in ws_weekly.iter_rows(min_row=2):
        for cell in row:
            cell.border    = THIN_BORDER
            cell.alignment = Alignment(horizontal="right")
    ws_weekly.freeze_panes = "A2"
    _auto_width(ws_weekly)

    # ── Sheet 3: Channel Breakdown ──
    ws_ch = wb.create_sheet("Channel Breakdown")
    ws_ch.append(channel_df.columns.tolist())
    for r in dataframe_to_rows(channel_df.fillna(""), index=False, header=False):
        ws_ch.append(r)
    _style_header_row(ws_ch, len(channel_df.columns))
    for row in ws_ch.iter_rows(min_row=2):
        for cell in row:
            cell.border    = THIN_BORDER
    _auto_width(ws_ch)

    # ── Sheet 4: Metadata ──
    ws_meta = wb.create_sheet("Metadata")
    ws_meta.append(["Field", "Value"])
    ws_meta.append(["Report Month", report_month])
    ws_meta.append(["Generated At", datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")])
    ws_meta.append(["KPI Count", len(kpi_df)])
    ws_meta.append(["Weeks Included", len(scorecard_df)])
    ws_meta.append(["Channels Tracked", len(channel_df)])
    _style_header_row(ws_meta, 2)
    _auto_width(ws_meta)

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


# ─────────────────────────────────────────
# DB snapshot writer
# ─────────────────────────────────────────

def persist_kpi_snapshots(df: pd.DataFrame, snapshot_date: date) -> None:
    """Upserts KPI snapshot rows into curated.kpi_snapshots for trending."""
    conn = psycopg2.connect(config.db.dsn)
    try:
        with conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO curated.kpi_snapshots
                        (snapshot_date, kpi_id, kpi_name, dimension, dimension_value,
                         actual_value, target_value, pct_vs_target, status)
                    VALUES %s
                    ON CONFLICT DO NOTHING
                    """,
                    [
                        (
                            snapshot_date,
                            int(row["kpi_id"]),
                            row["kpi_name"],
                            "overall",
                            "all",
                            row["actual_value"] if not pd.isna(row["actual_value"]) else None,
                            row["target_value"] if not pd.isna(row["target_value"]) else None,
                            row["delta_vs_target"] if not pd.isna(row["delta_vs_target"]) else None,
                            row["status"],
                        )
                        for _, row in df.iterrows()
                    ],
                )
        logger.info("Persisted %d KPI snapshots for %s", len(df), snapshot_date)
    finally:
        conn.close()


# ─────────────────────────────────────────
# Main runner
# ─────────────────────────────────────────

def run_kpi_tracker(snapshot_date: Optional[date] = None) -> Dict:
    if snapshot_date is None:
        snapshot_date = date.today()

    report_month = snapshot_date.strftime("%Y-%m")
    results = {"date": str(snapshot_date), "errors": []}

    # 1. Fetch data
    kpi_df       = fetch_kpi_snapshot(snapshot_date)
    scorecard_df = fetch_weekly_scorecard()
    channel_df   = fetch_channel_breakdown()

    results["kpis_tracked"] = len(kpi_df)
    results["on_track"]     = int((kpi_df["status"] == "on_track").sum())
    results["warning"]      = int((kpi_df["status"] == "warning").sum())
    results["critical"]     = int((kpi_df["status"] == "critical").sum())

    # 2. Google Sheets update
    try:
        writer = GoogleSheetsWriter()
        writer.write_kpi_dashboard(kpi_df)
        writer.write_weekly_scorecard(scorecard_df)
        writer.write_channel_breakdown(channel_df)
        results["sheets_updated"] = True
    except Exception as exc:
        logger.error("Google Sheets update failed: %s", exc)
        results["errors"].append({"step": "google_sheets", "error": str(exc)})
        results["sheets_updated"] = False

    # 3. Excel export
    try:
        xlsx_bytes = build_excel_kpi_report(kpi_df, scorecard_df, channel_df, report_month)
        export_dir = config.excel.export_dir
        os.makedirs(export_dir, exist_ok=True)
        filename = config.excel.kpi_report_template.format(month=report_month)
        filepath = os.path.join(export_dir, filename)
        with open(filepath, "wb") as f:
            f.write(xlsx_bytes)
        results["excel_path"] = filepath
        logger.info("Excel KPI report saved: %s", filepath)
    except Exception as exc:
        logger.error("Excel build failed: %s", exc)
        results["errors"].append({"step": "excel", "error": str(exc)})

    # 4. Persist snapshots to DB
    try:
        persist_kpi_snapshots(kpi_df, snapshot_date)
    except Exception as exc:
        logger.error("DB snapshot persist failed: %s", exc)
        results["errors"].append({"step": "db_snapshot", "error": str(exc)})

    results["status"] = "success" if not results["errors"] else "partial"
    return results


if __name__ == "__main__":
    import json
    result = run_kpi_tracker()
    print(json.dumps(result, indent=2, default=str))
