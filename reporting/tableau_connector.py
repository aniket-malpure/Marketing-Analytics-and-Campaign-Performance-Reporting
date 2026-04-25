"""
reporting/tableau_connector.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Publishes marketing campaign data as Tableau Hyper extracts
to Tableau Server, keeping three published data sources
current for dashboard consumption by marketing leadership.

Runs nightly after etl_pipeline.py via Airflow.

Data sources published:
  1. Marketing Campaign Performance  — daily metrics (90 days)
  2. Marketing KPI Scorecard         — weekly KPI snapshots (52 weeks)
  3. Marketing Funnel Analysis       — funnel metrics by channel/segment
"""

import logging
import os
from datetime import date, timedelta
from typing import Dict, List, Optional

import pandas as pd
import psycopg2
import tableauserverclient as TSC

from config.config import config

logger = logging.getLogger("tableau_connector")


# ─────────────────────────────────────────
# Tableau Server Auth
# ─────────────────────────────────────────

def _get_server() -> TSC.Server:
    server = TSC.Server(config.tableau.server_url, use_server_version=True)
    server.auth.sign_in(
        TSC.PersonalAccessTokenAuth(
            token_name=config.tableau.token_name,
            personal_access_token=config.tableau.token_value,
            site_id=config.tableau.site_id,
        )
    )
    return server


# ─────────────────────────────────────────
# DB Fetchers for each data source
# ─────────────────────────────────────────

def _fetch_campaign_performance(lookback_days: int = 90) -> pd.DataFrame:
    sql = """
    SELECT
        report_date,
        campaign_id,
        campaign_name,
        channel,
        campaign_type,
        region,
        segment,
        impressions,
        clicks,
        leads,
        mqls,
        sqls,
        conversions,
        ROUND(total_spend_usd, 2)    AS spend_usd,
        ROUND(total_revenue_usd, 2)  AS revenue_usd,
        ROUND(ctr * 100, 4)          AS ctr_pct,
        ROUND(cpl, 2)                AS cpl,
        ROUND(cpm, 2)                AS cpm,
        ROUND(cpa, 2)                AS cpa,
        ROUND(roas, 4)               AS roas,
        ROUND(mql_rate * 100, 2)     AS mql_rate_pct,
        ROUND(sql_rate * 100, 2)     AS sql_rate_pct,
        ROUND(conversion_rate * 100, 4) AS cvr_pct
    FROM curated.campaign_daily_metrics
    WHERE report_date >= CURRENT_DATE - INTERVAL '%s days'
    ORDER BY report_date DESC, total_spend_usd DESC
    """ % lookback_days

    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn)
        # Ensure date column is proper Python date for Hyper compatibility
        df["report_date"] = pd.to_datetime(df["report_date"]).dt.date
        return df
    finally:
        conn.close()


def _fetch_kpi_scorecard(lookback_weeks: int = 52) -> pd.DataFrame:
    sql = """
    SELECT
        ks.snapshot_date,
        kd.kpi_name,
        kd.kpi_category,
        kd.unit,
        ks.dimension,
        ks.dimension_value,
        ROUND(ks.actual_value, 4)       AS actual_value,
        ROUND(ks.target_value, 4)       AS target_value,
        ROUND(ks.pct_vs_target, 2)      AS pct_vs_target,
        ks.status,
        kd.owner_team,
        kd.reporting_cadence
    FROM curated.kpi_snapshots ks
    JOIN curated.kpi_definitions kd ON ks.kpi_id = kd.kpi_id
    WHERE ks.snapshot_date >= CURRENT_DATE - INTERVAL '%s weeks'
    ORDER BY ks.snapshot_date DESC, kd.kpi_name
    """ % lookback_weeks

    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn)
        df["snapshot_date"] = pd.to_datetime(df["snapshot_date"]).dt.date
        return df
    finally:
        conn.close()


def _fetch_funnel_analysis(lookback_days: int = 90) -> pd.DataFrame:
    sql = """
    SELECT
        DATE_TRUNC('week', report_date)::DATE   AS week_start,
        channel,
        segment,
        region,
        SUM(impressions)                         AS impressions,
        SUM(clicks)                              AS clicks,
        SUM(leads)                               AS leads,
        SUM(mqls)                                AS mqls,
        SUM(sqls)                                AS sqls,
        SUM(conversions)                         AS conversions,
        ROUND(SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100, 2)  AS imp_to_click_pct,
        ROUND(SUM(leads)::NUMERIC / NULLIF(SUM(clicks), 0) * 100, 2)        AS click_to_lead_pct,
        ROUND(SUM(mqls)::NUMERIC / NULLIF(SUM(leads), 0) * 100, 2)          AS lead_to_mql_pct,
        ROUND(SUM(sqls)::NUMERIC / NULLIF(SUM(mqls), 0) * 100, 2)           AS mql_to_sql_pct,
        ROUND(SUM(conversions)::NUMERIC / NULLIF(SUM(sqls), 0) * 100, 2)    AS sql_to_close_pct,
        ROUND(SUM(conversions)::NUMERIC / NULLIF(SUM(impressions), 0) * 100, 4) AS e2e_cvr_pct,
        ROUND(SUM(total_spend_usd), 2)           AS spend_usd
    FROM curated.campaign_daily_metrics
    WHERE report_date >= CURRENT_DATE - INTERVAL '%s days'
    GROUP BY 1, 2, 3, 4
    ORDER BY 1 DESC, spend_usd DESC
    """ % lookback_days

    conn = psycopg2.connect(config.db.dsn)
    try:
        df = pd.read_sql(sql, conn)
        df["week_start"] = pd.to_datetime(df["week_start"]).dt.date
        return df
    finally:
        conn.close()


# ─────────────────────────────────────────
# Hyper Extract Builder
# ─────────────────────────────────────────

def _build_hyper_extract(df: pd.DataFrame, hyper_path: str) -> str:
    """
    Writes a DataFrame to a Tableau Hyper extract (.hyper file).
    Uses tableauhyperapi if available; falls back to CSV Hyper bridge.

    Returns the path to the .hyper file.
    """
    try:
        from tableauhyperapi import (
            Connection, CreateMode, HyperProcess,
            Inserter, NOT_NULLABLE, NULLABLE,
            SqlType, TableDefinition, TableName, Telemetry,
        )

        DTYPE_MAP = {
            "object":          SqlType.text(),
            "int64":           SqlType.big_int(),
            "float64":         SqlType.double(),
            "bool":            SqlType.bool(),
            "datetime64[ns]":  SqlType.timestamp(),
            "date":            SqlType.date(),
        }

        cols = []
        for col_name, dtype in df.dtypes.items():
            sql_type = DTYPE_MAP.get(str(dtype), SqlType.text())
            cols.append(TableDefinition.Column(col_name, sql_type, NULLABLE))

        table_def = TableDefinition(TableName("Extract", "Extract"), cols)

        os.makedirs(os.path.dirname(hyper_path) or ".", exist_ok=True)

        with HyperProcess(telemetry=Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper:
            with Connection(hyper.endpoint, hyper_path, CreateMode.CREATE_AND_REPLACE) as conn:
                conn.catalog.create_schema("Extract")
                conn.catalog.create_table(table_def)
                with Inserter(conn, table_def) as inserter:
                    inserter.add_rows(df.values.tolist())
                    inserter.execute()

        logger.info("Hyper extract built: %s (%d rows)", hyper_path, len(df))

    except ImportError:
        # Fallback: save as CSV (Tableau can ingest directly)
        hyper_path = hyper_path.replace(".hyper", ".csv")
        df.to_csv(hyper_path, index=False)
        logger.warning("tableauhyperapi not installed — saved CSV fallback: %s", hyper_path)

    return hyper_path


# ─────────────────────────────────────────
# Publisher
# ─────────────────────────────────────────

def _find_or_create_datasource(
    server: TSC.Server,
    ds_name: str,
) -> Optional[str]:
    """Returns the ID of an existing published datasource, or None if not found."""
    all_ds, _ = server.datasources.get()
    for ds in all_ds:
        if ds.name == ds_name:
            return ds.id
    return None


def publish_datasource(
    server:    TSC.Server,
    df:        pd.DataFrame,
    ds_name:   str,
    hyper_dir: str,
) -> Dict:
    """
    Builds a Hyper extract from df and publishes (or overwrites)
    the named datasource on Tableau Server.
    """
    hyper_path = os.path.join(hyper_dir, f"{ds_name.replace(' ', '_').lower()}.hyper")
    extract_path = _build_hyper_extract(df, hyper_path)

    existing_id = _find_or_create_datasource(server, ds_name)

    ds_item = TSC.DatasourceItem(
        project_id=None,    # will use default project
        name=ds_name,
    )

    if existing_id:
        ds_item.id = existing_id
        server.datasources.publish(
            ds_item,
            extract_path,
            mode=TSC.Server.PublishMode.Overwrite,
        )
        action = "overwritten"
    else:
        server.datasources.publish(
            ds_item,
            extract_path,
            mode=TSC.Server.PublishMode.CreateNew,
        )
        action = "created"

    logger.info("Tableau datasource '%s' %s (%d rows)", ds_name, action, len(df))
    return {"datasource": ds_name, "action": action, "rows": len(df), "extract": extract_path}


# ─────────────────────────────────────────
# Refresh Orchestrator
# ─────────────────────────────────────────

def refresh_all_tableau_sources(
    lookback_days_campaign: int = 90,
    lookback_weeks_kpi:     int = 52,
    lookback_days_funnel:   int = 90,
) -> Dict:
    """
    Full refresh of all three marketing Tableau data sources.
    Called nightly by Airflow after etl_pipeline completes.
    """
    results = {"sources": {}, "errors": []}
    os.makedirs(config.tableau.hyper_dir, exist_ok=True)

    try:
        server = _get_server()
        logger.info("Authenticated to Tableau Server: %s", config.tableau.server_url)
    except Exception as exc:
        logger.error("Tableau auth failed: %s", exc)
        results["errors"].append({"step": "auth", "error": str(exc)})
        return results

    sources = [
        (
            config.tableau.campaign_ds,
            _fetch_campaign_performance(lookback_days_campaign),
        ),
        (
            config.tableau.kpi_ds,
            _fetch_kpi_scorecard(lookback_weeks_kpi),
        ),
        (
            config.tableau.funnel_ds,
            _fetch_funnel_analysis(lookback_days_funnel),
        ),
    ]

    for ds_name, df in sources:
        try:
            result = publish_datasource(server, df, ds_name, config.tableau.hyper_dir)
            results["sources"][ds_name] = result
        except Exception as exc:
            logger.error("Failed to publish '%s': %s", ds_name, exc)
            results["errors"].append({"datasource": ds_name, "error": str(exc)})

    try:
        server.auth.sign_out()
    except Exception:
        pass

    results["status"] = "success" if not results["errors"] else "partial"
    return results


# ─────────────────────────────────────────
# CLI
# ─────────────────────────────────────────

if __name__ == "__main__":
    import json
    result = refresh_all_tableau_sources()
    print(json.dumps(result, indent=2, default=str))
