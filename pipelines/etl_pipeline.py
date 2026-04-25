"""
pipelines/etl_pipeline.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Ingests 5M+ daily marketing campaign events from five source systems
(Marketo, Salesforce, Google Ads, HubSpot, LinkedIn Ads) into the
raw layer, then aggregates to curated.campaign_daily_metrics and
refreshes Tableau materialized views.

Schedule: runs nightly via Airflow / cron at 02:00 UTC.
"""

import logging
import os
import time
from datetime import date, datetime, timedelta
from typing import Any, Dict, Generator, List, Optional

import pandas as pd
import psycopg2
import psycopg2.extras
from psycopg2.pool import ThreadedConnectionPool

from config.config import config

logging.basicConfig(
    level=config.pipeline.log_level,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("etl_pipeline")


# ─────────────────────────────────────────
# Connection Pool
# ─────────────────────────────────────────

_pool: Optional[ThreadedConnectionPool] = None


def get_pool() -> ThreadedConnectionPool:
    global _pool
    if _pool is None:
        _pool = ThreadedConnectionPool(
            minconn=config.db.pool_min,
            maxconn=config.db.pool_max,
            dsn=config.db.dsn,
        )
        logger.info("DB connection pool initialised (min=%d, max=%d)",
                    config.db.pool_min, config.db.pool_max)
    return _pool


# ─────────────────────────────────────────
# Source Extractors
# ─────────────────────────────────────────

class SourceExtractor:
    """
    Base class. Each source system subclasses this and implements
    `extract()` to return a DataFrame of raw campaign events.
    """

    SOURCE_SYSTEM: str = "base"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        raise NotImplementedError

    def _normalize(self, df: pd.DataFrame) -> pd.DataFrame:
        """Map source-specific columns → canonical schema columns."""
        required = [
            "event_timestamp", "campaign_id", "campaign_name", "channel",
            "campaign_type", "region", "segment", "event_type",
            "user_id", "session_id", "device_type",
            "cost_usd", "revenue_usd",
        ]
        for col in required:
            if col not in df.columns:
                df[col] = None
        df["source_system"] = self.SOURCE_SYSTEM
        df["ingested_at"] = datetime.utcnow()
        return df[required + ["source_system", "ingested_at"]]


class MarketoExtractor(SourceExtractor):
    SOURCE_SYSTEM = "marketo"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        """
        In production: calls Marketo REST API /rest/v1/activities.json
        with activityTypeIds for email clicks, form fills, web visits.
        Paginates with nextPageToken until exhausted.
        """
        logger.info("[Marketo] Extracting from %s to %s", since, until)
        # --- production API call placeholder ---
        # activities = marketo_client.get_activities(since=since, until=until)
        # df = pd.DataFrame(activities)
        # --- local dev: load from fixture ---
        fixture_path = os.path.join("fixtures", "marketo_sample.csv")
        if os.path.exists(fixture_path):
            df = pd.read_csv(fixture_path, parse_dates=["activityDate"])
            df = df.rename(columns={
                "activityDate":    "event_timestamp",
                "campaignId":      "campaign_id",
                "campaignName":    "campaign_name",
                "activityType":    "event_type",
                "leadId":          "user_id",
                "cost":            "cost_usd",
            })
            df["channel"]        = "email"
            df["campaign_type"]  = "acquisition"
            df["region"]         = df.get("country", "unknown")
            df["revenue_usd"]    = 0.0
        else:
            df = pd.DataFrame()
        logger.info("[Marketo] Extracted %d rows", len(df))
        return self._normalize(df) if not df.empty else df


class GoogleAdsExtractor(SourceExtractor):
    SOURCE_SYSTEM = "google_ads"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        """
        In production: uses google-ads-python SDK, queries
        GoogleAdsService.search_stream with GAQL for campaign performance.
        Maps impressions, clicks, cost_micros → cost_usd.
        """
        logger.info("[GoogleAds] Extracting from %s to %s", since, until)
        fixture_path = os.path.join("fixtures", "google_ads_sample.csv")
        if os.path.exists(fixture_path):
            df = pd.read_csv(fixture_path, parse_dates=["date"])
            df = df.rename(columns={
                "date":               "event_timestamp",
                "campaign_id":        "campaign_id",
                "campaign_name":      "campaign_name",
                "cost_micros":        "cost_usd",
                "conversions_value":  "revenue_usd",
            })
            df["cost_usd"]      = df["cost_usd"] / 1_000_000
            df["channel"]       = "paid_search"
            df["event_type"]    = "click"
            df["segment"]       = df.get("customer_type", "unknown")
        else:
            df = pd.DataFrame()
        logger.info("[GoogleAds] Extracted %d rows", len(df))
        return self._normalize(df) if not df.empty else df


class SalesforceExtractor(SourceExtractor):
    SOURCE_SYSTEM = "salesforce"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        """
        In production: uses simple_salesforce SOQL to query
        Campaign, Lead, Opportunity objects for MQL/SQL/conversion events.
        """
        logger.info("[Salesforce] Extracting from %s to %s", since, until)
        fixture_path = os.path.join("fixtures", "salesforce_sample.csv")
        if os.path.exists(fixture_path):
            df = pd.read_csv(fixture_path, parse_dates=["CreatedDate"])
            df = df.rename(columns={
                "CreatedDate":    "event_timestamp",
                "CampaignId":     "campaign_id",
                "CampaignName":   "campaign_name",
                "LeadSource":     "channel",
                "Status":         "event_type",
                "LeadId":         "user_id",
                "Amount":         "revenue_usd",
            })
            df["cost_usd"]      = 0.0
            df["campaign_type"] = "acquisition"
        else:
            df = pd.DataFrame()
        logger.info("[Salesforce] Extracted %d rows", len(df))
        return self._normalize(df) if not df.empty else df


class HubSpotExtractor(SourceExtractor):
    SOURCE_SYSTEM = "hubspot"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        logger.info("[HubSpot] Extracting from %s to %s", since, until)
        # Uses HubSpot v3 API: /crm/v3/objects/contacts with associations
        return pd.DataFrame()


class LinkedInAdsExtractor(SourceExtractor):
    SOURCE_SYSTEM = "linkedin_ads"

    def extract(self, since: datetime, until: datetime) -> pd.DataFrame:
        logger.info("[LinkedIn Ads] Extracting from %s to %s", since, until)
        # Uses LinkedIn Marketing API: /adAnalyticsV2
        return pd.DataFrame()


EXTRACTORS = [
    MarketoExtractor(),
    GoogleAdsExtractor(),
    SalesforceExtractor(),
    HubSpotExtractor(),
    LinkedInAdsExtractor(),
]


# ─────────────────────────────────────────
# Loader
# ─────────────────────────────────────────

def _chunked(lst: List[Any], size: int) -> Generator:
    for i in range(0, len(lst), size):
        yield lst[i : i + size]


def load_raw_events(df: pd.DataFrame) -> int:
    """
    Bulk-inserts raw campaign events with ON CONFLICT DO NOTHING.
    Returns number of rows inserted.
    """
    if df.empty:
        return 0

    records = df.to_dict("records")
    inserted = 0
    pool = get_pool()
    conn = pool.getconn()

    try:
        with conn:
            with conn.cursor() as cur:
                for chunk in _chunked(records, config.pipeline.batch_size):
                    psycopg2.extras.execute_values(
                        cur,
                        """
                        INSERT INTO raw.campaign_events (
                            event_timestamp, campaign_id, campaign_name, channel,
                            campaign_type, region, segment, event_type,
                            user_id, session_id, device_type,
                            cost_usd, revenue_usd, source_system, ingested_at
                        )
                        VALUES %s
                        ON CONFLICT DO NOTHING
                        """,
                        [
                            (
                                r["event_timestamp"], r["campaign_id"], r["campaign_name"],
                                r["channel"], r["campaign_type"], r["region"],
                                r["segment"], r["event_type"], r["user_id"],
                                r["session_id"], r["device_type"],
                                r["cost_usd"], r["revenue_usd"],
                                r["source_system"], r["ingested_at"],
                            )
                            for r in chunk
                        ],
                        page_size=config.pipeline.batch_size,
                    )
                    inserted += len(chunk)
        logger.info("Loaded %d raw event rows", inserted)
    finally:
        pool.putconn(conn)

    return inserted


# ─────────────────────────────────────────
# Aggregation to curated layer
# ─────────────────────────────────────────

AGGREGATE_SQL = """
INSERT INTO curated.campaign_daily_metrics (
    report_date, campaign_id, campaign_name, channel, campaign_type,
    region, segment,
    impressions, clicks, leads, mqls, sqls, conversions,
    total_spend_usd, total_revenue_usd,
    ctr, cpl, cpm, cpa, roas, mql_rate, sql_rate, conversion_rate,
    updated_at
)
SELECT
    DATE(event_timestamp)                                            AS report_date,
    campaign_id,
    MAX(campaign_name)                                               AS campaign_name,
    channel,
    campaign_type,
    COALESCE(region, 'unknown')                                      AS region,
    COALESCE(segment, 'unknown')                                     AS segment,

    COUNT(*) FILTER (WHERE event_type = 'impression')               AS impressions,
    COUNT(*) FILTER (WHERE event_type = 'click')                    AS clicks,
    COUNT(*) FILTER (WHERE event_type = 'lead')                     AS leads,
    COUNT(*) FILTER (WHERE event_type = 'mql')                      AS mqls,
    COUNT(*) FILTER (WHERE event_type = 'sql')                      AS sqls,
    COUNT(*) FILTER (WHERE event_type = 'conversion')               AS conversions,

    COALESCE(SUM(cost_usd), 0)                                       AS total_spend_usd,
    COALESCE(SUM(revenue_usd), 0)                                    AS total_revenue_usd,

    -- Derived KPIs
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'click')::NUMERIC
        / NULLIF(COUNT(*) FILTER (WHERE event_type = 'impression'), 0), 4
    )                                                                AS ctr,
    ROUND(
        SUM(cost_usd) / NULLIF(COUNT(*) FILTER (WHERE event_type = 'lead'), 0), 2
    )                                                                AS cpl,
    ROUND(
        SUM(cost_usd) / NULLIF(COUNT(*) FILTER (WHERE event_type = 'impression'), 0) * 1000, 2
    )                                                                AS cpm,
    ROUND(
        SUM(cost_usd) / NULLIF(COUNT(*) FILTER (WHERE event_type = 'conversion'), 0), 2
    )                                                                AS cpa,
    ROUND(
        SUM(revenue_usd) / NULLIF(SUM(cost_usd), 0), 4
    )                                                                AS roas,
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'mql')::NUMERIC
        / NULLIF(COUNT(*) FILTER (WHERE event_type = 'lead'), 0), 4
    )                                                                AS mql_rate,
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'sql')::NUMERIC
        / NULLIF(COUNT(*) FILTER (WHERE event_type = 'mql'), 0), 4
    )                                                                AS sql_rate,
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'conversion')::NUMERIC
        / NULLIF(COUNT(*) FILTER (WHERE event_type = 'click'), 0), 4
    )                                                                AS conversion_rate,
    NOW()                                                            AS updated_at

FROM raw.campaign_events
WHERE DATE(event_timestamp) = %(report_date)s
GROUP BY 1, 2, 4, 5, 6, 7
ON CONFLICT (report_date, campaign_id, channel, region, segment)
DO UPDATE SET
    impressions       = EXCLUDED.impressions,
    clicks            = EXCLUDED.clicks,
    leads             = EXCLUDED.leads,
    mqls              = EXCLUDED.mqls,
    sqls              = EXCLUDED.sqls,
    conversions       = EXCLUDED.conversions,
    total_spend_usd   = EXCLUDED.total_spend_usd,
    total_revenue_usd = EXCLUDED.total_revenue_usd,
    ctr               = EXCLUDED.ctr,
    cpl               = EXCLUDED.cpl,
    cpm               = EXCLUDED.cpm,
    cpa               = EXCLUDED.cpa,
    roas              = EXCLUDED.roas,
    mql_rate          = EXCLUDED.mql_rate,
    sql_rate          = EXCLUDED.sql_rate,
    conversion_rate   = EXCLUDED.conversion_rate,
    updated_at        = NOW();
"""


def aggregate_to_curated(report_date: date) -> None:
    pool = get_pool()
    conn = pool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(AGGREGATE_SQL, {"report_date": report_date})
        logger.info("Aggregated curated metrics for %s", report_date)
    finally:
        pool.putconn(conn)


def refresh_reporting_views() -> None:
    pool = get_pool()
    conn = pool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT reporting.refresh_all_views();")
        logger.info("Reporting materialized views refreshed")
    finally:
        pool.putconn(conn)


# ─────────────────────────────────────────
# Pipeline Orchestrator
# ─────────────────────────────────────────

def run_pipeline(
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
    backfill_days: int = 1,
) -> Dict[str, Any]:
    """
    Main entry point — called by Airflow PythonOperator or CLI.

    Parameters
    ----------
    since         : start of extraction window (default: yesterday 00:00 UTC)
    until         : end of extraction window   (default: yesterday 23:59 UTC)
    backfill_days : number of days to process  (for historical backfills)

    Returns
    -------
    dict with rows extracted / loaded per source system
    """
    start_time = time.time()
    results: Dict[str, Any] = {"sources": {}, "total_rows": 0, "errors": []}

    if since is None:
        since = datetime.utcnow().replace(hour=0, minute=0, second=0) - timedelta(days=1)
    if until is None:
        until = since + timedelta(days=backfill_days)

    report_dates = [
        (since + timedelta(days=d)).date()
        for d in range((until - since).days or 1)
    ]

    logger.info("Pipeline start | window: %s → %s | dates: %s", since, until, report_dates)

    # ── Extract + Load raw events from each source ──
    all_frames: List[pd.DataFrame] = []

    for extractor in EXTRACTORS:
        source = extractor.SOURCE_SYSTEM
        for attempt in range(1, config.pipeline.max_retries + 1):
            try:
                df = extractor.extract(since, until)
                if not df.empty:
                    rows = load_raw_events(df)
                    results["sources"][source] = {"rows": rows, "status": "ok"}
                    results["total_rows"] += rows
                    all_frames.append(df)
                else:
                    results["sources"][source] = {"rows": 0, "status": "empty"}
                break
            except Exception as exc:
                logger.warning("[%s] attempt %d failed: %s", source, attempt, exc)
                if attempt == config.pipeline.max_retries:
                    results["sources"][source] = {"rows": 0, "status": "error", "error": str(exc)}
                    results["errors"].append({"source": source, "error": str(exc)})
                else:
                    time.sleep(config.pipeline.retry_backoff_secs * attempt)

    # ── Aggregate each date into curated layer ──
    for report_date in report_dates:
        try:
            aggregate_to_curated(report_date)
        except Exception as exc:
            logger.error("Aggregation failed for %s: %s", report_date, exc)
            results["errors"].append({"date": str(report_date), "error": str(exc)})

    # ── Refresh Tableau materialized views ──
    try:
        refresh_reporting_views()
    except Exception as exc:
        logger.error("View refresh failed: %s", exc)
        results["errors"].append({"step": "view_refresh", "error": str(exc)})

    elapsed = round(time.time() - start_time, 2)
    results["elapsed_seconds"] = elapsed
    results["status"] = "success" if not results["errors"] else "partial"

    logger.info(
        "Pipeline complete | total_rows=%d | elapsed=%ss | status=%s",
        results["total_rows"], elapsed, results["status"],
    )
    return results


# ─────────────────────────────────────────
# CLI entry point
# ─────────────────────────────────────────

if __name__ == "__main__":
    import argparse, json

    parser = argparse.ArgumentParser(description="Marketing ETL Pipeline")
    parser.add_argument("--since",         type=str,  default=None, help="ISO datetime, e.g. 2025-01-01T00:00:00")
    parser.add_argument("--until",         type=str,  default=None, help="ISO datetime")
    parser.add_argument("--backfill-days", type=int,  default=1,    help="Days to backfill")
    args = parser.parse_args()

    since = datetime.fromisoformat(args.since) if args.since else None
    until = datetime.fromisoformat(args.until) if args.until else None

    result = run_pipeline(since=since, until=until, backfill_days=args.backfill_days)
    print(json.dumps(result, indent=2, default=str))
