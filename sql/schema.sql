-- ============================================================
-- Marketing Analytics & Campaign Performance Reporting
-- Schema: PostgreSQL
-- Description: Core tables for ingesting 5M+ marketing campaign
--              events, KPI tracking, and stakeholder reporting.
-- ============================================================

-- ─────────────────────────────────────────
-- RAW LAYER: Campaign Events (append-only)
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS raw.campaign_events (
    event_id          UUID          DEFAULT gen_random_uuid() PRIMARY KEY,
    event_timestamp   TIMESTAMPTZ   NOT NULL,
    campaign_id       VARCHAR(64)   NOT NULL,
    campaign_name     VARCHAR(255),
    channel           VARCHAR(64),        -- email | paid_search | social | display | organic
    campaign_type     VARCHAR(64),        -- acquisition | retention | upsell | brand
    region            VARCHAR(64),
    segment           VARCHAR(64),        -- enterprise | smb | mid-market
    event_type        VARCHAR(64)   NOT NULL,  -- impression | click | lead | mql | sql | conversion
    user_id           VARCHAR(128),
    session_id        VARCHAR(128),
    device_type       VARCHAR(32),
    cost_usd          NUMERIC(12,4),
    revenue_usd       NUMERIC(12,4),
    raw_payload       JSONB,
    ingested_at       TIMESTAMPTZ   DEFAULT NOW(),
    source_system     VARCHAR(64)         -- marketo | salesforce | google_ads | hubspot
);

-- Partition by month for query performance on 5M+ rows
CREATE INDEX idx_campaign_events_ts       ON raw.campaign_events (event_timestamp);
CREATE INDEX idx_campaign_events_campaign ON raw.campaign_events (campaign_id);
CREATE INDEX idx_campaign_events_channel  ON raw.campaign_events (channel);
CREATE INDEX idx_campaign_events_type     ON raw.campaign_events (event_type);


-- ─────────────────────────────────────────
-- CURATED LAYER: Aggregated Campaign Metrics
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS curated.campaign_daily_metrics (
    metric_id         BIGSERIAL     PRIMARY KEY,
    report_date       DATE          NOT NULL,
    campaign_id       VARCHAR(64)   NOT NULL,
    campaign_name     VARCHAR(255),
    channel           VARCHAR(64),
    campaign_type     VARCHAR(64),
    region            VARCHAR(64),
    segment           VARCHAR(64),

    -- Volume metrics
    impressions       BIGINT        DEFAULT 0,
    clicks            BIGINT        DEFAULT 0,
    leads             BIGINT        DEFAULT 0,
    mqls              BIGINT        DEFAULT 0,   -- Marketing Qualified Leads
    sqls              BIGINT        DEFAULT 0,   -- Sales Qualified Leads
    conversions       BIGINT        DEFAULT 0,

    -- Financial metrics
    total_spend_usd   NUMERIC(14,2) DEFAULT 0,
    total_revenue_usd NUMERIC(14,2) DEFAULT 0,

    -- Derived KPIs (computed on insert via triggers)
    ctr               NUMERIC(8,4),   -- Click-Through Rate
    cpl               NUMERIC(10,2),  -- Cost Per Lead
    cpm               NUMERIC(10,2),  -- Cost Per Mille (1000 impressions)
    cpa               NUMERIC(10,2),  -- Cost Per Acquisition
    roas              NUMERIC(10,4),  -- Return on Ad Spend
    mql_rate          NUMERIC(8,4),   -- MQL / Lead
    sql_rate          NUMERIC(8,4),   -- SQL / MQL
    conversion_rate   NUMERIC(8,4),   -- Conversions / Clicks

    created_at        TIMESTAMPTZ   DEFAULT NOW(),
    updated_at        TIMESTAMPTZ   DEFAULT NOW(),

    UNIQUE (report_date, campaign_id, channel, region, segment)
);

CREATE INDEX idx_daily_metrics_date     ON curated.campaign_daily_metrics (report_date);
CREATE INDEX idx_daily_metrics_channel  ON curated.campaign_daily_metrics (channel);
CREATE INDEX idx_daily_metrics_campaign ON curated.campaign_daily_metrics (campaign_id);


-- ─────────────────────────────────────────
-- KPI TRACKING: 10+ Marketing KPI Definitions
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS curated.kpi_definitions (
    kpi_id            SERIAL        PRIMARY KEY,
    kpi_name          VARCHAR(128)  NOT NULL UNIQUE,
    kpi_category      VARCHAR(64),   -- acquisition | engagement | conversion | revenue
    formula           TEXT,
    unit              VARCHAR(32),   -- %, $, count, ratio
    target_value      NUMERIC(14,4),
    warning_threshold NUMERIC(14,4),
    critical_threshold NUMERIC(14,4),
    owner_team        VARCHAR(64),
    reporting_cadence VARCHAR(32),   -- daily | weekly | monthly
    is_active         BOOLEAN       DEFAULT TRUE,
    description       TEXT
);

INSERT INTO curated.kpi_definitions
    (kpi_name, kpi_category, formula, unit, target_value, warning_threshold, owner_team, reporting_cadence)
VALUES
    ('Click-Through Rate',         'engagement',   'clicks / impressions',               '%',    2.5,   1.5,  'demand_gen',    'daily'),
    ('Cost Per Lead',              'acquisition',  'spend / leads',                      '$',    45.0,  65.0, 'demand_gen',    'weekly'),
    ('Cost Per Acquisition',       'acquisition',  'spend / conversions',                '$',    120.0, 180.0,'demand_gen',    'weekly'),
    ('MQL Conversion Rate',        'conversion',   'mqls / leads',                       '%',    25.0,  15.0, 'marketing_ops', 'weekly'),
    ('SQL Conversion Rate',        'conversion',   'sqls / mqls',                        '%',    40.0,  25.0, 'marketing_ops', 'weekly'),
    ('Return on Ad Spend',         'revenue',      'revenue / spend',                    'ratio',3.5,   2.0,  'growth',        'monthly'),
    ('Pipeline Generated',         'revenue',      'sum(revenue) from sqls',             '$',    NULL,  NULL, 'growth',        'monthly'),
    ('Lead Velocity Rate',         'acquisition',  '(leads_current - leads_prev) / leads_prev', '%', 5.0, 0.0, 'demand_gen', 'monthly'),
    ('Campaign ROI',               'revenue',      '(revenue - spend) / spend',          '%',    200.0, 80.0, 'growth',        'monthly'),
    ('Cost Per Mille',             'acquisition',  '(spend / impressions) * 1000',       '$',    8.0,   15.0, 'demand_gen',    'daily'),
    ('Channel Attribution Share',  'engagement',   'channel_conversions / total_conversions', '%', NULL, NULL, 'marketing_ops', 'weekly'),
    ('Funnel Drop-off Rate',       'conversion',   '1 - (conversions / leads)',          '%',    NULL,  NULL, 'marketing_ops', 'weekly');


-- ─────────────────────────────────────────
-- KPI SNAPSHOTS: Point-in-time KPI values
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS curated.kpi_snapshots (
    snapshot_id       BIGSERIAL     PRIMARY KEY,
    snapshot_date     DATE          NOT NULL,
    kpi_id            INT           REFERENCES curated.kpi_definitions(kpi_id),
    kpi_name          VARCHAR(128),
    dimension         VARCHAR(64),   -- 'overall' | channel | segment | region
    dimension_value   VARCHAR(128),
    actual_value      NUMERIC(14,4),
    target_value      NUMERIC(14,4),
    pct_vs_target     NUMERIC(8,2),
    status            VARCHAR(16),   -- on_track | warning | critical
    created_at        TIMESTAMPTZ   DEFAULT NOW()
);

CREATE INDEX idx_kpi_snapshots_date ON curated.kpi_snapshots (snapshot_date);
CREATE INDEX idx_kpi_snapshots_kpi  ON curated.kpi_snapshots (kpi_id);


-- ─────────────────────────────────────────
-- AD-HOC REQUEST LOG: SLA Tracking
-- ─────────────────────────────────────────

CREATE TABLE IF NOT EXISTS ops.adhoc_request_log (
    request_id        BIGSERIAL     PRIMARY KEY,
    requested_at      TIMESTAMPTZ   DEFAULT NOW(),
    requester_name    VARCHAR(128),
    requester_team    VARCHAR(64),
    request_type      VARCHAR(64),   -- data_export | custom_report | dashboard_slice | raw_query
    description       TEXT,
    priority          VARCHAR(16),   -- urgent | standard | low
    sla_hours         INT,           -- SLA in hours (urgent=2, standard=24, low=72)
    due_at            TIMESTAMPTZ,
    fulfilled_at      TIMESTAMPTZ,
    fulfilled_by      VARCHAR(128),
    export_format     VARCHAR(16),   -- csv | excel | google_sheets | tableau
    row_count         BIGINT,
    status            VARCHAR(16)   DEFAULT 'open',  -- open | in_progress | fulfilled | cancelled
    notes             TEXT
);

CREATE INDEX idx_adhoc_log_status ON ops.adhoc_request_log (status, due_at);


-- ─────────────────────────────────────────
-- MATERIALIZED VIEWS for Tableau
-- ─────────────────────────────────────────

-- Weekly channel performance summary
CREATE MATERIALIZED VIEW reporting.mv_weekly_channel_performance AS
SELECT
    DATE_TRUNC('week', report_date)::DATE   AS week_start,
    channel,
    campaign_type,
    segment,
    SUM(impressions)                         AS total_impressions,
    SUM(clicks)                              AS total_clicks,
    SUM(leads)                               AS total_leads,
    SUM(mqls)                                AS total_mqls,
    SUM(sqls)                                AS total_sqls,
    SUM(conversions)                         AS total_conversions,
    SUM(total_spend_usd)                     AS total_spend,
    SUM(total_revenue_usd)                   AS total_revenue,
    ROUND(AVG(ctr), 4)                       AS avg_ctr,
    ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2) AS cpl,
    ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 4) AS roas,
    ROUND(SUM(mqls)::NUMERIC / NULLIF(SUM(leads), 0) * 100, 2) AS mql_rate_pct,
    ROUND(SUM(conversions)::NUMERIC / NULLIF(SUM(clicks), 0) * 100, 4) AS conversion_rate_pct
FROM curated.campaign_daily_metrics
GROUP BY 1, 2, 3, 4
WITH DATA;

CREATE UNIQUE INDEX ON reporting.mv_weekly_channel_performance (week_start, channel, campaign_type, segment);


-- Monthly KPI scorecard for leadership dashboards
CREATE MATERIALIZED VIEW reporting.mv_monthly_kpi_scorecard AS
SELECT
    DATE_TRUNC('month', report_date)::DATE   AS month,
    channel,
    SUM(total_spend_usd)                     AS spend,
    SUM(total_revenue_usd)                   AS revenue,
    SUM(leads)                               AS leads,
    SUM(mqls)                                AS mqls,
    SUM(conversions)                         AS conversions,
    ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 4) AS roas,
    ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)             AS cpl,
    ROUND(SUM(total_spend_usd) / NULLIF(SUM(conversions), 0), 2)       AS cpa,
    ROUND((SUM(total_revenue_usd) - SUM(total_spend_usd)) / NULLIF(SUM(total_spend_usd), 0) * 100, 2) AS roi_pct
FROM curated.campaign_daily_metrics
GROUP BY 1, 2
WITH DATA;

CREATE UNIQUE INDEX ON reporting.mv_monthly_kpi_scorecard (month, channel);


-- Refresh function (called by scheduler)
CREATE OR REPLACE FUNCTION reporting.refresh_all_views()
RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY reporting.mv_weekly_channel_performance;
    REFRESH MATERIALIZED VIEW CONCURRENTLY reporting.mv_monthly_kpi_scorecard;
    RAISE NOTICE 'All reporting views refreshed at %', NOW();
END;
$$;
