-- ============================================================
-- Marketing Analytics & Campaign Performance Reporting
-- File: queries.sql
-- Purpose: Core SQL reporting queries powering Tableau dashboards,
--          leadership exports, and ad-hoc marketing data requests.
-- ============================================================


-- ─────────────────────────────────────────
-- Q1: Daily Campaign Performance Feed
--     → Powers Tableau "Campaign Overview" dashboard
-- ─────────────────────────────────────────

SELECT
    m.report_date,
    m.campaign_name,
    m.channel,
    m.campaign_type,
    m.region,
    m.segment,
    m.impressions,
    m.clicks,
    m.leads,
    m.mqls,
    m.sqls,
    m.conversions,
    ROUND(m.total_spend_usd, 2)                                          AS spend_usd,
    ROUND(m.total_revenue_usd, 2)                                        AS revenue_usd,
    ROUND(m.ctr * 100, 2)                                                AS ctr_pct,
    ROUND(m.cpl, 2)                                                      AS cost_per_lead,
    ROUND(m.cpa, 2)                                                      AS cost_per_acquisition,
    ROUND(m.roas, 2)                                                     AS return_on_ad_spend,
    ROUND(m.mql_rate * 100, 2)                                           AS mql_rate_pct,
    ROUND(m.conversion_rate * 100, 2)                                    AS conversion_rate_pct,
    -- WoW delta for trend indicators
    ROUND(
        (m.total_spend_usd - LAG(m.total_spend_usd) OVER (
            PARTITION BY m.campaign_id, m.channel ORDER BY m.report_date
        )) / NULLIF(LAG(m.total_spend_usd) OVER (
            PARTITION BY m.campaign_id, m.channel ORDER BY m.report_date
        ), 0) * 100, 2
    )                                                                     AS spend_wow_delta_pct
FROM curated.campaign_daily_metrics m
WHERE m.report_date >= CURRENT_DATE - INTERVAL '90 days'
ORDER BY m.report_date DESC, m.total_spend_usd DESC;


-- ─────────────────────────────────────────
-- Q2: Weekly KPI Scorecard (Leadership View)
--     → Exported to Google Sheets every Monday
-- ─────────────────────────────────────────

WITH weekly AS (
    SELECT
        DATE_TRUNC('week', report_date)::DATE  AS week_start,
        SUM(impressions)                        AS impressions,
        SUM(clicks)                             AS clicks,
        SUM(leads)                              AS leads,
        SUM(mqls)                               AS mqls,
        SUM(sqls)                               AS sqls,
        SUM(conversions)                        AS conversions,
        SUM(total_spend_usd)                    AS spend,
        SUM(total_revenue_usd)                  AS revenue
    FROM curated.campaign_daily_metrics
    WHERE report_date >= CURRENT_DATE - INTERVAL '13 weeks'
    GROUP BY 1
),
with_lag AS (
    SELECT
        *,
        LAG(spend)       OVER (ORDER BY week_start)  AS prev_spend,
        LAG(leads)       OVER (ORDER BY week_start)  AS prev_leads,
        LAG(conversions) OVER (ORDER BY week_start)  AS prev_conversions,
        LAG(revenue)     OVER (ORDER BY week_start)  AS prev_revenue
    FROM weekly
)
SELECT
    week_start,
    impressions,
    clicks,
    leads,
    mqls,
    sqls,
    conversions,
    ROUND(spend, 2)                                                          AS total_spend,
    ROUND(revenue, 2)                                                        AS total_revenue,
    ROUND(clicks::NUMERIC / NULLIF(impressions, 0) * 100, 2)                AS ctr_pct,
    ROUND(spend / NULLIF(leads, 0), 2)                                       AS cpl,
    ROUND(spend / NULLIF(conversions, 0), 2)                                 AS cpa,
    ROUND(revenue / NULLIF(spend, 0), 2)                                     AS roas,
    ROUND((revenue - spend) / NULLIF(spend, 0) * 100, 2)                    AS roi_pct,
    ROUND(mqls::NUMERIC / NULLIF(leads, 0) * 100, 2)                        AS mql_rate_pct,
    -- WoW growth
    ROUND((spend - prev_spend) / NULLIF(prev_spend, 0) * 100, 2)            AS spend_wow_pct,
    ROUND((leads - prev_leads)::NUMERIC / NULLIF(prev_leads, 0) * 100, 2)   AS leads_wow_pct,
    ROUND((revenue - prev_revenue) / NULLIF(prev_revenue, 0) * 100, 2)      AS revenue_wow_pct
FROM with_lag
ORDER BY week_start DESC;


-- ─────────────────────────────────────────
-- Q3: Channel Attribution Report
--     → Tableau "Channel Mix" dashboard tab
-- ─────────────────────────────────────────

WITH channel_totals AS (
    SELECT
        channel,
        SUM(impressions)      AS impressions,
        SUM(clicks)           AS clicks,
        SUM(leads)            AS leads,
        SUM(mqls)             AS mqls,
        SUM(conversions)      AS conversions,
        SUM(total_spend_usd)  AS spend,
        SUM(total_revenue_usd)AS revenue
    FROM curated.campaign_daily_metrics
    WHERE report_date BETWEEN :start_date AND :end_date
    GROUP BY 1
),
grand_total AS (
    SELECT
        SUM(spend)       AS total_spend,
        SUM(revenue)     AS total_revenue,
        SUM(leads)       AS total_leads,
        SUM(conversions) AS total_conversions
    FROM channel_totals
)
SELECT
    ct.channel,
    ct.impressions,
    ct.clicks,
    ct.leads,
    ct.mqls,
    ct.conversions,
    ROUND(ct.spend, 2)                                                     AS spend,
    ROUND(ct.revenue, 2)                                                   AS revenue,
    ROUND(ct.spend / gt.total_spend * 100, 2)                             AS spend_share_pct,
    ROUND(ct.leads::NUMERIC / NULLIF(gt.total_leads, 0) * 100, 2)         AS lead_share_pct,
    ROUND(ct.conversions::NUMERIC / NULLIF(gt.total_conversions, 0) * 100, 2) AS conversion_share_pct,
    ROUND(ct.clicks::NUMERIC / NULLIF(ct.impressions, 0) * 100, 2)        AS ctr_pct,
    ROUND(ct.spend / NULLIF(ct.leads, 0), 2)                              AS cpl,
    ROUND(ct.spend / NULLIF(ct.conversions, 0), 2)                        AS cpa,
    ROUND(ct.revenue / NULLIF(ct.spend, 0), 4)                            AS roas
FROM channel_totals ct
CROSS JOIN grand_total gt
ORDER BY ct.spend DESC;


-- ─────────────────────────────────────────
-- Q4: Marketing Funnel Drop-off Analysis
--     → Stakeholder ad-hoc request template
-- ─────────────────────────────────────────

WITH funnel AS (
    SELECT
        segment,
        channel,
        SUM(impressions)                AS stage_0_impressions,
        SUM(clicks)                     AS stage_1_clicks,
        SUM(leads)                      AS stage_2_leads,
        SUM(mqls)                       AS stage_3_mqls,
        SUM(sqls)                       AS stage_4_sqls,
        SUM(conversions)                AS stage_5_conversions
    FROM curated.campaign_daily_metrics
    WHERE report_date BETWEEN :start_date AND :end_date
      AND (:segment IS NULL OR segment = :segment)
    GROUP BY 1, 2
)
SELECT
    segment,
    channel,
    stage_0_impressions,
    stage_1_clicks,
    stage_2_leads,
    stage_3_mqls,
    stage_4_sqls,
    stage_5_conversions,
    -- Drop-off rates between each stage
    ROUND(stage_1_clicks::NUMERIC    / NULLIF(stage_0_impressions, 0) * 100, 2) AS imp_to_click_pct,
    ROUND(stage_2_leads::NUMERIC     / NULLIF(stage_1_clicks, 0) * 100, 2)      AS click_to_lead_pct,
    ROUND(stage_3_mqls::NUMERIC      / NULLIF(stage_2_leads, 0) * 100, 2)       AS lead_to_mql_pct,
    ROUND(stage_4_sqls::NUMERIC      / NULLIF(stage_3_mqls, 0) * 100, 2)        AS mql_to_sql_pct,
    ROUND(stage_5_conversions::NUMERIC / NULLIF(stage_4_sqls, 0) * 100, 2)      AS sql_to_close_pct,
    -- Overall funnel efficiency
    ROUND(stage_5_conversions::NUMERIC / NULLIF(stage_0_impressions, 0) * 100, 4) AS end_to_end_pct
FROM funnel
ORDER BY segment, channel;


-- ─────────────────────────────────────────
-- Q5: KPI Status Snapshot (vs Targets)
--     → Weekly leadership email data
-- ─────────────────────────────────────────

WITH actuals AS (
    SELECT
        SUM(clicks)::NUMERIC / NULLIF(SUM(impressions), 0) * 100 AS ctr_pct,
        SUM(total_spend_usd) / NULLIF(SUM(leads), 0)             AS cpl,
        SUM(total_spend_usd) / NULLIF(SUM(conversions), 0)       AS cpa,
        SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0) AS roas,
        SUM(mqls)::NUMERIC / NULLIF(SUM(leads), 0) * 100         AS mql_rate_pct,
        SUM(sqls)::NUMERIC / NULLIF(SUM(mqls), 0) * 100          AS sql_rate_pct
    FROM curated.campaign_daily_metrics
    WHERE report_date >= DATE_TRUNC('week', CURRENT_DATE)
)
SELECT
    k.kpi_name,
    k.unit,
    k.target_value,
    k.warning_threshold,
    CASE k.kpi_name
        WHEN 'Click-Through Rate'    THEN ROUND(a.ctr_pct, 2)
        WHEN 'Cost Per Lead'         THEN ROUND(a.cpl, 2)
        WHEN 'Cost Per Acquisition'  THEN ROUND(a.cpa, 2)
        WHEN 'Return on Ad Spend'    THEN ROUND(a.roas, 4)
        WHEN 'MQL Conversion Rate'   THEN ROUND(a.mql_rate_pct, 2)
        WHEN 'SQL Conversion Rate'   THEN ROUND(a.sql_rate_pct, 2)
    END                                                             AS actual_value,
    -- Traffic light status
    CASE k.kpi_name
        WHEN 'Click-Through Rate'
            THEN CASE WHEN a.ctr_pct >= k.target_value    THEN 'on_track'
                      WHEN a.ctr_pct >= k.warning_threshold THEN 'warning'
                      ELSE 'critical' END
        WHEN 'Cost Per Lead'
            THEN CASE WHEN a.cpl <= k.target_value         THEN 'on_track'
                      WHEN a.cpl <= k.warning_threshold     THEN 'warning'
                      ELSE 'critical' END
        WHEN 'Cost Per Acquisition'
            THEN CASE WHEN a.cpa <= k.target_value         THEN 'on_track'
                      WHEN a.cpa <= k.warning_threshold     THEN 'warning'
                      ELSE 'critical' END
        WHEN 'Return on Ad Spend'
            THEN CASE WHEN a.roas >= k.target_value        THEN 'on_track'
                      WHEN a.roas >= k.warning_threshold    THEN 'warning'
                      ELSE 'critical' END
        ELSE 'on_track'
    END                                                             AS kpi_status
FROM curated.kpi_definitions k
CROSS JOIN actuals a
WHERE k.is_active = TRUE
ORDER BY k.kpi_category, k.kpi_name;


-- ─────────────────────────────────────────
-- Q6: Campaign-level ROI Ranking
--     → Ad-hoc export for budget planning
-- ─────────────────────────────────────────

SELECT
    campaign_id,
    campaign_name,
    channel,
    campaign_type,
    segment,
    MIN(report_date)                                                    AS campaign_start,
    MAX(report_date)                                                    AS campaign_end,
    ROUND(SUM(total_spend_usd), 2)                                      AS total_spend,
    ROUND(SUM(total_revenue_usd), 2)                                    AS total_revenue,
    SUM(leads)                                                          AS total_leads,
    SUM(conversions)                                                    AS total_conversions,
    ROUND(SUM(total_revenue_usd) / NULLIF(SUM(total_spend_usd), 0), 2) AS roas,
    ROUND((SUM(total_revenue_usd) - SUM(total_spend_usd))
        / NULLIF(SUM(total_spend_usd), 0) * 100, 2)                    AS roi_pct,
    ROUND(SUM(total_spend_usd) / NULLIF(SUM(leads), 0), 2)             AS cpl,
    DENSE_RANK() OVER (ORDER BY
        (SUM(total_revenue_usd) - SUM(total_spend_usd)) /
        NULLIF(SUM(total_spend_usd), 0) DESC
    )                                                                   AS roi_rank
FROM curated.campaign_daily_metrics
WHERE report_date BETWEEN :start_date AND :end_date
GROUP BY 1, 2, 3, 4, 5
HAVING SUM(total_spend_usd) > 0
ORDER BY roi_pct DESC;
