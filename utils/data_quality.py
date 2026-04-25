"""
utils/data_quality.py
Marketing Analytics & Campaign Performance Reporting
----------------------------------------------------
Data quality checks run after each ETL load to ensure marketing data
accuracy and consistency before dashboards and exports are updated.

Checks cover:
  - Row count thresholds (anomaly detection)
  - Null / missing value rates per column
  - KPI sanity bounds (e.g. CTR cannot exceed 100%)
  - Cross-source deduplication rates
  - SLA compliance reporting
"""

import logging
from dataclasses import dataclass, field
from datetime import date
from typing import Dict, List, Optional, Tuple

import pandas as pd
import psycopg2

from config.config import config

logger = logging.getLogger("data_quality")


# ─────────────────────────────────────────
# Check Result model
# ─────────────────────────────────────────

@dataclass
class CheckResult:
    check_name:  str
    passed:      bool
    severity:    str     = "warning"   # info | warning | critical
    actual:      Optional[float] = None
    threshold:   Optional[float] = None
    message:     str     = ""

    def __post_init__(self):
        icon = "✅" if self.passed else ("🔴" if self.severity == "critical" else "⚠️")
        logger.log(
            logging.INFO if self.passed else logging.WARNING,
            "%s %s | passed=%s | actual=%s | threshold=%s | %s",
            icon, self.check_name, self.passed, self.actual, self.threshold, self.message,
        )


@dataclass
class QualityReport:
    report_date:    date
    checks:         List[CheckResult]     = field(default_factory=list)
    passed_count:   int                   = 0
    failed_count:   int                   = 0
    critical_count: int                   = 0

    def add(self, result: CheckResult) -> None:
        self.checks.append(result)
        if result.passed:
            self.passed_count += 1
        else:
            self.failed_count += 1
            if result.severity == "critical":
                self.critical_count += 1

    @property
    def overall_pass(self) -> bool:
        return self.critical_count == 0

    def summary(self) -> Dict:
        return {
            "report_date":    str(self.report_date),
            "total_checks":   len(self.checks),
            "passed":         self.passed_count,
            "failed":         self.failed_count,
            "critical":       self.critical_count,
            "overall_pass":   self.overall_pass,
            "failed_checks":  [
                {"name": c.check_name, "severity": c.severity, "message": c.message}
                for c in self.checks if not c.passed
            ],
        }


# ─────────────────────────────────────────
# Individual Checks
# ─────────────────────────────────────────

def check_row_count(
    conn,
    report_date: date,
    min_rows:    int = 10_000,
    max_rows:    int = 10_000_000,
) -> CheckResult:
    """
    Raw event count should be within expected daily volume bounds.
    A count below min_rows signals a source-system outage.
    A count above max_rows may indicate a duplicate load.
    """
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM raw.campaign_events WHERE DATE(event_timestamp) = %s",
        (report_date,),
    )
    count = cur.fetchone()[0]
    passed = min_rows <= count <= max_rows
    return CheckResult(
        check_name = "daily_row_count",
        passed     = passed,
        severity   = "critical" if count < min_rows else "warning",
        actual     = count,
        threshold  = min_rows,
        message    = f"Expected {min_rows:,}–{max_rows:,} rows; got {count:,}",
    )


def check_null_rates(
    conn,
    report_date: date,
    max_null_pct: float = 5.0,
) -> List[CheckResult]:
    """
    Checks null rates for critical columns in campaign_events.
    Flags if null % exceeds max_null_pct.
    """
    critical_cols = ["campaign_id", "channel", "event_type", "event_timestamp"]
    results = []

    for col in critical_cols:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE {col} IS NULL)::FLOAT
                / NULLIF(COUNT(*), 0) * 100
            FROM raw.campaign_events
            WHERE DATE(event_timestamp) = %s
            """,
            (report_date,),
        )
        null_pct = cur.fetchone()[0] or 0.0
        passed   = null_pct <= max_null_pct
        results.append(CheckResult(
            check_name = f"null_rate_{col}",
            passed     = passed,
            severity   = "critical" if null_pct > 20 else "warning",
            actual     = round(null_pct, 2),
            threshold  = max_null_pct,
            message    = f"{col}: {null_pct:.2f}% null (max allowed {max_null_pct}%)",
        ))

    return results


def check_kpi_sanity_bounds(conn, report_date: date) -> List[CheckResult]:
    """
    Validates derived KPI values are within physically possible bounds.
    E.g. CTR > 100% is impossible; negative spend is impossible.
    """
    bounds = {
        "ctr":              (0.0, 1.0),       # ratio 0–1 (100%)
        "cpl":              (0.0, 50_000.0),  # $0–$50,000 cost per lead
        "roas":             (0.0, 100.0),     # 0–100x return
        "total_spend_usd":  (0.0, None),      # must be non-negative
        "mql_rate":         (0.0, 1.0),       # ratio
    }

    results = []
    cur = conn.cursor()

    for col, (lo, hi) in bounds.items():
        hi_clause = f"AND {col} > {hi}" if hi is not None else ""
        cur.execute(
            f"""
            SELECT COUNT(*)
            FROM curated.campaign_daily_metrics
            WHERE report_date = %s
              AND ({col} < {lo} {hi_clause})
            """,
            (report_date,),
        )
        violation_count = cur.fetchone()[0]
        passed = violation_count == 0
        results.append(CheckResult(
            check_name = f"sanity_{col}",
            passed     = passed,
            severity   = "critical",
            actual     = float(violation_count),
            threshold  = 0.0,
            message    = (
                f"{violation_count} rows have {col} outside bounds "
                f"[{lo}, {hi if hi else '∞'}]"
            ),
        ))

    return results


def check_source_coverage(conn, report_date: date) -> CheckResult:
    """
    All configured source systems should have contributed data.
    Missing sources indicate ingestion failures.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT ARRAY_AGG(DISTINCT source_system)
        FROM raw.campaign_events
        WHERE DATE(event_timestamp) = %s
        """,
        (report_date,),
    )
    present = set(cur.fetchone()[0] or [])
    expected = set(config.pipeline.source_systems)
    missing  = expected - present

    passed = len(missing) == 0
    return CheckResult(
        check_name = "source_coverage",
        passed     = passed,
        severity   = "warning",
        actual     = float(len(present)),
        threshold  = float(len(expected)),
        message    = (
            f"Present sources: {sorted(present)} | "
            f"Missing: {sorted(missing) if missing else 'none'}"
        ),
    )


def check_duplicate_rate(conn, report_date: date, max_dup_pct: float = 1.0) -> CheckResult:
    """
    Duplicate event_ids indicate re-ingestion without deduplication.
    ON CONFLICT DO NOTHING guards this in the loader, but we verify.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT
            (1 - COUNT(DISTINCT event_id)::FLOAT / NULLIF(COUNT(*), 0)) * 100
        FROM raw.campaign_events
        WHERE DATE(event_timestamp) = %s
        """,
        (report_date,),
    )
    dup_pct = cur.fetchone()[0] or 0.0
    passed  = dup_pct <= max_dup_pct
    return CheckResult(
        check_name = "duplicate_rate",
        passed     = passed,
        severity   = "critical" if dup_pct > 5 else "warning",
        actual     = round(dup_pct, 4),
        threshold  = max_dup_pct,
        message    = f"Duplicate rate: {dup_pct:.4f}% (max allowed {max_dup_pct}%)",
    )


def check_spend_vs_prior_day(
    conn,
    report_date:    date,
    max_delta_pct:  float = 50.0,
) -> CheckResult:
    """
    Flags if today's total spend deviates >50% from yesterday.
    Large swings usually indicate double-loads or missing data.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT
            COALESCE(SUM(total_spend_usd) FILTER (WHERE report_date = %s), 0),
            COALESCE(SUM(total_spend_usd) FILTER (WHERE report_date = %s - 1), 0)
        FROM curated.campaign_daily_metrics
        WHERE report_date IN (%s, %s - 1)
        """,
        (report_date, report_date, report_date, report_date),
    )
    today_spend, yesterday_spend = cur.fetchone()

    if yesterday_spend == 0:
        return CheckResult(
            check_name="spend_vs_prior_day",
            passed=True,
            message="No prior-day spend to compare (first load or holiday).",
        )

    delta_pct = abs(today_spend - yesterday_spend) / yesterday_spend * 100
    passed    = delta_pct <= max_delta_pct

    return CheckResult(
        check_name = "spend_vs_prior_day",
        passed     = passed,
        severity   = "warning",
        actual     = round(delta_pct, 2),
        threshold  = max_delta_pct,
        message    = (
            f"Today: ${today_spend:,.0f} | Yesterday: ${yesterday_spend:,.0f} | "
            f"Δ {delta_pct:.1f}% (max {max_delta_pct}%)"
        ),
    )


def check_curated_completeness(conn, report_date: date) -> CheckResult:
    """
    Verifies that at least one curated row was written for today,
    confirming the aggregation step ran successfully.
    """
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM curated.campaign_daily_metrics WHERE report_date = %s",
        (report_date,),
    )
    count  = cur.fetchone()[0]
    passed = count > 0
    return CheckResult(
        check_name = "curated_completeness",
        passed     = passed,
        severity   = "critical",
        actual     = float(count),
        threshold  = 1.0,
        message    = f"{count} curated rows for {report_date}",
    )


# ─────────────────────────────────────────
# Full Quality Run
# ─────────────────────────────────────────

def run_quality_checks(report_date: Optional[date] = None) -> QualityReport:
    """
    Runs all DQ checks for a given report_date.
    Returns QualityReport with pass/fail summary and individual results.
    """
    if report_date is None:
        report_date = date.today()

    report = QualityReport(report_date=report_date)
    conn   = psycopg2.connect(config.db.dsn)

    try:
        # Core volume check
        report.add(check_row_count(conn, report_date))

        # Null rates (returns list)
        for r in check_null_rates(conn, report_date):
            report.add(r)

        # KPI sanity bounds (returns list)
        for r in check_kpi_sanity_bounds(conn, report_date):
            report.add(r)

        # Source coverage
        report.add(check_source_coverage(conn, report_date))

        # Duplicate detection
        report.add(check_duplicate_rate(conn, report_date))

        # Spend anomaly detection
        report.add(check_spend_vs_prior_day(conn, report_date))

        # Curated layer completeness
        report.add(check_curated_completeness(conn, report_date))

    finally:
        conn.close()

    summary = report.summary()
    logger.info(
        "DQ Report %s | checks=%d | passed=%d | failed=%d | critical=%d | overall=%s",
        report_date,
        summary["total_checks"],
        summary["passed"],
        summary["failed"],
        summary["critical"],
        "PASS" if report.overall_pass else "FAIL",
    )

    return report


# ─────────────────────────────────────────
# CLI
# ─────────────────────────────────────────

if __name__ == "__main__":
    import json, sys
    from datetime import date

    target = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else date.today()
    report = run_quality_checks(target)
    print(json.dumps(report.summary(), indent=2))
    sys.exit(0 if report.overall_pass else 1)
