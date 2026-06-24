"""
Pure-PostgreSQL context builder for AI Copilot.

Replaces the Spark-based build_summary_report() from spark.monitoring.summary_report.
Reads the same tables — pipeline.pipeline_health, pipeline.spark_quality,
pipeline.data_drift, pipeline.runs — via psycopg2, so it works in any Python
environment that has psycopg2 installed (Streamlit, tests, CLI) without Java
or PySpark.
"""
import psycopg2.extras

from .db_pool import ReadonlyConnection


def _fetch_health() -> dict:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT health_score, health_label, dq_score, drift_score,
                       total_rules, passed_rules, run_timestamp
                FROM pipeline.pipeline_health
                ORDER BY run_timestamp DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            return dict(row) if row else {}


def _fetch_dq_failures() -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT run_id
                FROM pipeline.spark_quality
                ORDER BY run_timestamp DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            if not row:
                return []
            run_id = row["run_id"]

            cur.execute("""
                SELECT table_name, rule_type, column_name, failed_rows, total_rows
                FROM pipeline.spark_quality
                WHERE run_id = %s AND passed = false
                ORDER BY failed_rows DESC
            """, (run_id,))
            return [dict(r) for r in cur.fetchall()]


def _fetch_table_stats() -> list[dict]:
    try:
        with ReadonlyConnection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute("""
                    SELECT run_timestamp
                    FROM pipeline.table_statistics
                    ORDER BY run_timestamp DESC
                    LIMIT 1
                """)
                row = cur.fetchone()
                if not row:
                    return []
                ts = row["run_timestamp"]

                cur.execute("""
                    SELECT table_name, row_count, distinct_count, total_null_count
                    FROM pipeline.table_statistics
                    WHERE run_timestamp = %s
                    ORDER BY table_name
                """, (ts,))
                return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


def _fetch_drift_alerts() -> list[dict]:
    try:
        with ReadonlyConnection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute("""
                    SELECT current_run_id
                    FROM pipeline.data_drift
                    ORDER BY run_timestamp DESC
                    LIMIT 1
                """)
                row = cur.fetchone()
                if not row:
                    return []
                run_id = row["current_run_id"]

                cur.execute("""
                    SELECT table_name, column_name, rule_type, drift_severity,
                           previous_failed_rows, current_failed_rows
                    FROM pipeline.data_drift
                    WHERE current_run_id = %s AND drift_severity != 'STABLE'
                    ORDER BY
                        CASE drift_severity
                            WHEN 'CRITICAL' THEN 0
                            WHEN 'WARNING'  THEN 1
                            ELSE 2
                        END
                """, (run_id,))
                return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


def _fetch_recent_runs(limit: int = 3) -> list[dict]:
    try:
        with ReadonlyConnection() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute("""
                    SELECT batch_id, status, total_rows, quarantined_rows, quarantine_rate
                    FROM pipeline.runs
                    ORDER BY created_at DESC
                    LIMIT %s
                """, (limit,))
                return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


def build_platform_summary() -> dict:
    """Fetch all platform metadata from PostgreSQL and return as a dict."""
    return {
        "health": _fetch_health(),
        "dq_failures": _fetch_dq_failures(),
        "table_stats": _fetch_table_stats(),
        "drift_alerts": _fetch_drift_alerts(),
        "recent_runs": _fetch_recent_runs(),
    }


def build_context(summary: dict | None = None) -> str:
    """Build an LLM-ready context string from PostgreSQL metadata.

    Pass a pre-fetched summary dict to avoid a second DB round-trip, or omit
    to let this function fetch fresh data.  The output format matches the
    legacy _build_context() output so all prompt templates stay unchanged.
    """
    if summary is None:
        summary = build_platform_summary()

    health = summary.get("health", {})
    dq_failures = summary.get("dq_failures", [])
    table_stats = summary.get("table_stats", [])
    drift_alerts = summary.get("drift_alerts", [])
    recent_runs = summary.get("recent_runs", [])

    lines = []

    lines.append("=== PIPELINE HEALTH ===")
    if health:
        lines.append(f"Health Score : {health.get('health_score')} [{health.get('health_label')}]")
        lines.append(f"DQ Score     : {health.get('dq_score')}")
        lines.append(f"Drift Score  : {health.get('drift_score')}")
        lines.append(f"Rules Passed : {health.get('passed_rules')} / {health.get('total_rules')}")
        lines.append(f"Last Updated : {health.get('run_timestamp')}")
    else:
        lines.append("No health data available yet.")

    lines.append("\n=== TABLE STATISTICS ===")
    if table_stats:
        for s in table_stats:
            lines.append(
                f"{s['table_name']}: "
                f"rows={s['row_count']}, "
                f"distinct={s['distinct_count']}, "
                f"nulls={s['total_null_count']}"
            )
    else:
        lines.append("No table statistics available yet.")

    lines.append("\n=== DATA QUALITY FAILURES ===")
    if not dq_failures:
        lines.append("No failures.")
    else:
        for f in dq_failures:
            lines.append(
                f"[FAIL] {f['table_name']}.{f['column_name']} "
                f"({f['rule_type']}) — failed_rows={f['failed_rows']}"
            )

    lines.append("\n=== DRIFT ALERTS ===")
    if not drift_alerts:
        lines.append("No alerts.")
    else:
        for d in drift_alerts:
            lines.append(
                f"[{d['drift_severity']}] {d['table_name']}.{d['column_name']} "
                f"prev={d['previous_failed_rows']} curr={d['current_failed_rows']}"
            )

    if recent_runs:
        lines.append("\n=== RECENT RUNS ===")
        for r in recent_runs:
            lines.append(
                f"batch={r['batch_id']} status={r['status']} "
                f"total_rows={r['total_rows']} quarantine_rate={r['quarantine_rate']}"
            )

    return "\n".join(lines)
