"""
Rule-based root cause analysis — deterministic, no LLM, safe to run inside DAG task.
Reads from pipeline.quarantine, pipeline.data_drift, pipeline.volume_trend, pipeline.spark_quality.
"""
import psycopg2.extras

from spark.ai.bug_investigator import _fetch_error_summary, _fetch_sample_records
from spark.ai.db_pool import ReadonlyConnection


def _fetch_drift_signals(dag_run_id: str) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT table_name, rule_type, column_name, drift_severity
                FROM pipeline.data_drift
                WHERE current_run_id = %s AND drift_severity != 'STABLE'
                ORDER BY drift_severity DESC
                LIMIT 10
            """, (dag_run_id,))
            return [dict(r) for r in cur.fetchall()]


def _fetch_volume_anomalies(dag_run_id: str) -> list[dict]:
    with ReadonlyConnection() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute("""
                SELECT table_name, volume_status, diff_pct, current_row_count, previous_row_count
                FROM pipeline.volume_trend
                WHERE run_timestamp = (
                    SELECT run_timestamp FROM pipeline.volume_trend
                    WHERE table_name IN (SELECT DISTINCT table_name FROM pipeline.volume_trend)
                    ORDER BY run_timestamp DESC LIMIT 1
                )
                AND volume_status != 'STABLE'
            """)
            return [dict(r) for r in cur.fetchall()]


def _infer_root_cause(error_summary: list[dict], drift_signals: list[dict], volume_anomalies: list[dict]) -> dict:
    if not error_summary:
        return {
            "root_cause": "No quarantine records found — pipeline appears healthy.",
            "evidence": {},
            "confidence_score": 0.1,
            "error_type": "none",
            "primary_table": None,
        }

    top = error_summary[0]
    error_type = top["error_type"]
    table_name = top["table_name"]
    error_count = top["error_count"]

    affected_tables = list({r["table_name"] for r in error_summary})

    root_cause_map = {
        "orphan_record": (
            f"Upstream FK violation in {table_name}: {error_count} records reference "
            "non-existent parent rows. Likely caused by out-of-order batch loading or "
            "missing parent table data."
        ),
        "missing_required_field": (
            f"Required fields are null/empty in {table_name}: {error_count} records affected. "
            "Possible upstream data truncation, ETL mapping error, or schema change."
        ),
        "invalid_date": (
            f"Date format mismatch in {table_name}: {error_count} records have unparseable dates. "
            "Likely caused by source system format change or data corruption."
        ),
        "invalid_gender": (
            f"Gender field contains invalid values in {table_name}: {error_count} records. "
            "Source system may have expanded valid gender values beyond M/F."
        ),
    }

    root_cause = root_cause_map.get(
        error_type,
        f"Unknown error pattern '{error_type}' in {table_name}: {error_count} records quarantined.",
    )

    if drift_signals:
        critical_drift = [d for d in drift_signals if d["drift_severity"] == "CRITICAL"]
        if critical_drift:
            root_cause += f" CRITICAL drift detected in {critical_drift[0]['table_name']}.{critical_drift[0]['column_name']} — possible upstream distribution shift."

    # Confidence scoring
    confidence = 0.5
    confidence += 0.1 * min(len(error_summary), 3)
    if drift_signals:
        confidence += 0.1
    if volume_anomalies:
        confidence += 0.1
    confidence = min(confidence, 0.95)

    severity = "HIGH" if error_count > 100 else ("MEDIUM" if error_count > 10 else "LOW")
    if error_type == "orphan_record":
        severity = "HIGH"

    return {
        "root_cause": root_cause,
        "evidence": {
            "top_error_types": [
                {"table": r["table_name"], "error_type": r["error_type"], "count": r["error_count"]}
                for r in error_summary[:5]
            ],
            "affected_tables": affected_tables,
            "quarantine_count": sum(r["error_count"] for r in error_summary),
            "drift_signals": [
                {"table": d["table_name"], "column": d["column_name"], "severity": d["drift_severity"]}
                for d in drift_signals
            ],
            "volume_anomalies": [
                {"table": v["table_name"], "status": v["volume_status"], "diff_pct": float(v["diff_pct"] or 0)}
                for v in volume_anomalies
            ],
        },
        "confidence_score": round(confidence, 4),
        "error_type": error_type,
        "severity": severity,
        "primary_table": table_name,
    }


def analyze(batch_id: str, dag_run_id: str) -> dict:
    """Analyze a batch run and return structured root cause dict."""
    error_summary = _fetch_error_summary(dag_run_id=dag_run_id)
    drift_signals = _fetch_drift_signals(dag_run_id)
    volume_anomalies = _fetch_volume_anomalies(dag_run_id)
    return _infer_root_cause(error_summary, drift_signals, volume_anomalies)
