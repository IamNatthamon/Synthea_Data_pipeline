"""
Pure-Python pipeline health refresh — no Spark required.
Reads pipeline.spark_quality and pipeline.data_drift, computes composite
health score, and appends a new row to pipeline.pipeline_health.

Run: python -m spark.monitoring.refresh_health
"""
import logging
import os
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras

logger = logging.getLogger(__name__)

_DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}


def _health_label(score: float) -> str:
    if score >= 90:
        return "HEALTHY"
    if score >= 70:
        return "WARNING"
    return "CRITICAL"


def compute_and_write() -> dict:
    conn = psycopg2.connect(**_DB_CONFIG)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            # Latest DQ run
            cur.execute("""
                SELECT run_id
                FROM pipeline.spark_quality
                ORDER BY run_timestamp DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            if not row:
                logger.warning("No spark_quality rows found — skipping health refresh")
                return {"status": "skipped", "reason": "no spark_quality data"}
            latest_run_id = row["run_id"]

            cur.execute("""
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN passed THEN 1 ELSE 0 END) AS passed
                FROM pipeline.spark_quality
                WHERE run_id = %s
            """, (latest_run_id,))
            dq_row = cur.fetchone()
            total_rules = dq_row["total"] or 0
            passed_rules = dq_row["passed"] or 0
            dq_score = round(passed_rules / total_rules * 100, 2) if total_rules > 0 else 0.0

            # Latest drift run
            cur.execute("""
                SELECT run_timestamp
                FROM pipeline.data_drift
                ORDER BY run_timestamp DESC
                LIMIT 1
            """)
            drift_row = cur.fetchone()
            if drift_row:
                latest_drift_ts = drift_row["run_timestamp"]
                cur.execute("""
                    SELECT COUNT(*) AS total,
                           SUM(CASE WHEN drift_severity != 'CRITICAL' THEN 1 ELSE 0 END) AS stable
                    FROM pipeline.data_drift
                    WHERE run_timestamp = %s
                """, (latest_drift_ts,))
                dr = cur.fetchone()
                total_drift = dr["total"] or 0
                stable_drift = dr["stable"] or 0
                drift_score = round(stable_drift / total_drift * 100, 2) if total_drift > 0 else 100.0
            else:
                drift_score = 100.0

        health_score = round((dq_score * 0.6) + (drift_score * 0.4), 2)
        health_label = _health_label(health_score)
        run_timestamp = datetime.now(timezone.utc).isoformat()

        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pipeline.pipeline_health
                    (dq_score, drift_score, health_score, health_label, total_rules, passed_rules, run_timestamp)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (dq_score, drift_score, health_score, health_label,
                  int(total_rules), int(passed_rules), run_timestamp))
        conn.commit()

        result = {
            "dq_score": dq_score,
            "drift_score": drift_score,
            "health_score": health_score,
            "health_label": health_label,
            "total_rules": int(total_rules),
            "passed_rules": int(passed_rules),
            "run_timestamp": run_timestamp,
        }
        logger.info(f"Health refreshed: {result}")
        return result

    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    result = compute_and_write()
    print(f"Result: {result}")
