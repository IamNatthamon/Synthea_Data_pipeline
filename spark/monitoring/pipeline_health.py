from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


JDBC_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": POSTGRES_CONFIG["driver"],
}


# แปลง score เป็น label
def _health_label(score):
    if score >= 90:
        return "HEALTHY"
    if score >= 70:
        return "WARNING"
    return "CRITICAL"


def compute_pipeline_health(spark, stats):
    # --- DQ Score ---
    # สัดส่วน rules ที่ผ่านใน run ล่าสุด
    dq_df = spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.spark_quality",
        properties=JDBC_PROPERTIES,
    )

    latest_run_id = (
        dq_df
        .orderBy(F.col("run_timestamp").desc())
        .limit(1)
        .collect()[0]["run_id"]
    )

    latest_dq = dq_df.filter(F.col("run_id") == latest_run_id).collect()
    total_rules  = len(latest_dq)
    passed_rules = sum(1 for row in latest_dq if row["passed"])
    dq_score = round(passed_rules / total_rules * 100, 2) if total_rules > 0 else 0.0

    # --- Drift Score ---
    # สัดส่วน checks ที่ไม่ CRITICAL ใน run ล่าสุด
    try:
        drift_df = spark.read.jdbc(
            url=POSTGRES_CONFIG["url"],
            table="pipeline.data_drift",
            properties=JDBC_PROPERTIES,
        )
        latest_drift_run = (
            drift_df
            .orderBy(F.col("run_timestamp").desc())
            .limit(1)
            .collect()
        )
        if latest_drift_run:
            drift_run_id = latest_drift_run[0]["current_run_id"]
            drift_rows = drift_df.filter(
                F.col("current_run_id") == drift_run_id
            ).collect()
            total_drift  = len(drift_rows)
            stable_drift = sum(1 for row in drift_rows if row["drift_severity"] != "CRITICAL")
            drift_score  = round(stable_drift / total_drift * 100, 2) if total_drift > 0 else 100.0
        else:
            drift_score = 100.0
    except Exception:
        drift_score = 100.0

    # --- Health Score ---
    # weighted: DQ 60% + Drift 40%
    health_score = round((dq_score * 0.6) + (drift_score * 0.4), 2)

    return {
        "dq_score": dq_score,
        "drift_score": drift_score,
        "health_score": health_score,
        "health_label": _health_label(health_score),
        "total_rules": total_rules,
        "passed_rules": passed_rules,
        "run_timestamp": datetime.utcnow().isoformat(),
    }


def write_pipeline_health(spark, health):
    spark.createDataFrame([health]).write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.pipeline_health",
        mode="append",
        properties=JDBC_PROPERTIES,
    )