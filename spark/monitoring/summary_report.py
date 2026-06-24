from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


def build_summary_report(spark: SparkSession) -> dict:
    jdbc_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    # -----------------------------------------------------------------------
    # Pipeline Health
    # -----------------------------------------------------------------------
    health_df = spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.pipeline_health",
        properties=jdbc_properties,
    )

    latest_health = (
        health_df
        .orderBy(F.col("run_timestamp").desc())
        .limit(1)
        .collect()
    )

    health = {}
    if latest_health:
        row = latest_health[0]
        health = {
            "health_score": row["health_score"],
            "health_label": row["health_label"],
            "dq_score": row["dq_score"],
            "drift_score": row["drift_score"],
            "total_rules": row["total_rules"],
            "passed_rules": row["passed_rules"],
            "run_timestamp": row["run_timestamp"],
        }

    # -----------------------------------------------------------------------
    # DQ Failures
    # -----------------------------------------------------------------------
    dq_df = spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.spark_quality",
        properties=jdbc_properties,
    )

    latest_run_id = (
        dq_df
        .orderBy(F.col("run_timestamp").desc())
        .limit(1)
        .collect()
    )

    dq_failures = []
    if latest_run_id:
        run_id = latest_run_id[0]["run_id"]
        failures = (
            dq_df
            .filter(
                (F.col("run_id") == run_id) &
                (F.col("passed") == False)
            )
            .collect()
        )
        for row in failures:
            dq_failures.append({
                "table_name": row["table_name"],
                "rule_type": row["rule_type"],
                "column_name": row["column_name"],
                "failed_rows": row["failed_rows"],
                "total_rows": row["total_rows"],
            })

    # -----------------------------------------------------------------------
    # Table Statistics 
    # -----------------------------------------------------------------------
    stats_df = spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.table_statistics",
        properties=jdbc_properties,
    )

    latest_stats_ts = (
        stats_df
        .orderBy(F.col("run_timestamp").desc())
        .limit(1)
        .collect()
    )

    table_stats = []
    if latest_stats_ts:
        ts = latest_stats_ts[0]["run_timestamp"]
        rows = (
            stats_df
            .filter(F.col("run_timestamp") == ts)
            .collect()
        )
        for row in rows:
            table_stats.append({
                "table_name": row["table_name"],
                "row_count": row["row_count"],
                "distinct_count": row["distinct_count"],
                "total_null_count": row["total_null_count"],
            })

    # -----------------------------------------------------------------------
    # Drift Alerts 
    # -----------------------------------------------------------------------
    drift_alerts = []
    try:
        drift_df = spark.read.jdbc(
            url=POSTGRES_CONFIG["url"],
            table="pipeline.data_drift",
            properties=jdbc_properties,
        )

        latest_drift = (
            drift_df
            .orderBy(F.col("run_timestamp").desc())
            .limit(1)
            .collect()
        )

        if latest_drift:
            latest_drift_run = latest_drift[0]["current_run_id"]
            alerts = (
                drift_df
                .filter(
                    (F.col("current_run_id") == latest_drift_run) &
                    (F.col("drift_severity") != "STABLE")
                )
                .collect()
            )
            for row in alerts:
                drift_alerts.append({
                    "table_name": row["table_name"],
                    "column_name": row["column_name"],
                    "rule_type": row["rule_type"],
                    "drift_severity": row["drift_severity"],
                    "previous_failed_rows": row["previous_failed_rows"],
                    "current_failed_rows": row["current_failed_rows"],
                })
    except Exception:
        pass

    # -----------------------------------------------------------------------
    # Assemble report
    # -----------------------------------------------------------------------
    return {
        "health": health,
        "dq_failures": dq_failures,
        "table_stats": table_stats,
        "drift_alerts": drift_alerts,
    }