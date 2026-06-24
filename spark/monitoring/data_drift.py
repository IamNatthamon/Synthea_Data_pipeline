from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


JDBC_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": POSTGRES_CONFIG["driver"],
}


# แปลงตัวเลขเป็น severity label
def _severity(previous, current):
    if previous == 0:
        return "STABLE"
    change = (current - previous) / previous
    if change > 0.20:
        return "CRITICAL"
    if change > 0.05:
        return "WARNING"
    return "STABLE"


# เปรียบเทียบ failed_rows ระหว่าง run ล่าสุด 2 รอบ
def compute_data_drift(spark):
    dq_df = spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.spark_quality",
        properties=JDBC_PROPERTIES,
    )

    # หา 2 run ล่าสุด
    latest_runs = (
        dq_df
        .select("run_id", "run_timestamp")
        .dropDuplicates()
        .orderBy(F.col("run_timestamp").desc())
        .limit(2)
        .collect()
    )

    if len(latest_runs) < 2:
        return []

    current_run_id  = latest_runs[0]["run_id"]
    previous_run_id = latest_runs[1]["run_id"]

    current_rows = {
        (row["table_name"], row["rule_type"], row["column_name"]): row["failed_rows"]
        for row in dq_df.filter(F.col("run_id") == current_run_id).collect()
    }
    previous_rows = {
        (row["table_name"], row["rule_type"], row["column_name"]): row["failed_rows"]
        for row in dq_df.filter(F.col("run_id") == previous_run_id).collect()
    }

    results = []
    for (table_name, rule_type, column_name), current_failed in current_rows.items():
        previous_failed = previous_rows.get((table_name, rule_type, column_name), 0)
        results.append({
            "table_name": table_name,
            "rule_type": rule_type,
            "column_name": column_name,
            "previous_failed_rows": previous_failed,
            "current_failed_rows": current_failed,
            "drift_severity": _severity(previous_failed, current_failed),
            "current_run_id": current_run_id,
            "previous_run_id": previous_run_id,
            "run_timestamp": datetime.utcnow().isoformat(),
        })

    return results


# บันทึก drift ลง postgres
def write_data_drift(spark, drift_results):
    if not drift_results:
        return
    spark.createDataFrame(drift_results).write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.data_drift",
        mode="append",
        properties=JDBC_PROPERTIES,
    )


# คำนวณ % ของแต่ละ category ใน column
def _distribution(df, column):
    total = df.count()
    if total == 0:
        return {}
    return {
        str(row[column]): round(row["count"] / total * 100, 4)
        for row in df.groupBy(column).count().collect()
        if row[column] is not None
    }


# เปรียบเทียบ distribution ของ categorical columns
def compute_distribution_drift(spark, patients_clean_df, conditions_clean_df):
    # ดึง distribution snapshot ก่อนหน้า
    try:
        prev_df = spark.read.jdbc(
            url=POSTGRES_CONFIG["url"],
            table="pipeline.distribution_drift",
            properties=JDBC_PROPERTIES,
        )
        latest = prev_df.orderBy(F.col("run_timestamp").desc()).limit(1).collect()
        if latest:
            prev_ts = latest[0]["run_timestamp"]
            prev_rows = {
                (row["table_name"], row["column_name"], row["category"]): row["current_pct"]
                for row in prev_df.filter(F.col("run_timestamp") == prev_ts).collect()
            }
        else:
            prev_rows = {}
    except Exception:
        prev_rows = {}

    # columns ที่ต้อง track
    targets = [
        (patients_clean_df,   "patients",   "gender"),
        (patients_clean_df,   "patients",   "race"),
        (conditions_clean_df, "conditions", "condition_status"),
    ]

    results = []
    for df, table_name, column in targets:
        for category, current_pct in _distribution(df, column).items():
            previous_pct = prev_rows.get((table_name, column, category), current_pct)
            diff = abs(current_pct - previous_pct)

            if diff > 20:
                severity = "CRITICAL"
            elif diff > 5:
                severity = "WARNING"
            else:
                severity = "STABLE"

            results.append({
                "table_name": table_name,
                "column_name": column,
                "category": category,
                "previous_pct": previous_pct,
                "current_pct": current_pct,
                "drift_severity": severity,
                "run_timestamp": datetime.utcnow().isoformat(),
            })

    return results


# บันทึก distribution drift ลง postgres
def write_distribution_drift(spark, dist_results):
    if not dist_results:
        return
    spark.createDataFrame(dist_results).write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.distribution_drift",
        mode="append",
        properties=JDBC_PROPERTIES,
    )