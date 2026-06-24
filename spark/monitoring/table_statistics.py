from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


JDBC_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": POSTGRES_CONFIG["driver"],
}


# คำนวณ statistics ของ 1 table
def _compute_table_stats(df, table_name, key_column):
    row_count = df.count()
    distinct_count = df.select(key_column).dropDuplicates().count()
    total_null_count = sum(
        df.filter(F.col(col).isNull()).count()
        for col in df.columns
    )
    return {
        "table_name": table_name,
        "row_count": row_count,
        "distinct_count": distinct_count,
        "key_column": key_column,
        "total_null_count": total_null_count,
        "run_timestamp": datetime.utcnow().isoformat(),
    }


# รัน statistics ทุก table
def compute_all_table_statistics(
    patients_clean_df,
    encounters_clean_df,
    conditions_clean_df,
    medications_clean_df,
    observations_clean_df,
):
    return [
        _compute_table_stats(patients_clean_df,    "patients",    "id"),
        _compute_table_stats(encounters_clean_df,  "encounters",  "encounter_id"),
        _compute_table_stats(conditions_clean_df,  "conditions",  "id"),
        _compute_table_stats(medications_clean_df, "medications", "id"),
        _compute_table_stats(observations_clean_df,"observations","id"),
    ]


# บันทึก statistics ลง postgres
def write_table_statistics(spark, stats):
    spark.createDataFrame(stats).write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.table_statistics",
        mode="append",
        properties=JDBC_PROPERTIES,
    )


# เปรียบเทียบ row_count run นี้ vs run ก่อนหน้า
def compute_volume_trend(spark, current_stats):
    try:
        prev_df = spark.read.jdbc(
            url=POSTGRES_CONFIG["url"],
            table="pipeline.table_statistics",
            properties=JDBC_PROPERTIES,
        )
    except Exception:
        return []

    # หา run ล่าสุดใน postgres (ก่อนหน้า run ปัจจุบัน)
    latest = (
        prev_df
        .orderBy(F.col("run_timestamp").desc())
        .limit(1)
        .collect()
    )
    if not latest:
        return []

    prev_ts = latest[0]["run_timestamp"]
    prev_counts = {
        row["table_name"]: row["row_count"]
        for row in prev_df.filter(F.col("run_timestamp") == prev_ts).collect()
    }

    results = []
    for stat in current_stats:
        table_name = stat["table_name"]
        current_count = stat["row_count"]
        previous_count = prev_counts.get(table_name, 0)

        if previous_count == 0:
            diff_pct = 0.0
            volume_status = "NEW"
        else:
            diff_pct = round((current_count - previous_count) / previous_count * 100, 4)
            if abs(diff_pct) > 20:
                volume_status = "CRITICAL"
            elif abs(diff_pct) > 5:
                volume_status = "WARNING"
            else:
                volume_status = "STABLE"

        results.append({
            "table_name": table_name,
            "previous_row_count": previous_count,
            "current_row_count": current_count,
            "diff_pct": diff_pct,
            "volume_status": volume_status,
            "run_timestamp": datetime.utcnow().isoformat(),
        })

    return results


# บันทึก volume trend ลง postgres
def write_volume_trend(spark, trend_results):
    if not trend_results:
        return
    spark.createDataFrame(trend_results).write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.volume_trend",
        mode="append",
        properties=JDBC_PROPERTIES,
    )