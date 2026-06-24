from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from spark.utils.postgres_config import POSTGRES_CONFIG

def build_condition_summary(
    conditions_clean_df: DataFrame,
) -> DataFrame:

    condition_summary_df = (
        conditions_clean_df
        .groupBy("condition_code", "condition_description")
        .agg(
            F.countDistinct("patient_id").alias("patient_count"),
            F.count("id").alias("total_case_count"),
            F.sum(
                F.when(F.col("condition_status") == "ACTIVE", 1).otherwise(0)
            ).alias("active_case_count"),
            F.sum(
                F.when(F.col("condition_status") == "RESOLVED", 1).otherwise(0)
            ).alias("resolved_case_count"),
            F.min("start_date").alias("first_seen_date"),
            F.max("start_date").alias("last_seen_date"),
        )
    )

    return condition_summary_df

def write_condition_summary(condition_summary_df: DataFrame) -> None:
    jdbc_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    condition_summary_df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.condition_summary",
        mode="overwrite",
        properties=jdbc_properties,
    )