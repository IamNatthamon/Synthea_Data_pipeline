from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table
from spark.utils.postgres_config import POSTGRES_CONFIG


# Build condition_age_summary mart
# Population-level analytics: age_group x condition
# ไม่มี patient_id / full_name — aggregate เท่านั้น
def build_condition_age_summary(spark, patients_df=None, conditions_df=None):
    if patients_df is None:
        patients_df = read_table(spark, "synthea.patients")

    if conditions_df is None:
        conditions_df = read_table(spark, "synthea.conditions")

    # คำนวณ age
    patients_with_age = patients_df.select(
        "id",
        F.floor(F.datediff(F.current_date(), F.col("birthdate")) / 365.25)
            .cast("int")
            .alias("age"),
    )

    # แบ่ง age_group
    patients_with_group = patients_with_age.withColumn(
        "age_group",
        F.when(F.col("age") <= 18, "0-18")
         .when(F.col("age") <= 40, "19-40")
         .when(F.col("age") <= 60, "41-60")
         .when(F.col("age") <= 80, "61-80")
         .otherwise("81+"),
    )

    # condition_status — ตาม pattern เดียวกับ transform_conditions.py
    conditions_with_status = conditions_df.select(
        "patient_id",
        "condition_code",
        "condition_description",
        "stop_date",
    ).withColumn(
        "condition_status",
        F.when(F.col("stop_date").isNull(), "ACTIVE").otherwise("RESOLVED"),
    )

    joined = patients_with_group.join(
        conditions_with_status,
        patients_with_group["id"] == conditions_with_status["patient_id"],
        "inner",
    )

    # Aggregate — group by age_group + condition
    result = joined.groupBy(
        "age_group", "condition_code", "condition_description"
    ).agg(
        F.countDistinct("id").alias("patient_count"),
        F.count(F.when(F.col("condition_status") == "ACTIVE", 1)).alias("active_case_count"),
        F.count(F.when(F.col("condition_status") == "RESOLVED", 1)).alias("resolved_case_count"),
    )

    return result


def write_condition_age_summary(spark, df=None) -> None:
    if df is None:
        df = build_condition_age_summary(spark)

    write_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.condition_age_summary",
        mode="overwrite",
        properties=write_properties,
    )

    print("marts.condition_age_summary เขียนสำเร็จ")