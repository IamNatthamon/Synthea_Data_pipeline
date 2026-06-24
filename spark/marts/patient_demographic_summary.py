from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table
from spark.utils.postgres_config import POSTGRES_CONFIG


# Build patient_demographic_summary mart
# Population-level analytics: age_group x gender + avg cost
# ไม่มี patient_id / full_name — aggregate เท่านั้น
def build_patient_demographic_summary(spark, patients_df=None, cost_df=None):
    if patients_df is None:
        patients_df = read_table(spark, "synthea.patients")

    if cost_df is None:
        # อ่านจาก marts.cost_summary ที่มีอยู่แล้ว (Phase 3.3)
        cost_df = read_table(spark, "marts.cost_summary")

    # คำนวณ age + age_group
    patients_with_group = patients_df.select(
        "id",
        "gender",
        F.floor(F.datediff(F.current_date(), F.col("birthdate")) / 365.25)
            .cast("int")
            .alias("age"),
    ).withColumn(
        "age_group",
        F.when(F.col("age") <= 18, "0-18")
         .when(F.col("age") <= 40, "19-40")
         .when(F.col("age") <= 60, "41-60")
         .when(F.col("age") <= 80, "61-80")
         .otherwise("81+"),
    )

    # join cost_summary (row-level) เข้ามาเพื่อคำนวณ avg
    joined = patients_with_group.join(
        cost_df.select("patient_id", "total_claim_cost", "total_out_of_pocket"),
        patients_with_group["id"] == cost_df["patient_id"],
        "left",
    )

    # fillna 0 — patient ที่ไม่มี cost record
    joined = joined.fillna(0, subset=["total_claim_cost", "total_out_of_pocket"])

    # Aggregate — group by age_group + gender
    result = joined.groupBy("age_group", "gender").agg(
        F.countDistinct("id").alias("patient_count"),
        F.round(F.avg("total_claim_cost"), 2).alias("avg_total_cost"),
        F.round(F.avg("total_out_of_pocket"), 2).alias("avg_out_of_pocket"),
    )

    return result


def write_patient_demographic_summary(spark, df=None) -> None:
    if df is None:
        df = build_patient_demographic_summary(spark)

    write_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.patient_demographic_summary",
        mode="overwrite",
        properties=write_properties,
    )

    print("marts.patient_demographic_summary เขียนสำเร็จ")