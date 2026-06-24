from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table
from spark.utils.postgres_config import POSTGRES_CONFIG


# Build cost_by_condition_age mart
# Population-level analytics: age_group x condition + cost
# ไม่มี patient_id / full_name — aggregate เท่านั้น
def build_cost_by_condition_age(spark, patients_df=None, conditions_df=None, cost_df=None):
    if patients_df is None:
        patients_df = read_table(spark, "synthea.patients")

    if conditions_df is None:
        conditions_df = read_table(spark, "synthea.conditions")

    if cost_df is None:
        cost_df = read_table(spark, "marts.cost_summary")

    # คำนวณ age + age_group
    patients_with_group = patients_df.select(
        "id",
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

    conditions_selected = conditions_df.select(
        "patient_id", "condition_code", "condition_description"
    )

    cost_selected = cost_df.select("patient_id", "total_claim_cost")

    # join patients + conditions
    joined = patients_with_group.join(
        conditions_selected,
        patients_with_group["id"] == conditions_selected["patient_id"],
        "inner",
    )

    # join cost
    joined = joined.join(
        cost_selected,
        patients_with_group["id"] == cost_selected["patient_id"],
        "left",
    ).fillna(0, subset=["total_claim_cost"])

    # Aggregate — group by age_group + condition
    result = joined.groupBy(
        "age_group", "condition_code", "condition_description"
    ).agg(
        F.countDistinct(patients_with_group["id"]).alias("patient_count"),
        F.round(F.avg("total_claim_cost"), 2).alias("avg_cost"),
        F.round(F.sum("total_claim_cost"), 2).alias("total_cost"),
    )

    return result


def write_cost_by_condition_age(spark, df=None) -> None:
    if df is None:
        df = build_cost_by_condition_age(spark)

    write_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.cost_by_condition_age",
        mode="overwrite",
        properties=write_properties,
    )

    print("marts.cost_by_condition_age เขียนสำเร็จ")