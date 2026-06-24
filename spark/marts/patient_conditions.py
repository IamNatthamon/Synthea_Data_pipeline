from spark.utils.postgres_reader import read_table
from spark.utils.postgres_config import POSTGRES_CONFIG


# Build patient_conditions mart
# row-level mapping: patient + condition + age + cost
# ใช้สำหรับ cross-entity questions เช่น
#   "ใครอายุมากสุด เป็นโรคอะไร"
#   "โรคไหนพบในคนอายุ 60+ บ่อยสุด"
def build_patient_conditions(spark, patients_df=None, conditions_df=None):
    if patients_df is None:
        patients_df = read_table(spark, "synthea.patients")

    if conditions_df is None:
        conditions_df = read_table(spark, "synthea.conditions")

    # เอาเฉพาะ column ที่จำเป็น — ไม่ลาก column เกินจำเป็น (เรียบง่ายตาม principle)
    patients_selected = patients_df.select(
        "id",
        "first_name",
        "last_name",
        "gender",
        "birthdate",
    )

    conditions_selected = conditions_df.select(
        "patient_id",
        "condition_code",
        "condition_description",
        "start_date",
        "stop_date",
    )

    from pyspark.sql import functions as F

    # คำนวณ age และ full_name ให้ตรงกับ patient_summary
    patients_with_age = patients_selected.withColumn(
        "age",
        F.floor(F.datediff(F.current_date(), F.col("birthdate")) / 365.25).cast("int"),
    ).withColumn(
        "full_name",
        F.concat_ws(" ", F.col("first_name"), F.col("last_name")),
    )

    # condition_status — ตาม pattern เดียวกับ transform_conditions.py
    conditions_with_status = conditions_selected.withColumn(
        "condition_status",
        F.when(F.col("stop_date").isNull(), "ACTIVE").otherwise("RESOLVED"),
    )

    result = patients_with_age.join(
        conditions_with_status,
        patients_with_age["id"] == conditions_with_status["patient_id"],
        "inner",
    ).select(
        patients_with_age["id"].alias("patient_id"),
        "full_name",
        "gender",
        "age",
        "condition_code",
        "condition_description",
        "condition_status",
        "start_date",
        "stop_date",
    )

    return result


def write_patient_conditions(spark, df=None) -> None:
    if df is None:
        df = build_patient_conditions(spark)

    write_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.patient_conditions",
        mode="overwrite",
        properties=write_properties,
    )

    print("marts.patient_conditions เขียนสำเร็จ")