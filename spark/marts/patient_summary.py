from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


def build_patient_summary(
    patients_clean_df: DataFrame,
    encounters_clean_df: DataFrame,
    conditions_clean_df: DataFrame,
    medications_clean_df: DataFrame,
) -> DataFrame:

    encounter_stats = (
        encounters_clean_df
        .groupBy("patient_id")
        .agg(
            F.count("encounter_id").alias("encounter_count"),
            F.max("start_date").alias("last_encounter_date"),
            F.sum("total_claim_cost").alias("total_claim_cost"),
            F.sum("patient_cost").alias("total_patient_cost"),
        )
    )

    active_conditions = (
        conditions_clean_df
        .filter(F.col("condition_status") == "ACTIVE")
        .groupBy("patient_id")
        .agg(
            F.count("id").alias("active_condition_count")
        )
    )

    medication_stats = (
        medications_clean_df
        .groupBy("patient_id")
        .agg(
            F.count("id").alias("medication_count"),
            F.sum("patient_medication_cost").alias("total_medication_cost"),
        )
    )

    patient_summary_df = (
        patients_clean_df
        .select(
            "id",
            "full_name",
            "gender",
            "age",
            "deathdate",
        )
        .withColumn(
            "is_deceased",
            F.col("deathdate").isNotNull()
        )
        .drop("deathdate")
        .join(encounter_stats, patients_clean_df.id == encounter_stats.patient_id, "left")
        .drop("patient_id")
        .join(active_conditions, patients_clean_df.id == active_conditions.patient_id, "left")
        .drop("patient_id")
        .join(medication_stats, patients_clean_df.id == medication_stats.patient_id, "left")
        .drop("patient_id")
        .withColumnRenamed("id", "patient_id")
        .fillna({
            "encounter_count": 0,
            "active_condition_count": 0,
            "medication_count": 0,
            "total_claim_cost": 0.0,
            "total_patient_cost": 0.0,
            "total_medication_cost": 0.0,
        })
    )

    return patient_summary_df


def write_patient_summary(patient_summary_df: DataFrame) -> None:
    jdbc_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    patient_summary_df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.patient_summary",
        mode="overwrite",
        properties=jdbc_properties,
    )