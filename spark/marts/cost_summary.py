from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_config import POSTGRES_CONFIG


def build_cost_summary(
    encounters_clean_df: DataFrame,
    medications_clean_df: DataFrame,
) -> DataFrame:

    encounter_costs = (
        encounters_clean_df
        .groupBy("patient_id")
        .agg(
            F.sum("total_claim_cost").alias("total_encounter_claim_cost"),
            F.sum("payer_coverage").alias("total_encounter_coverage"),
            F.sum("patient_cost").alias("total_encounter_out_of_pocket"),
        )
    )

    medication_costs = (
        medications_clean_df
        .groupBy("patient_id")
        .agg(
            F.sum("total_cost").alias("total_medication_claim_cost"),
            F.sum("payer_coverage").alias("total_medication_coverage"),
            F.sum("patient_medication_cost").alias("total_medication_out_of_pocket"),
        )
    )

    cost_summary_df = (
        encounter_costs
        .join(medication_costs, "patient_id", "outer")
        .fillna({
            "total_encounter_claim_cost": 0.0,
            "total_encounter_coverage": 0.0,
            "total_encounter_out_of_pocket": 0.0,
            "total_medication_claim_cost": 0.0,
            "total_medication_coverage": 0.0,
            "total_medication_out_of_pocket": 0.0,
        })
        .withColumn(
            "total_claim_cost",
            F.col("total_encounter_claim_cost") + F.col("total_medication_claim_cost")
        )
        .withColumn(
            "total_coverage",
            F.col("total_encounter_coverage") + F.col("total_medication_coverage")
        )
        .withColumn(
            "total_out_of_pocket",
            F.col("total_encounter_out_of_pocket") + F.col("total_medication_out_of_pocket")
        )
    )

    return cost_summary_df


def write_cost_summary(cost_summary_df: DataFrame) -> None:
    jdbc_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    cost_summary_df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="marts.cost_summary",
        mode="overwrite",
        properties=jdbc_properties,
    )