from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table


def transform_encounters(spark, df=None) -> DataFrame:
    encounters_df = df if df is not None else read_table(spark, "synthea.encounters")

    encounters_clean_df = (
        encounters_df
        .withColumn(
            "base_encounter_cost",
            F.col("base_encounter_cost").cast("double")
        )
        .withColumn(
            "total_claim_cost",
            F.col("total_claim_cost").cast("double")
        )
        .withColumn(
            "payer_coverage",
            F.col("payer_coverage").cast("double")
        )
        .withColumn(
            "patient_cost",
            F.col("total_claim_cost") - F.col("payer_coverage")
        )
    )

    nullable_columns = [
        "reason_code",
        "reason_description",
    ]

    for column_name in nullable_columns:
        encounters_clean_df = encounters_clean_df.withColumn(
            column_name,
            F.when(
                F.col(column_name) == "",
                None
            ).otherwise(
                F.col(column_name)
            )
        )

    return encounters_clean_df