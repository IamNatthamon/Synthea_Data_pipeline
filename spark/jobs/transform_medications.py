from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table


def transform_medications(spark, df=None) -> DataFrame:
    medications_df = df if df is not None else read_table(spark, "synthea.medications")

    medications_clean_df = (
        medications_df
        .withColumn(
            "base_cost",
            F.col("base_cost").cast("double")
        )
        .withColumn(
            "payer_coverage",
            F.col("payer_coverage").cast("double")
        )
        .withColumn(
            "total_cost",
            F.col("total_cost").cast("double")
        )
        .withColumn(
            "patient_medication_cost",
            F.col("total_cost") - F.col("payer_coverage")
        )
    )

    nullable_columns = [
        "reason_code",
        "reason_description",
    ]

    for column_name in nullable_columns:
        medications_clean_df = medications_clean_df.withColumn(
            column_name,
            F.when(
                F.col(column_name) == "",
                None
            ).otherwise(
                F.col(column_name)
            )
        )

    return medications_clean_df