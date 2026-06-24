from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table


def transform_conditions(spark, df=None) -> DataFrame:
    conditions_df = df if df is not None else read_table(spark, "synthea.conditions")

    conditions_clean_df = (
        conditions_df
        .withColumn(
            "start_date",
            F.col("start_date").cast("date")
        )
        .withColumn(
            "stop_date",
            F.col("stop_date").cast("date")
        )
        .withColumn(
            "condition_status",
            F.when(
                F.col("stop_date").isNull(),
                "ACTIVE"
            ).otherwise("RESOLVED")
        )
    )

    return conditions_clean_df