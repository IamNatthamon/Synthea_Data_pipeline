from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table


def transform_observations(spark, df=None) -> DataFrame:
    observations_df = df if df is not None else read_table(spark, "synthea.patients")(spark, "synthea.observations")

    observations_clean_df = observations_df

    nullable_columns = [
        "observation_value",
        "units",
        "observation_type",
    ]

    for column_name in nullable_columns:
        observations_clean_df = observations_clean_df.withColumn(
            column_name,
            F.when(
                F.col(column_name) == "",
                None
            ).otherwise(
                F.col(column_name)
            )
        )

    return observations_clean_df