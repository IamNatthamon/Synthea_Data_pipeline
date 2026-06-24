from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.utils.postgres_reader import read_table


def transform_patients(spark, df=None) -> DataFrame:
    patients_df = df if df is not None else read_table(spark, "synthea.patients")

    patients_clean_df = (
        patients_df
        .withColumn(
            "healthcare_expenses",
            F.col("healthcare_expenses").cast("double")
        )
        .withColumn(
            "healthcare_coverage",
            F.col("healthcare_coverage").cast("double")
        )
        .withColumn("lat", F.col("lat").cast("double"))
        .withColumn("lon", F.col("lon").cast("double"))
        .withColumn(
            "age",
            F.floor(
                F.datediff(
                    F.when(
                        F.col("deathdate").isNotNull(),
                        F.col("deathdate")
                    ).otherwise(F.current_date()),
                    F.col("birthdate")
                ) / 365.25
            ).cast("int")
        )
        .withColumn(
            "full_name",
            F.concat_ws(
                " ",
                F.col("prefix"),
                F.col("first_name"),
                F.col("last_name"),
                F.col("suffix")
            )
        )
        .withColumn(
            "gender",
            F.when(F.col("gender") == "M", "Male")
            .when(F.col("gender") == "F", "Female")
            .otherwise(F.col("gender"))
        )
    )

    nullable_columns = [
        "prefix",
        "suffix",
        "maiden",
        "marital",
        "drivers",
        "passport",
        "county",
        "zip"
    ]

    for column_name in nullable_columns:
        patients_clean_df = patients_clean_df.withColumn(
            column_name,
            F.when(
                F.col(column_name) == "",
                None
            ).otherwise(
                F.col(column_name)
            )
        )

    return patients_clean_df