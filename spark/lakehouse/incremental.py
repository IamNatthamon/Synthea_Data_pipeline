from pyspark.sql import SparkSession

from spark.jobs.transform_patients import transform_patients
from spark.jobs.transform_encounters import transform_encounters
from spark.jobs.transform_conditions import transform_conditions
from spark.jobs.transform_medications import transform_medications
from spark.jobs.transform_observations import transform_observations
from spark.utils.postgres_config import POSTGRES_CONFIG


JDBC_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": POSTGRES_CONFIG["driver"],
}


def _read_from_postgres(spark: SparkSession, table_name: str):
    return spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table=f"synthea.{table_name}",
        properties=JDBC_PROPERTIES,
    )


def _merge_into_bronze(spark: SparkSession, df, table_name: str, merge_key: str) -> None:
    df.createOrReplaceTempView(f"source_{table_name}")

    try:
        spark.table(f"nessie.bronze.{table_name}")
    except Exception:
        df.writeTo(f"nessie.bronze.{table_name}").using("iceberg").create()
        print(f"  Created new table nessie.bronze.{table_name}")
        return

    spark.sql(f"""
        MERGE INTO nessie.bronze.{table_name} AS target
        USING source_{table_name} AS source
        ON target.{merge_key} = source.{merge_key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def _merge_into_silver(spark: SparkSession, df, table_name: str, merge_key: str) -> None:
    df.createOrReplaceTempView(f"source_silver_{table_name}")

    try:
        spark.table(f"nessie.silver.{table_name}")
    except Exception:
        df.writeTo(f"nessie.silver.{table_name}").using("iceberg").create()
        print(f"  Created new table nessie.silver.{table_name}")
        return

    spark.sql(f"""
        MERGE INTO nessie.silver.{table_name} AS target
        USING source_silver_{table_name} AS source
        ON target.{merge_key} = source.{merge_key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


# merge key 
MERGE_KEYS = {
    "patients":     "id",
    "encounters":   "encounter_id",
    "conditions":   "id",
    "medications":  "id",
    "observations": "id",
}


def run_incremental(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")

    tables = ["patients", "encounters", "conditions", "medications", "observations"]
    transforms = {
        "patients":     transform_patients,
        "encounters":   transform_encounters,
        "conditions":   transform_conditions,
        "medications":  transform_medications,
        "observations": transform_observations,
    }

    for table_name in tables:
        merge_key = MERGE_KEYS[table_name]

        print(f"\nIncremental load: {table_name}")

        # Bronze 
        raw_df = _read_from_postgres(spark, table_name)
        _merge_into_bronze(spark, raw_df, table_name, merge_key)
        bronze_count = spark.table(f"nessie.bronze.{table_name}").count()
        print(f"  Bronze: {bronze_count} rows")

        # Silver 
        bronze_df = spark.table(f"nessie.bronze.{table_name}")
        clean_df = transforms[table_name](spark, df=bronze_df)
        _merge_into_silver(spark, clean_df, table_name, merge_key)
        silver_count = spark.table(f"nessie.silver.{table_name}").count()
        print(f"  Silver: {silver_count} rows")


if __name__ == "__main__":
    from spark.utils.spark_session import create_spark_session

    spark = create_spark_session()

    try:
        run_incremental(spark)
        print("\nIncremental load completed. Run again — no duplicates.")
    finally:
        spark.stop()