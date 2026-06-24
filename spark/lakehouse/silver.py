from pyspark.sql import SparkSession

from spark.jobs.transform_patients import transform_patients
from spark.jobs.transform_encounters import transform_encounters
from spark.jobs.transform_conditions import transform_conditions
from spark.jobs.transform_medications import transform_medications
from spark.jobs.transform_observations import transform_observations


# override read source จาก Bronze แทน PostgreSQL
def _read_from_bronze(spark: SparkSession, table_name: str):
    return spark.table(f"nessie.bronze.{table_name}")


def _write_to_silver(df, table_name: str) -> None:
    df.writeTo(f"nessie.silver.{table_name}").using("iceberg").createOrReplace()


def load_silver(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")

    # patients
    print("Loading silver.patients...")
    patients_bronze_df = _read_from_bronze(spark, "patients")
    patients_clean_df = transform_patients(spark, df=patients_bronze_df)
    _write_to_silver(patients_clean_df, "patients")
    print(f"  Done — {spark.table('nessie.silver.patients').count()} rows")

    # encounters
    print("Loading silver.encounters...")
    encounters_bronze_df = _read_from_bronze(spark, "encounters")
    encounters_clean_df = transform_encounters(spark, df=encounters_bronze_df)
    _write_to_silver(encounters_clean_df, "encounters")
    print(f"  Done — {spark.table('nessie.silver.encounters').count()} rows")

    # conditions
    print("Loading silver.conditions...")
    conditions_bronze_df = _read_from_bronze(spark, "conditions")
    conditions_clean_df = transform_conditions(spark, df=conditions_bronze_df)
    _write_to_silver(conditions_clean_df, "conditions")
    print(f"  Done — {spark.table('nessie.silver.conditions').count()} rows")

    # medications
    print("Loading silver.medications...")
    medications_bronze_df = _read_from_bronze(spark, "medications")
    medications_clean_df = transform_medications(spark, df=medications_bronze_df)
    _write_to_silver(medications_clean_df, "medications")
    print(f"  Done — {spark.table('nessie.silver.medications').count()} rows")

    # observations
    print("Loading silver.observations...")
    observations_bronze_df = _read_from_bronze(spark, "observations")
    observations_clean_df = transform_observations(spark, df=observations_bronze_df)
    _write_to_silver(observations_clean_df, "observations")
    print(f"  Done — {spark.table('nessie.silver.observations').count()} rows")


if __name__ == "__main__":
    from spark.utils.spark_session import create_spark_session

    spark = create_spark_session()

    try:
        load_silver(spark)
        print("\nSilver layer loaded successfully.")
    finally:
        spark.stop()