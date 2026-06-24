from pyspark.sql import SparkSession

from spark.marts.patient_summary import build_patient_summary
from spark.marts.condition_summary import build_condition_summary
from spark.marts.cost_summary import build_cost_summary


def _read_from_silver(spark: SparkSession, table_name: str):
    return spark.table(f"nessie.silver.{table_name}")


def _write_to_gold(df, table_name: str) -> None:
    df.writeTo(f"nessie.gold.{table_name}").using("iceberg").createOrReplace()


def load_gold(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")

    patients_clean_df    = _read_from_silver(spark, "patients")
    encounters_clean_df  = _read_from_silver(spark, "encounters")
    conditions_clean_df  = _read_from_silver(spark, "conditions")
    medications_clean_df = _read_from_silver(spark, "medications")

    print("Loading gold.patient_summary...")
    patient_summary_df = build_patient_summary(
        patients_clean_df=patients_clean_df,
        encounters_clean_df=encounters_clean_df,
        conditions_clean_df=conditions_clean_df,
        medications_clean_df=medications_clean_df,
    )
    _write_to_gold(patient_summary_df, "patient_summary")
    print(f"  Done — {spark.table('nessie.gold.patient_summary').count()} rows")

    print("Loading gold.condition_summary...")
    condition_summary_df = build_condition_summary(
        conditions_clean_df=conditions_clean_df,
    )
    _write_to_gold(condition_summary_df, "condition_summary")
    print(f"  Done — {spark.table('nessie.gold.condition_summary').count()} rows")

    print("Loading gold.cost_summary...")
    cost_summary_df = build_cost_summary(
        encounters_clean_df=encounters_clean_df,
        medications_clean_df=medications_clean_df,
    )
    _write_to_gold(cost_summary_df, "cost_summary")
    print(f"  Done — {spark.table('nessie.gold.cost_summary').count()} rows")


if __name__ == "__main__":
    from spark.utils.spark_session import create_spark_session

    spark = create_spark_session()

    try:
        load_gold(spark)
        print("\nGold layer loaded successfully.")
    finally:
        spark.stop()