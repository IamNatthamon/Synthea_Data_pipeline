from pyspark.sql import DataFrame

from spark.dq.rules import _check_nulls, _check_range


def run_medications_dq(medications_clean_df: DataFrame) -> list[dict]:
    results = []

    results += _check_nulls(
        df=medications_clean_df,
        table_name="medications",
        columns=["patient_id", "encounter_id", "medication_code", "start_date"],
    )
    results += _check_range(
        df=medications_clean_df,
        table_name="medications",
        column="total_cost",
        min_value=0,
    )
    results += _check_range(
        df=medications_clean_df,
        table_name="medications",
        column="patient_medication_cost",
        min_value=0,
    )

    return results