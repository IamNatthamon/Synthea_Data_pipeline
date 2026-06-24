from pyspark.sql import DataFrame

from spark.dq.rules import _check_nulls, _check_duplicates, _check_range


def run_patients_dq(patients_clean_df: DataFrame) -> list[dict]:
    results = []

    results += _check_nulls(
        df=patients_clean_df,
        table_name="patients",
        columns=["id", "birthdate", "gender"],
    )
    results += _check_duplicates(
        df=patients_clean_df,
        table_name="patients",
        columns=["id"],
    )
    results += _check_range(
        df=patients_clean_df,
        table_name="patients",
        column="age",
        min_value=0,
        max_value=150,
    )
    results += _check_range(
        df=patients_clean_df,
        table_name="patients",
        column="healthcare_expenses",
        min_value=0,
    )

    return results