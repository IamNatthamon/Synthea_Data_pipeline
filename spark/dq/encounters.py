from pyspark.sql import DataFrame

from spark.dq.rules import _check_nulls, _check_duplicates, _check_range


def run_encounters_dq(encounters_clean_df: DataFrame) -> list[dict]:
    results = []

    results += _check_nulls(
        df=encounters_clean_df,
        table_name="encounters",
        columns=["encounter_id", "patient_id", "start_date"],
    )
    results += _check_duplicates(
        df=encounters_clean_df,
        table_name="encounters",
        columns=["encounter_id"],
    )
    results += _check_range(
        df=encounters_clean_df,
        table_name="encounters",
        column="total_claim_cost",
        min_value=0,
    )
    results += _check_range(
        df=encounters_clean_df,
        table_name="encounters",
        column="patient_cost",
        min_value=0,
    )

    return results