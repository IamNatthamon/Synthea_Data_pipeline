from pyspark.sql import DataFrame

from spark.dq.rules import _check_nulls


def run_conditions_dq(conditions_clean_df: DataFrame) -> list[dict]:
    results = []

    results += _check_nulls(
        df=conditions_clean_df,
        table_name="conditions",
        columns=["patient_id", "encounter_id", "condition_code", "start_date"],
    )
    results += _check_nulls(
        df=conditions_clean_df,
        table_name="conditions",
        columns=["condition_status"],
    )

    return results