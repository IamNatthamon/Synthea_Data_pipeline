from pyspark.sql import DataFrame

from spark.dq.rules import _check_nulls


def run_observations_dq(observations_clean_df: DataFrame) -> list[dict]:
    results = []

    results += _check_nulls(
        df=observations_clean_df,
        table_name="observations",
        columns=["patient_id","observation_code", "observation_date"],
    )

    return results