from datetime import datetime
from uuid import uuid4

from pyspark.sql import DataFrame

from spark.dq.patients import run_patients_dq
from spark.dq.encounters import run_encounters_dq
from spark.dq.conditions import run_conditions_dq
from spark.dq.medications import run_medications_dq
from spark.dq.observations import run_observations_dq
from spark.utils.postgres_config import POSTGRES_CONFIG


def run_all_dq(
    patients_clean_df: DataFrame,
    encounters_clean_df: DataFrame,
    conditions_clean_df: DataFrame,
    medications_clean_df: DataFrame,
    observations_clean_df: DataFrame,
    run_id: str | None = None,
) -> list[dict]:

    # ถ้าไม่ส่ง run_id มา สร้างใหม่อัตโนมัติ
    # Phase 4 เป็นต้นไป DAG จะส่ง batch_id เข้ามาแทน
    if run_id is None:
        run_id = str(uuid4())

    run_timestamp = datetime.utcnow().isoformat()

    all_results = []
    all_results += run_patients_dq(patients_clean_df)
    all_results += run_encounters_dq(encounters_clean_df)
    all_results += run_conditions_dq(conditions_clean_df)
    all_results += run_medications_dq(medications_clean_df)
    all_results += run_observations_dq(observations_clean_df)

    for result in all_results:
        result["run_id"] = run_id
        result["run_timestamp"] = run_timestamp

    return all_results


def write_dq_results(spark, dq_results: list[dict]) -> None:
    dq_results_df = spark.createDataFrame(dq_results)

    jdbc_properties = {
        "user": POSTGRES_CONFIG["user"],
        "password": POSTGRES_CONFIG["password"],
        "driver": POSTGRES_CONFIG["driver"],
    }

    dq_results_df.write.jdbc(
        url=POSTGRES_CONFIG["url"],
        table="pipeline.spark_quality",
        mode="append",
        properties=jdbc_properties,
    )