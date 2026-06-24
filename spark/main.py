from spark.jobs.transform_patients import transform_patients
from spark.jobs.transform_encounters import transform_encounters
from spark.jobs.transform_conditions import transform_conditions
from spark.jobs.transform_medications import transform_medications
from spark.jobs.transform_observations import transform_observations
from spark.marts.patient_summary import build_patient_summary, write_patient_summary
from spark.marts.condition_summary import build_condition_summary, write_condition_summary
from spark.marts.cost_summary import build_cost_summary, write_cost_summary
from spark.dq.runner import run_all_dq, write_dq_results
from spark.monitoring.table_statistics import (
    compute_all_table_statistics, write_table_statistics,
    compute_volume_trend, write_volume_trend,
)
from spark.monitoring.data_drift import (
    compute_data_drift, write_data_drift,
    compute_distribution_drift, write_distribution_drift,
)
from spark.monitoring.pipeline_health import compute_pipeline_health, write_pipeline_health
from spark.monitoring.summary_report import build_summary_report
from spark.utils.spark_session import create_spark_session


def main():
    spark = create_spark_session()

    # -----------------------------------------------------------------------
    # Transform
    # -----------------------------------------------------------------------
    patients_clean_df    = transform_patients(spark)
    encounters_clean_df  = transform_encounters(spark)
    conditions_clean_df  = transform_conditions(spark)
    medications_clean_df = transform_medications(spark)
    observations_clean_df = transform_observations(spark)

    print("\nPATIENTS CLEAN")
    patients_clean_df.select(
        "id", "full_name", "gender", "age",
        "healthcare_expenses", "healthcare_coverage"
    ).show(5)

    print("\nENCOUNTERS CLEAN")
    encounters_clean_df.select(
        "encounter_id", "patient_id",
        "base_encounter_cost", "total_claim_cost",
        "payer_coverage", "patient_cost"
    ).show(5)

    print("\nCONDITIONS CLEAN")
    conditions_clean_df.select(
        "id", "patient_id",
        "start_date", "stop_date", "condition_status"
    ).show(5)

    print("\nMEDICATIONS CLEAN")
    medications_clean_df.select(
        "id", "patient_id",
        "base_cost", "payer_coverage",
        "total_cost", "patient_medication_cost"
    ).show(5)

    print("\nOBSERVATIONS CLEAN")
    observations_clean_df.select(
        "id", "patient_id",
        "observation_date", "observation_code",
        "observation_description", "observation_value"
    ).show(5)

    # -----------------------------------------------------------------------
    # Phase 3.3 Business Data Mart
    # -----------------------------------------------------------------------
    print("\nBUILDING PATIENT SUMMARY")
    patient_summary_df = build_patient_summary(
        patients_clean_df=patients_clean_df,
        encounters_clean_df=encounters_clean_df,
        conditions_clean_df=conditions_clean_df,
        medications_clean_df=medications_clean_df,
    )
    patient_summary_df.select(
        "patient_id", "full_name", "gender", "age", "is_deceased",
        "encounter_count", "last_encounter_date",
        "active_condition_count", "medication_count",
        "total_claim_cost", "total_patient_cost", "total_medication_cost"
    ).show(5)
    write_patient_summary(patient_summary_df)
    print("Done.")

    print("\nBUILDING CONDITION SUMMARY")
    condition_summary_df = build_condition_summary(
        conditions_clean_df=conditions_clean_df,
    )
    condition_summary_df.show(5)
    write_condition_summary(condition_summary_df)
    print("Done.")

    print("\nBUILDING COST SUMMARY")
    cost_summary_df = build_cost_summary(
        encounters_clean_df=encounters_clean_df,
        medications_clean_df=medications_clean_df,
    )
    cost_summary_df.show(5)
    write_cost_summary(cost_summary_df)
    print("Done.")

    # -----------------------------------------------------------------------
    # Phase 3.4 Data Quality
    # -----------------------------------------------------------------------
    print("\nRUNNING DATA QUALITY CHECKS")
    dq_results = run_all_dq(
        patients_clean_df=patients_clean_df,
        encounters_clean_df=encounters_clean_df,
        conditions_clean_df=conditions_clean_df,
        medications_clean_df=medications_clean_df,
        observations_clean_df=observations_clean_df,
    )
    for result in dq_results:
        status = "PASS" if result["passed"] else "FAIL"
        print(
            f"  [{status}] {result['table_name']}.{result['column_name']}"
            f" ({result['rule_type']}) — failed_rows={result['failed_rows']}"
        )
    write_dq_results(spark, dq_results)
    print("Done.")

    # -----------------------------------------------------------------------
    # Metadata & Monitoring
    # -----------------------------------------------------------------------
    print("\nCOMPUTING TABLE STATISTICS")
    stats = compute_all_table_statistics(
        patients_clean_df=patients_clean_df,
        encounters_clean_df=encounters_clean_df,
        conditions_clean_df=conditions_clean_df,
        medications_clean_df=medications_clean_df,
        observations_clean_df=observations_clean_df,
    )
    for s in stats:
        print(
            f"  {s['table_name']}: "
            f"rows={s['row_count']}, "
            f"distinct={s['distinct_count']}, "
            f"nulls={s['total_null_count']}"
        )
    write_table_statistics(spark, stats)
    print("Done.")

    print("\nCOMPUTING VOLUME TREND")
    volume_trend = compute_volume_trend(spark, stats)
    for v in volume_trend:
        print(
            f"  [{v['volume_status']}] {v['table_name']}: "
            f"prev={v['previous_row_count']} curr={v['current_row_count']} "
            f"diff={v['diff_pct']}%"
        )
    write_volume_trend(spark, volume_trend)
    print("Done.")

    print("\nCOMPUTING DATA DRIFT")
    drift_results = compute_data_drift(spark)
    for d in drift_results:
        print(
            f"  [{d['drift_severity']}] {d['table_name']}.{d['column_name']}"
            f" — prev={d['previous_failed_rows']} curr={d['current_failed_rows']}"
        )
    write_data_drift(spark, drift_results)
    print("Done.")

    print("\nCOMPUTING DISTRIBUTION DRIFT")
    dist_results = compute_distribution_drift(
        spark=spark,
        patients_clean_df=patients_clean_df,
        conditions_clean_df=conditions_clean_df,
    )
    for d in dist_results:
        print(
            f"[{d['drift_severity']}] {d['table_name']}.{d['column_name']}"
            f"'{d['category']}': prev={d['previous_pct']}% curr={d['current_pct']}%"
        )
    write_distribution_drift(spark, dist_results)
    print("Done.")

    print("\nCOMPUTING PIPELINE HEALTH")
    health = compute_pipeline_health(spark, stats)
    print(f"DQ Score : {health['dq_score']}")
    print(f"Drift Score : {health['drift_score']}")
    print(f"Health Score: {health['health_score']} [{health['health_label']}]")
    write_pipeline_health(spark, health)
    print("Done.")

    print("\nBUILDING SUMMARY REPORT")
    report = build_summary_report(spark)
    print(f"Health : {report['health'].get('health_label')} ({report['health'].get('health_score')})")
    print(f"DQ Failures : {len(report['dq_failures'])}")
    print(f"Drift Alerts: {len(report['drift_alerts'])}")
    print("Done.")


if __name__ == "__main__":
    main()