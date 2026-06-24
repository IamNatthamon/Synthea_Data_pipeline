from pathlib import Path

import pandas as pd

from airflow.providers.postgres.hooks.postgres import PostgresHook


PATIENT_COLUMN_MAPPING = {
    "Id": "id",
    "BIRTHDATE": "birthdate",
    "DEATHDATE": "deathdate",
    "SSN": "ssn",
    "DRIVERS": "drivers",
    "PASSPORT": "passport",
    "PREFIX": "prefix",
    "FIRST": "first_name",
    "LAST": "last_name",
    "SUFFIX": "suffix",
    "MAIDEN": "maiden",
    "MARITAL": "marital",
    "RACE": "race",
    "ETHNICITY": "ethnicity",
    "GENDER": "gender",
    "BIRTHPLACE": "birthplace",
    "ADDRESS": "address",
    "CITY": "city",
    "STATE": "state",
    "COUNTY": "county",
    "ZIP": "zip",
    "LAT": "lat",
    "LON": "lon",
    "HEALTHCARE_EXPENSES": "healthcare_expenses",
    "HEALTHCARE_COVERAGE": "healthcare_coverage",
}

CONDITION_COLUMN_MAPPING = {
    "START": "start_date",
    "STOP": "stop_date",
    "PATIENT": "patient_id",
    "ENCOUNTER": "encounter_id",
    "CODE": "condition_code",
    "DESCRIPTION": "condition_description",
}

ENCOUNTER_COLUMN_MAPPING = {
    "Id": "encounter_id",
    "START": "start_date",
    "STOP": "stop_date",
    "PATIENT": "patient_id",
    "ORGANIZATION": "organization_id",
    "PROVIDER": "provider_id",
    "PAYER": "payer_id",
    "ENCOUNTERCLASS": "encounter_class",
    "CODE": "encounter_code",
    "DESCRIPTION": "encounter_description",
    "BASE_ENCOUNTER_COST": "base_encounter_cost",
    "TOTAL_CLAIM_COST": "total_claim_cost",
    "PAYER_COVERAGE": "payer_coverage",
    "REASONCODE": "reason_code",
    "REASONDESCRIPTION": "reason_description",
}

MEDICATION_COLUMN_MAPPING = {
    "START": "start_date",
    "STOP": "stop_date",
    "PATIENT": "patient_id",
    "PAYER": "payer_id",
    "ENCOUNTER": "encounter_id",
    "CODE": "medication_code",
    "DESCRIPTION": "medication_description",
    "BASE_COST": "base_cost",
    "PAYER_COVERAGE": "payer_coverage",
    "DISPENSES": "dispenses",
    "TOTALCOST": "total_cost",
    "REASONCODE": "reason_code",
    "REASONDESCRIPTION": "reason_description",
}

OBSERVATION_COLUMN_MAPPING = {
    "DATE": "observation_date",
    "PATIENT": "patient_id",
    "ENCOUNTER": "encounter_id",
    "CODE": "observation_code",
    "DESCRIPTION": "observation_description",
    "VALUE": "observation_value",
    "UNITS": "units",
    "TYPE": "observation_type",
}

def load_patients_to_postgres(
    csv_path: str,
    batch_id: str,
    postgres_conn_id: str,
) -> dict:

    df = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=False,
    )

    df = df.rename(columns=PATIENT_COLUMN_MAPPING)

    df["batch_id"] = batch_id

    insert_columns = [
        "id",
        "birthdate",
        "deathdate",
        "ssn",
        "drivers",
        "passport",
        "prefix",
        "first_name",
        "last_name",
        "suffix",
        "maiden",
        "marital",
        "race",
        "ethnicity",
        "gender",
        "birthplace",
        "address",
        "city",
        "state",
        "county",
        "zip",
        "lat",
        "lon",
        "healthcare_expenses",
        "healthcare_coverage",
        "batch_id",
    ]

    df = df[insert_columns]
    df = df.replace("", None)

    hook = PostgresHook(
        postgres_conn_id=postgres_conn_id
    )

    hook.run(
        """
        DELETE FROM synthea.patients
        WHERE batch_id = %s
        """,
        parameters=(batch_id,),
    )

    rows = list(
        df.itertuples(
            index=False,
            name=None,
        )
    )

    hook.insert_rows(
        table="synthea.patients",
        rows=rows,
        target_fields=insert_columns,
    )

    return {
        "batch_id": batch_id,
        "rows_inserted": len(rows),
    }

def insert_conditions_to_postgres(
    csv_path: str,
    batch_id: str,
    postgres_conn_id: str,
) -> dict:

    df = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=False,
    )

    df = df.rename(columns=CONDITION_COLUMN_MAPPING)

    df["batch_id"] = batch_id

    insert_columns = [
        "start_date",
        "stop_date",
        "patient_id",
        "encounter_id",
        "condition_code",
        "condition_description",
        "batch_id",
    ]

    df = df[insert_columns]

    df = df.replace("", None)

    hook = PostgresHook(
        postgres_conn_id=postgres_conn_id
    )

    hook.run(
        """
        DELETE FROM synthea.conditions
        WHERE batch_id = %s
        """,
        parameters=(batch_id,),
    )

    rows = list(
        df.itertuples(
            index=False,
            name=None,
        )
    )

    if not rows:
        return {
            "batch_id": batch_id,
            "rows_inserted": 0,
        }

    hook.insert_rows(
        table="synthea.conditions",
        rows=rows,
        target_fields=insert_columns,
    )

    return {
        "batch_id": batch_id,
        "rows_inserted": len(rows),
    }

def insert_encounters_to_postgres(
    csv_path: str,
    batch_id: str,
    postgres_conn_id: str,
) -> dict:

    df = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=False,
    )

    df = df.rename(columns=ENCOUNTER_COLUMN_MAPPING)

    df["batch_id"] = batch_id

    insert_columns = [
        "encounter_id",
        "start_date",
        "stop_date",
        "patient_id",
        "organization_id",
        "provider_id",
        "payer_id",
        "encounter_class",
        "encounter_code",
        "encounter_description",
        "base_encounter_cost",
        "total_claim_cost",
        "payer_coverage",
        "reason_code",
        "reason_description",
        "batch_id",
    ]
    df = df[insert_columns]
    df = df.replace("", None)
    hook = PostgresHook(
        postgres_conn_id=postgres_conn_id
    )

    hook.run(
        """
        DELETE FROM synthea.encounters
        WHERE batch_id = %s
        """,
        parameters=(batch_id,),
    )
    
    rows = list(
        df.itertuples(
            index=False,
            name=None,
        )
    )

    if not rows:
        return {
            "batch_id": batch_id,
            "rows_inserted": 0,
        }                  
    
    hook.insert_rows(
        table="synthea.encounters",
        rows=rows,
        target_fields=insert_columns,
    )

    return {
        "batch_id": batch_id,
        "rows_inserted": len(rows),
    }

def insert_medications_to_postgres(
    csv_path: str,
    batch_id: str,
    postgres_conn_id: str,
) -> dict:

    df = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=False,
    )

    df = df.rename(columns=MEDICATION_COLUMN_MAPPING)

    df["batch_id"] = batch_id

    insert_columns = [
        "start_date",
        "stop_date",
        "patient_id",
        "payer_id",
        "encounter_id",
        "medication_code",
        "medication_description",
        "base_cost",
        "payer_coverage",
        "dispenses",
        "total_cost",
        "reason_code",
        "reason_description",
        "batch_id",
    ]

    df = df[insert_columns]
    df = df.replace("", None)

    hook = PostgresHook(
        postgres_conn_id=postgres_conn_id
    )

    hook.run(
        """
        DELETE FROM synthea.medications
        WHERE batch_id = %s
        """,
        parameters=(batch_id,),
    )

    rows = list(
        df.itertuples(
            index=False,
            name=None,
        )
    )

    if not rows:
        return {
            "batch_id": batch_id,
            "rows_inserted": 0,
        }

    hook.insert_rows(
        table="synthea.medications",
        rows=rows,
        target_fields=insert_columns,
    )

    return {
        "batch_id": batch_id,
        "rows_inserted": len(rows),
    }

def insert_observations_to_postgres(
    csv_path: str,
    batch_id: str,
    postgres_conn_id: str,
) -> dict:

    df = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=False,
    )

    df = df.rename(columns=OBSERVATION_COLUMN_MAPPING)

    df["batch_id"] = batch_id

    insert_columns = [
        "observation_date",
        "patient_id",
        "encounter_id",
        "observation_code",
        "observation_description",
        "observation_value",
        "units",
        "observation_type",
        "batch_id",
    ]

    df = df[insert_columns]
    df = df.replace("", None)

    hook = PostgresHook(
        postgres_conn_id=postgres_conn_id
    )

    hook.run(
        """
        DELETE FROM synthea.observations
        WHERE batch_id = %s
        """,
        parameters=(batch_id,),
    )

    rows = list(
        df.itertuples(
            index=False,
            name=None,
        )
    )

    if not rows:
        return {
            "batch_id": batch_id,
            "rows_inserted": 0,
        }

    hook.insert_rows(
        table="synthea.observations",
        rows=rows,
        target_fields=insert_columns,
    )

    return {
        "batch_id": batch_id,
        "rows_inserted": len(rows),
    }   