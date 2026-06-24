import csv
import shutil
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parents[1]

SOURCE_BATCH = BASE_DIR / "data" / "synthea" / "input" / "batch_001"
DIRTY_BATCH = BASE_DIR / "data" / "synthea" / "input" / "batch_002_dirty"


def copy_clean_batch() -> None:
    if DIRTY_BATCH.exists():
        shutil.rmtree(DIRTY_BATCH)

    shutil.copytree(SOURCE_BATCH, DIRTY_BATCH)
    print(f"Copied clean batch to: {DIRTY_BATCH}")


def append_row(csv_path: Path, row_updates: dict) -> None:
    with open(csv_path, "r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        fieldnames = reader.fieldnames

        if not fieldnames:
            raise ValueError(f"No header found in {csv_path}")

        first_row = next(reader)

    new_row = {column: first_row.get(column, "") for column in fieldnames}
    new_row.update(row_updates)

    with open(csv_path, "a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writerow(new_row)

    print(f"Injected bad row into: {csv_path.name}")


def inject_patients_errors() -> None:
    path = DIRTY_BATCH / "patients.csv"

    append_row(
        path,
        {
            "Id": "BAD_PATIENT_HEAL_001",
            "BIRTHDATE": "1999-01-01",
            "GENDER": " f ",
        },
    )

    append_row(
        path,
        {
            "Id": "BAD_PATIENT_QUARANTINE_001",
            "BIRTHDATE": "1999-01-01",
            "GENDER": "unknown",
        },
    )

    append_row(
        path,
        {
            "Id": "BAD_PATIENT_QUARANTINE_002",
            "BIRTHDATE": "not-a-date",
            "GENDER": "M",
        },
    )


def inject_encounters_errors() -> None:
    path = DIRTY_BATCH / "encounters.csv"

    append_row(
        path,
        {
            "Id": "BAD_ENCOUNTER_001",
            "START": "2020-01-01T00:00:00Z",
            "STOP": "2020-01-01T01:00:00Z",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTERCLASS": "ambulatory",
        },
    )

    append_row(
        path,
        {
            "Id": "BAD_ENCOUNTER_002",
            "START": "bad-date",
            "PATIENT": "FAKE_PATIENT_ID_2",
            "ENCOUNTERCLASS": "outpatient",
        },
    )


def inject_conditions_errors() -> None:
    path = DIRTY_BATCH / "conditions.csv"

    append_row(
        path,
        {
            "START": "2020-01-01",
            "STOP": "",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "999999",
            "DESCRIPTION": "Injected fake condition",
        },
    )

    append_row(
        path,
        {
            "START": "2020-01-01",
            "STOP": "",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "",
            "DESCRIPTION": "Missing code condition",
        },
    )


def inject_observations_errors() -> None:
    path = DIRTY_BATCH / "observations.csv"

    append_row(
        path,
        {
            "DATE": "2020-01-01T00:00:00Z",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "12345",
            "DESCRIPTION": "  Dirty observation text  ",
            "VALUE": "100",
            "UNITS": "unit",
            "TYPE": "numeric",
        },
    )

    append_row(
        path,
        {
            "DATE": "bad-date",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "12345",
            "DESCRIPTION": "Bad date observation",
            "VALUE": "100",
            "UNITS": "unit",
            "TYPE": "numeric",
        },
    )


def inject_medications_errors() -> None:
    path = DIRTY_BATCH / "medications.csv"

    append_row(
        path,
        {
            "START": "2020-01-01",
            "STOP": "",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "123456",
            "DESCRIPTION": "Injected fake medication",
        },
    )

    append_row(
        path,
        {
            "START": "2020-01-01",
            "STOP": "",
            "PATIENT": "FAKE_PATIENT_ID",
            "ENCOUNTER": "FAKE_ENCOUNTER_ID",
            "CODE": "123456",
            "DESCRIPTION": "",
        },
    )


def main() -> None:
    copy_clean_batch()

    inject_patients_errors()
    inject_encounters_errors()
    inject_conditions_errors()
    inject_observations_errors()
    inject_medications_errors()

    print("Dirty batch created successfully.")
    print(f"Output: {DIRTY_BATCH}")


if __name__ == "__main__":
    main()