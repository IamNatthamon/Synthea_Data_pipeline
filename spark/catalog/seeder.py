"""
Pre-populates catalog.datasets and catalog.columns from the postgres_loader column mappings.
Run once or re-run idempotently at any time.
"""
import logging

logger = logging.getLogger(__name__)

# Dataset definitions derived from postgres_loader column mappings
_DATASETS = [
    {
        "name": "patients",
        "description": "Synthea synthetic patient demographics and demographics data",
        "owner": "data-engineering",
        "classification": "CONFIDENTIAL",
        "sla_hours": 24,
        "columns": [
            ("id", "TEXT", True, False),
            ("birthdate", "DATE", False, False),
            ("deathdate", "DATE", True, False),
            ("ssn", "TEXT", True, True),
            ("first_name", "TEXT", True, False),
            ("last_name", "TEXT", True, False),
            ("gender", "TEXT", False, False),
            ("race", "TEXT", True, False),
            ("ethnicity", "TEXT", True, False),
            ("city", "TEXT", True, False),
            ("state", "TEXT", True, False),
            ("zip", "TEXT", True, False),
            ("lat", "DOUBLE PRECISION", True, False),
            ("lon", "DOUBLE PRECISION", True, False),
            ("healthcare_expenses", "NUMERIC", True, False),
            ("healthcare_coverage", "NUMERIC", True, False),
            ("batch_id", "TEXT", False, False),
        ],
    },
    {
        "name": "conditions",
        "description": "Patient conditions/diagnoses from Synthea",
        "owner": "data-engineering",
        "classification": "CONFIDENTIAL",
        "sla_hours": 24,
        "columns": [
            ("start_date", "DATE", False, False),
            ("stop_date", "DATE", True, False),
            ("patient_id", "TEXT", False, True),
            ("encounter_id", "TEXT", True, True),
            ("condition_code", "TEXT", False, False),
            ("condition_description", "TEXT", True, False),
            ("batch_id", "TEXT", False, False),
        ],
    },
    {
        "name": "encounters",
        "description": "Patient encounter/visit records from Synthea",
        "owner": "data-engineering",
        "classification": "CONFIDENTIAL",
        "sla_hours": 24,
        "columns": [
            ("encounter_id", "TEXT", False, False),
            ("start_date", "TIMESTAMPTZ", False, False),
            ("stop_date", "TIMESTAMPTZ", True, False),
            ("patient_id", "TEXT", False, True),
            ("encounter_class", "TEXT", True, False),
            ("encounter_code", "TEXT", True, False),
            ("total_claim_cost", "NUMERIC", True, False),
            ("batch_id", "TEXT", False, False),
        ],
    },
    {
        "name": "medications",
        "description": "Medication prescription records from Synthea",
        "owner": "data-engineering",
        "classification": "CONFIDENTIAL",
        "sla_hours": 24,
        "columns": [
            ("start_date", "DATE", False, False),
            ("stop_date", "DATE", True, False),
            ("patient_id", "TEXT", False, True),
            ("encounter_id", "TEXT", True, True),
            ("medication_code", "TEXT", False, False),
            ("medication_description", "TEXT", True, False),
            ("total_cost", "NUMERIC", True, False),
            ("batch_id", "TEXT", False, False),
        ],
    },
    {
        "name": "observations",
        "description": "Clinical observations and lab results from Synthea",
        "owner": "data-engineering",
        "classification": "CONFIDENTIAL",
        "sla_hours": 24,
        "columns": [
            ("observation_date", "DATE", False, False),
            ("patient_id", "TEXT", False, True),
            ("encounter_id", "TEXT", True, True),
            ("observation_code", "TEXT", False, False),
            ("observation_description", "TEXT", True, False),
            ("observation_value", "TEXT", True, False),
            ("units", "TEXT", True, False),
            ("batch_id", "TEXT", False, False),
        ],
    },
]

_GLOSSARY_TERMS = [
    ("Patient", "An individual receiving medical care, identified by a unique ID", "healthcare", ["subject", "enrollee"]),
    ("Encounter", "A healthcare visit or interaction between a patient and provider", "healthcare", ["visit", "episode"]),
    ("Condition", "A diagnosed medical condition or disease for a patient", "healthcare", ["diagnosis", "problem"]),
    ("Observation", "A clinical measurement or laboratory result recorded for a patient", "healthcare", ["lab result", "vital sign"]),
    ("Medication", "A drug prescribed to a patient during a care episode", "healthcare", ["prescription", "drug"]),
    ("Quarantine Rate", "Percentage of records rejected by the self-healing pipeline due to data quality issues", "platform", []),
    ("Health Score", "Composite score (DQ 60% + Drift 40%) measuring overall pipeline data quality", "platform", []),
    ("Batch", "A single ingestion run of Synthea CSV files through the self-healing pipeline", "platform", ["run", "ingestion"]),
    ("Incident", "A detected data quality failure that triggered the self-healing recovery lifecycle", "platform", []),
]


def seed() -> dict:
    """Seed catalog.datasets, catalog.columns, and catalog.glossary. Returns counts."""
    from spark.catalog.dataset_registry import register_dataset, register_column
    from spark.catalog.glossary import add_term

    datasets_created = 0
    columns_created = 0
    terms_created = 0

    for ds in _DATASETS:
        dataset_id = register_dataset(
            name=ds["name"],
            description=ds["description"],
            owner=ds["owner"],
            classification=ds["classification"],
            sla_hours=ds["sla_hours"],
        )
        datasets_created += 1
        for col_name, col_type, nullable, pii in ds["columns"]:
            register_column(dataset_id, col_name, col_type, pii_flag=pii, nullable=nullable)
            columns_created += 1

    for term, definition, domain, aliases in _GLOSSARY_TERMS:
        add_term(term, definition, domain, aliases)
        terms_created += 1

    logger.info(f"Catalog seeded: {datasets_created} datasets, {columns_created} columns, {terms_created} glossary terms")
    return {"datasets": datasets_created, "columns": columns_created, "terms": terms_created}


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    result = seed()
    print(f"Done: {result}")
