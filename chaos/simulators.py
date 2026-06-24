"""
Chaos simulators — inject controlled failures into Synthea CSV inputs.
All functions are atomic: write to a temp path then rename to prevent partial reads.
"""
import csv
import json
import os
import random
import shutil
import tempfile
from pathlib import Path

_AIRFLOW_HOME_DIR = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
_LOCAL_PROJECT_DIR = Path(__file__).parent.parent
# Prefer AIRFLOW_HOME-based path when it exists (inside Docker); fall back to project root for local runs
_DATA_DIR = (
    _AIRFLOW_HOME_DIR / "include" / "data" / "synthea"
    if (_AIRFLOW_HOME_DIR / "include").exists()
    else _LOCAL_PROJECT_DIR / "include" / "data" / "synthea"
)


def _input_path(batch_id: str, table: str) -> Path:
    return _DATA_DIR / "input" / batch_id / f"{table}.csv"


def _atomic_write_csv(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


def inject_schema_drift(batch_id: str, table: str = "patients") -> dict:
    """Rename GENDER → SEX to simulate schema drift."""
    src = _input_path(batch_id, table)
    if not src.exists():
        return {"status": "skipped", "reason": f"{src} not found"}

    with open(src, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
        if not rows:
            return {"status": "skipped", "reason": "empty file"}

    original_fields = list(rows[0].keys())
    if "GENDER" not in original_fields:
        return {"status": "skipped", "reason": "GENDER column not found"}

    new_fields = ["SEX" if c == "GENDER" else c for c in original_fields]
    new_rows = [{("SEX" if k == "GENDER" else k): v for k, v in r.items()} for r in rows]
    _atomic_write_csv(src, new_rows, new_fields)
    return {"status": "injected", "scenario": "schema_drift", "batch_id": batch_id, "column_renamed": "GENDER→SEX"}


def inject_null_explosion(batch_id: str, table: str = "patients", column: str = "BIRTHDATE", pct: float = 0.30) -> dict:
    """Set `pct` fraction of `column` values to empty string."""
    src = _input_path(batch_id, table)
    if not src.exists():
        return {"status": "skipped", "reason": f"{src} not found"}

    with open(src, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
        fieldnames = list(rows[0].keys()) if rows else []

    if column not in fieldnames:
        return {"status": "skipped", "reason": f"column {column} not found"}

    null_count = int(len(rows) * pct)
    indices = random.sample(range(len(rows)), min(null_count, len(rows)))
    for i in indices:
        rows[i][column] = ""

    _atomic_write_csv(src, rows, fieldnames)
    return {"status": "injected", "scenario": "null_explosion", "batch_id": batch_id, "column": column, "nulled": len(indices)}


def inject_duplicate_explosion(batch_id: str, table: str = "patients", pct: float = 0.20) -> dict:
    """Duplicate `pct` fraction of rows to simulate duplicate injection."""
    src = _input_path(batch_id, table)
    if not src.exists():
        return {"status": "skipped", "reason": f"{src} not found"}

    with open(src, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
        fieldnames = list(rows[0].keys()) if rows else []

    dup_count = int(len(rows) * pct)
    dupes = random.sample(rows, min(dup_count, len(rows)))
    new_rows = rows + dupes
    random.shuffle(new_rows)

    _atomic_write_csv(src, new_rows, fieldnames)
    return {"status": "injected", "scenario": "duplicate_explosion", "batch_id": batch_id, "duplicated": len(dupes)}


def inject_broken_lineage(hook, chaos_batch_id: str = "batch_chaos_001") -> dict:
    """Delete patients from synthea.patients that are referenced by conditions — breaks referential integrity."""
    if hook is None:
        return {"status": "skipped", "reason": "hook is required for broken_lineage"}
    rows = hook.get_records(
        "SELECT DISTINCT patient_id FROM synthea.conditions WHERE batch_id = %s LIMIT 10",
        parameters=(chaos_batch_id,),
    )
    if not rows:
        return {"status": "skipped", "reason": "no conditions for chaos_batch_id"}

    patient_ids = [r[0] for r in rows]
    placeholders = ",".join(["%s"] * len(patient_ids))
    hook.run(
        f"DELETE FROM synthea.patients WHERE id IN ({placeholders}) AND batch_id = %s",
        parameters=(*patient_ids, chaos_batch_id),
    )
    return {"status": "injected", "scenario": "broken_lineage", "batch_id": chaos_batch_id, "deleted_patients": len(patient_ids)}


def inject_pipeline_failure(batch_id: str) -> dict:
    """Write a corrupt batch summary JSON to simulate a failed pipeline write."""
    report_dir = _DATA_DIR / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    corrupt_path = report_dir / f"batch_summary_{batch_id}.json"
    corrupt_path.write_text("{invalid json: ,,}")
    return {"status": "injected", "scenario": "pipeline_failure", "batch_id": batch_id, "corrupt_file": str(corrupt_path)}
