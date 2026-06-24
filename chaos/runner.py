"""
Chaos runner — orchestrates scenario injection, DAG triggering, and TTD/TTR measurement.
Uses Apache Airflow 3.x REST API (/api/v2/) with Basic auth.
Requires AIRFLOW__API__AUTH_BACKENDS to include airflow.api.auth.backend.basic_auth (set in docker-compose.yaml).
"""
import os
import time
from datetime import datetime, timezone

import psycopg2
import requests

# Airflow 3.x: service is named airflow-apiserver (not airflow-webserver)
_AIRFLOW_URL = os.getenv("AIRFLOW_WEBSERVER_URL", "http://airflow-apiserver:8080")
_AIRFLOW_AUTH = (
    os.getenv("AIRFLOW_API_USER", "admin"),
    os.getenv("AIRFLOW_API_PASS", "admin"),
)
_PIPELINE_DAG_ID = "self_healing_synthea_basic"

_WRITE_DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}

_SCENARIO_MAP = {
    "schema_drift": "chaos.simulators.inject_schema_drift",
    "null_explosion": "chaos.simulators.inject_null_explosion",
    "duplicate_explosion": "chaos.simulators.inject_duplicate_explosion",
    "broken_lineage": "chaos.simulators.inject_broken_lineage",
    "pipeline_failure": "chaos.simulators.inject_pipeline_failure",
}


def _conn():
    return psycopg2.connect(**_WRITE_DB_CONFIG)


def _ensure_table():
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS pipeline.chaos_results (
                    id           BIGSERIAL PRIMARY KEY,
                    scenario     TEXT NOT NULL,
                    batch_id     TEXT NOT NULL,
                    injected_at  TIMESTAMPTZ NOT NULL,
                    detected_at  TIMESTAMPTZ,
                    recovered_at TIMESTAMPTZ,
                    ttd_seconds  INTEGER,
                    ttr_seconds  INTEGER,
                    outcome      TEXT CHECK (outcome IN ('RECOVERED','PARTIAL','FAILED','PENDING')),
                    notes        TEXT,
                    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        conn.commit()
    finally:
        conn.close()


def _insert_chaos_run(scenario: str, batch_id: str, injected_at: datetime) -> int:
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pipeline.chaos_results (scenario, batch_id, injected_at, outcome)
                VALUES (%s, %s, %s, 'PENDING') RETURNING id
            """, (scenario, batch_id, injected_at))
            rid = cur.fetchone()[0]
        conn.commit()
        return rid
    finally:
        conn.close()


run_id_injected_at: dict[int, datetime] = {}


def _update_chaos_run(run_id: int, detected_at: datetime | None, recovered_at: datetime | None,
                      outcome: str, notes: str) -> None:
    injected_at = run_id_injected_at.get(run_id)
    ttd = int((detected_at - injected_at).total_seconds()) if detected_at and injected_at else None
    ttr = int((recovered_at - detected_at).total_seconds()) if recovered_at and detected_at else None
    conn = _conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE pipeline.chaos_results
                SET detected_at=%s, recovered_at=%s, ttd_seconds=%s, ttr_seconds=%s, outcome=%s, notes=%s
                WHERE id=%s
            """, (detected_at, recovered_at, ttd, ttr, outcome, notes, run_id))
        conn.commit()
    finally:
        conn.close()


def _trigger_dag(batch_id: str) -> str | None:
    """Unpause the DAG (Airflow 3.x: DAGs are paused on creation) then trigger a run."""
    try:
        # Airflow 3.x REST API — PATCH /api/v2/dags/{id} to unpause
        requests.patch(
            f"{_AIRFLOW_URL}/api/v2/dags/{_PIPELINE_DAG_ID}",
            json={"is_paused": False},
            auth=_AIRFLOW_AUTH,
            timeout=10,
        )
        resp = requests.post(
            f"{_AIRFLOW_URL}/api/v2/dags/{_PIPELINE_DAG_ID}/dagRuns",
            json={"conf": {"batch_id": batch_id}},
            auth=_AIRFLOW_AUTH,
            timeout=10,
        )
        if resp.ok:
            return resp.json().get("dag_run_id")
        print(f"[chaos] DAG trigger HTTP {resp.status_code}: {resp.text[:200]}")
    except requests.RequestException as exc:
        print(f"[chaos] DAG trigger failed: {exc}")
    return None


def _poll_incident(batch_id: str, since: datetime, timeout: int = 300) -> tuple[datetime | None, str | None]:
    """Poll pipeline.incidents for a new row. Returns (detected_at, outcome)."""
    conn = _conn()
    deadline = time.time() + timeout
    try:
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT created_at, outcome FROM pipeline.incidents
                    WHERE batch_id = %s AND created_at >= %s
                    ORDER BY created_at LIMIT 1
                """, (batch_id, since))
                row = cur.fetchone()
            if row:
                return row[0], row[1]
            time.sleep(15)
    finally:
        conn.close()
    return None, None


def _poll_resolution(batch_id: str, timeout: int = 300) -> tuple[datetime | None, str]:
    """Poll pipeline.incidents for resolved outcome."""
    conn = _conn()
    deadline = time.time() + timeout
    try:
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT resolved_at, outcome FROM pipeline.incidents
                    WHERE batch_id = %s AND outcome != 'PENDING'
                    ORDER BY created_at LIMIT 1
                """, (batch_id,))
                row = cur.fetchone()
            if row:
                return row[0], row[1]
            time.sleep(15)
    finally:
        conn.close()
    return None, "FAILED"


def run_scenario(scenario_name: str, batch_id: str, hook=None, trigger_dag: bool = True) -> dict:
    """
    Run a chaos scenario end-to-end:
    1. Inject failure
    2. Optionally trigger DAG
    3. Poll for incident detection (TTD)
    4. Poll for incident resolution (TTR)
    5. Record results in pipeline.chaos_results
    """
    _ensure_table()
    injected_at = datetime.now(timezone.utc)

    # Insert run placeholder
    run_id = _insert_chaos_run(scenario_name, batch_id, injected_at)
    run_id_injected_at[run_id] = injected_at

    # Inject
    from chaos import simulators
    fn_map = {
        "schema_drift": lambda: simulators.inject_schema_drift(batch_id),
        "null_explosion": lambda: simulators.inject_null_explosion(batch_id),
        "duplicate_explosion": lambda: simulators.inject_duplicate_explosion(batch_id),
        "broken_lineage": lambda: simulators.inject_broken_lineage(hook) if hook else {"status": "skipped", "reason": "no hook"},
        "pipeline_failure": lambda: simulators.inject_pipeline_failure(batch_id),
    }

    if scenario_name not in fn_map:
        return {"status": "error", "reason": f"Unknown scenario: {scenario_name}"}

    injection_result = fn_map[scenario_name]()
    print(f"[chaos] Injected {scenario_name}: {injection_result}")

    if not trigger_dag:
        return {"run_id": run_id, "injection": injection_result, "status": "injected_no_trigger"}

    dag_run_id = _trigger_dag(batch_id)
    print(f"[chaos] Triggered DAG run: {dag_run_id}")

    # Poll TTD
    detected_at, _ = _poll_incident(batch_id, injected_at, timeout=120)
    if not detected_at:
        _update_chaos_run(run_id, None, None, "FAILED", "Incident not detected within 120s")
        return {"run_id": run_id, "scenario": scenario_name, "outcome": "FAILED", "ttd_seconds": None, "ttr_seconds": None}

    ttd = int((detected_at - injected_at).total_seconds())
    print(f"[chaos] Detected in {ttd}s")

    # Poll TTR
    recovered_at, final_outcome = _poll_resolution(batch_id, timeout=300)
    ttr = int((recovered_at - detected_at).total_seconds()) if recovered_at and detected_at else None
    chaos_outcome = "RECOVERED" if final_outcome == "SUCCESS" else ("PARTIAL" if final_outcome == "PARTIAL" else "FAILED")
    notes = f"dag_run_id={dag_run_id}; injection={injection_result.get('status')}"

    _update_chaos_run(run_id, detected_at, recovered_at, chaos_outcome, notes)
    return {
        "run_id": run_id,
        "scenario": scenario_name,
        "batch_id": batch_id,
        "outcome": chaos_outcome,
        "ttd_seconds": ttd,
        "ttr_seconds": ttr,
    }
