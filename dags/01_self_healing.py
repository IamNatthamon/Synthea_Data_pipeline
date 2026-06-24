import json
import logging
import os
import html
import sys
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
from airflow.sdk import dag, task, get_current_context
from helpers.postgres_loader import (
    insert_conditions_to_postgres,
    insert_encounters_to_postgres,
    insert_medications_to_postgres,
    insert_observations_to_postgres,
    load_patients_to_postgres,
)


logger = logging.getLogger(__name__)


class Config:
    BASE_DIR = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))

    DATA_DIR = BASE_DIR / "include" / "data" / "synthea"
    INPUT_DIR = DATA_DIR / "input"
    REPAIRED_DIR = DATA_DIR / "repaired"
    QUARANTINE_DIR = DATA_DIR / "quarantine"
    REPORT_DIR = DATA_DIR / "reports"
    POSTGRES_CONN_ID = os.getenv("PIPELINE_POSTGRES_CONN_ID", "postgres_pipeline")

    DEFAULT_BATCH_ID = "batch_001"

    TABLES = {
        "patients": "patients.csv",
        "encounters": "encounters.csv",
        "conditions": "conditions.csv",
        "observations": "observations.csv",
        "medications": "medications.csv",
    }

    REQUIRED_COLUMNS = {
        "patients": ["Id", "BIRTHDATE", "GENDER"],
        "encounters": ["Id", "START", "PATIENT", "ENCOUNTERCLASS"],
        "conditions": ["START", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"],
        "observations": ["DATE", "PATIENT", "CODE", "DESCRIPTION"],
        "medications": ["START", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"],
    }

    DATE_COLUMNS = {
        "patients": ["BIRTHDATE"],
        "encounters": ["START", "STOP"],
        "conditions": ["START", "STOP"],
        "observations": ["DATE"],
        "medications": ["START", "STOP"],
    }

    QUARANTINE_COLUMNS = [
        "batch_id",
        "table_name",
        "source_file",
        "record_key",
        "error_type",
        "issue_detail",
        "severity",
        "action_taken",
        "raw_record_json",
    ]

    RELATIONSHIPS = {
        "encounters": [
            ("PATIENT", "patients", "Id"),
        ],
        "conditions": [
            ("PATIENT", "patients", "Id"),
            ("ENCOUNTER", "encounters", "Id"),
        ],
        "observations": [
            ("PATIENT", "patients", "Id"),
            ("ENCOUNTER", "encounters", "Id"),
        ],
        "medications": [
            ("PATIENT", "patients", "Id"),
            ("ENCOUNTER", "encounters", "Id"),
        ],
    }

    # -------------------------------------------------------------------------
    # Email notification settings
    # -------------------------------------------------------------------------
    # Current local setup:
    # - Airflow sends email to Mailpit for local testing.
    # - SMTP connection id: smtp_default
    # - SMTP host: mailpit
    # - SMTP port: 1025
    # - Inbox UI: http://localhost:8025
    #
    # Future Gmail setup:
    # - Keep DAG code the same.
    # - Change only Airflow SMTP connection/config outside this DAG.
    # - Do NOT hardcode Gmail password or App Password in this file.
    #
    # Gmail SMTP values:
    # - host: smtp.gmail.com
    # - port: 587
    # - TLS / STARTTLS: true
    # - SSL: false
    #
    # Gmail auth:
    # - Enable 2-Step Verification in Google Account.
    # - Create a Gmail App Password.
    # - Use Gmail address as SMTP login.
    # - Use App Password as SMTP password.
    #
    # Airflow connection target:
    # - conn_id should stay as smtp_default
    # - update smtp_default to point to Gmail instead of Mailpit
    #
    # Example future command:
    # docker compose exec airflow-apiserver airflow connections delete smtp_default
    #
    # docker compose exec airflow-apiserver airflow connections add smtp_default \
    #   --conn-type smtp \
    #   --conn-host smtp.gmail.com \
    #   --conn-login your_email@gmail.com \
    #   --conn-password "your_16_digit_app_password" \
    #   --conn-port 587 \
    #   --conn-extra '{"disable_ssl": true, "disable_tls": false, "from_email": "your_email@gmail.com"}'
    #
    # After switching to Gmail:
    # - PIPELINE_NOTIFICATION_EMAIL can be a real recipient email.
    # - PIPELINE_EMAIL_FROM should match the Gmail sender account.
    # - Test with one manual DAG run first.
    # -------------------------------------------------------------------------
    
    NOTIFICATION_EMAIL = os.getenv(
        "PIPELINE_NOTIFICATION_EMAIL",
        "your_email@example.com",
    )

    EMAIL_FROM = os.getenv(
        "PIPELINE_EMAIL_FROM",
        "airflow@self-healing.local",
    )

    SMTP_CONN_ID = os.getenv(
        "PIPELINE_SMTP_CONN_ID",
        "smtp_default",
    ) 

default_args = {
    "owner": "Natthamon",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=10),
}


def _make_batch_dirs(batch_id: str) -> dict:
    paths = {
        "input_dir": Config.INPUT_DIR / batch_id,
        "repaired_dir": Config.REPAIRED_DIR / batch_id,
        "quarantine_dir": Config.QUARANTINE_DIR / batch_id,
        "report_dir": Config.REPORT_DIR / batch_id,
    }

    for path in paths.values():
        path.mkdir(parents=True, exist_ok=True)
        logger.info(f"Ready: {path}")

    return {key: str(value) for key, value in paths.items()}


def _read_csv_metadata(table_name: str, file_path: Path) -> dict:
    if not file_path.exists():
        raise FileNotFoundError(f"{table_name}: input file not found: {file_path}")

    df = pd.read_csv(
        file_path,
        dtype=str,
        keep_default_na=False,
    )

    metadata = {
        "table_name": table_name,
        "source_file": str(file_path),
        "row_count": len(df),
        "column_count": len(df.columns),
        "columns": list(df.columns),
    }

    logger.info(
        f"Loaded {table_name}: "
        f"rows={metadata['row_count']}, "
        f"columns={metadata['columns']}"
    )

    return metadata

def _validate_schema(table_name: str, columns: list[str]) -> dict:
    required_columns = Config.REQUIRED_COLUMNS[table_name]

    missing_columns = [
        column
        for column in required_columns
        if column not in columns
    ]

    if missing_columns:
        status = "failed"
        logger.error(f"{table_name}: missing required columns: {missing_columns}")
    else:
        status = "passed"
        logger.info(f"{table_name}: schema check passed")

    return {
        "table_name": table_name,
        "status": status,
        "required_columns": required_columns,
        "missing_columns": missing_columns,
    }

def _is_blank(value: Any) -> bool:
    if pd.isna(value):
        return True

    text = str(value).strip()
    return text == "" or text.lower() in {"nan", "none", "null"}


def _normalize_record(table_name: str, record: dict) -> tuple[dict, bool]:
    cleaned = {}
    was_healed = False

    for key, value in record.items():
        if _is_blank(value):
            cleaned[key] = None
            if value != "":
                was_healed = True
        else:
            normalized = str(value).strip()
            cleaned[key] = normalized

            if normalized != value:
                was_healed = True

    if table_name == "patients" and cleaned.get("GENDER"):
        before = cleaned["GENDER"]
        cleaned["GENDER"] = before.upper()

        if cleaned["GENDER"] != before:
            was_healed = True

    return cleaned, was_healed


def _record_key(table_name: str, record: dict) -> str:
    if table_name in {"patients", "encounters"}:
        return str(record.get("Id"))

    key_parts = []

    for column in ["PATIENT", "ENCOUNTER", "CODE", "DATE", "START"]:
        if column in record and not _is_blank(record.get(column)):
            key_parts.append(str(record.get(column)))

    return "|".join(key_parts) if key_parts else "unknown"


def _make_quarantine_record(
    table_name: str,
    record: dict,
    batch_id: str,
    source_file: str,
    error_type: str,
    issue_detail: str,
    severity: str = "high",
) -> dict:
    return {
        "batch_id": batch_id,
        "table_name": table_name,
        "source_file": source_file,
        "record_key": _record_key(table_name, record),
        "error_type": error_type,
        "issue_detail": issue_detail,
        "severity": severity,
        "action_taken": "moved_to_quarantine",
        "raw_record_json": json.dumps(record, ensure_ascii=False, default=str),
    }


def _heal_record(
    table_name: str,
    record: dict,
    batch_id: str,
    source_file: str,
) -> dict:
    cleaned, was_healed = _normalize_record(table_name, record)

    for column in Config.REQUIRED_COLUMNS[table_name]:
        if _is_blank(cleaned.get(column)):
            return {
                "status": "quarantined",
                "record": cleaned,
                "issue": _make_quarantine_record(
                    table_name=table_name,
                    record=cleaned,
                    batch_id=batch_id,
                    source_file=source_file,
                    error_type="missing_required_field",
                    issue_detail=f"{column} is null",
                ),
            }

    for column in Config.DATE_COLUMNS.get(table_name, []):
        value = cleaned.get(column)

        if _is_blank(value):
            continue

        parsed = pd.to_datetime(value, errors="coerce")

        if pd.isna(parsed):
            return {
                "status": "quarantined",
                "record": cleaned,
                "issue": _make_quarantine_record(
                    table_name=table_name,
                    record=cleaned,
                    batch_id=batch_id,
                    source_file=source_file,
                    error_type="invalid_date",
                    issue_detail=f"{column} cannot be parsed",
                ),
            }

        cleaned[column] = parsed.strftime("%Y-%m-%d")

    if table_name == "patients":
        gender = cleaned.get("GENDER")

        if gender not in {"M", "F"}:
            return {
                "status": "quarantined",
                "record": cleaned,
                "issue": _make_quarantine_record(
                    table_name=table_name,
                    record=cleaned,
                    batch_id=batch_id,
                    source_file=source_file,
                    error_type="invalid_gender",
                    issue_detail=f"GENDER must be M or F, got {gender}",
                ),
            }

    status = "healed" if was_healed else "success"

    return {
        "status": status,
        "record": cleaned,
        "issue": None,
    }


def _heal_table(
    table_name: str,
    source_file: str,
    batch_id: str,
) -> dict:
    df = pd.read_csv(source_file, dtype=str, keep_default_na=False)

    clean_records = []
    quarantine_records = []

    success_rows = 0
    healed_rows = 0

    for record in df.to_dict(orient="records"):
        result = _heal_record(
            table_name=table_name,
            record=record,
            batch_id=batch_id,
            source_file=source_file,
        )

        if result["status"] == "quarantined":
            quarantine_records.append(result["issue"])
            continue

        clean_records.append(result["record"])

        if result["status"] == "healed":
            healed_rows += 1
        else:
            success_rows += 1

    clean_df = pd.DataFrame(clean_records)
    quarantine_df = pd.DataFrame(
        quarantine_records,
        columns=Config.QUARANTINE_COLUMNS,
    )

    return {
        "table_name": table_name,
        "clean_df": clean_df,
        "quarantine_df": quarantine_df,
        "metrics": {
            "total_rows": len(df),
            "success_rows": success_rows,
            "healed_rows": healed_rows,
            "quarantined_rows": len(quarantine_df),
        },
    }

def _load_repaired_tables(table_results: dict) -> dict[str, pd.DataFrame]:
    repaired_tables = {}

    for table_name, result in table_results.items():
        repaired_tables[table_name] = pd.read_csv(
            result["repaired_path"],
            dtype=str,
            keep_default_na=False,
        )

    return repaired_tables


def _get_reference_values(
    repaired_tables: dict[str, pd.DataFrame],
    ref_table: str,
    ref_column: str,
) -> set[str]:
    if ref_table not in repaired_tables:
        return set()

    df = repaired_tables[ref_table]

    if ref_column not in df.columns:
        return set()

    return set(
        value
        for value in df[ref_column].astype(str)
        if not _is_blank(value)
    )


def _find_orphan_records(
    table_name: str,
    df: pd.DataFrame,
    repaired_tables: dict[str, pd.DataFrame],
    batch_id: str,
    source_file: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    orphan_indexes = set()
    quarantine_records = []

    relationship_rules = Config.RELATIONSHIPS.get(table_name, [])

    for fk_column, ref_table, ref_column in relationship_rules:
        if fk_column not in df.columns:
            continue

        valid_refs = _get_reference_values(
            repaired_tables=repaired_tables,
            ref_table=ref_table,
            ref_column=ref_column,
        )

        for idx, row in df.iterrows():
            fk_value = row.get(fk_column)

            # observations.ENCOUNTER บาง record อาจว่างได้
            # ถ้าว่าง ให้ยังไม่ quarantine
            if _is_blank(fk_value):
                continue

            if str(fk_value) not in valid_refs:
                orphan_indexes.add(idx)

                quarantine_records.append(
                    _make_quarantine_record(
                        table_name=table_name,
                        record=row.to_dict(),
                        batch_id=batch_id,
                        source_file=source_file,
                        error_type="orphan_record",
                        issue_detail=(
                            f"{table_name}.{fk_column}={fk_value} "
                            f"not found in {ref_table}.{ref_column}"
                        ),
                        severity="high",
                    )
                )

    clean_df = df.drop(index=list(orphan_indexes))

    quarantine_df = pd.DataFrame(
        quarantine_records,
        columns=Config.QUARANTINE_COLUMNS,
    )

    return clean_df, quarantine_df

def _write_json(path: Path, data: dict) -> None:
    with open(path, "w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False, default=str)


def _decide_table_health(metrics: dict) -> str:
    total = metrics["total_rows"]
    quarantined = metrics["quarantined_rows"]
    healed = metrics["healed_rows"]

    if total == 0:
        return "CRITICAL"

    quarantine_rate = quarantined / total
    healing_rate = healed / total

    if quarantine_rate > 0.10:
        return "CRITICAL"

    if quarantine_rate > 0 or healing_rate > 0.50:
        return "WARNING"

    return "HEALTHY"

def _format_percent(numerator: int, denominator: int) -> str:
    if denominator == 0:
        return "0.0000%"

    return f"{(numerator / denominator) * 100:.4f}%"


def _build_notification_message(summary: dict, summary_path: str) -> dict:
    status = summary["batch_health_status"]
    batch_id = summary["batch_id"]

    totals = summary["totals"]
    total_rows = totals["total_rows"]

    success_rate = _format_percent(totals["success_rows"], total_rows)
    healing_rate = _format_percent(totals["healed_rows"], total_rows)
    quarantine_rate = _format_percent(totals["quarantined_rows"], total_rows)

    subject = f"[{status}] Self-Healing Synthea Pipeline - {batch_id}"

    body = f"""
Self-Healing Synthea Pipeline completed.

Batch ID: {batch_id}
Health Status: {status}

Totals
- Total rows: {totals["total_rows"]}
- Success rows: {totals["success_rows"]}
- Healed rows: {totals["healed_rows"]}
- Quarantined rows: {totals["quarantined_rows"]}

Rates
- Success rate: {success_rate}
- Healing rate: {healing_rate}
- Quarantine rate: {quarantine_rate}

Summary file:
{summary_path}
""".strip()

    return {
        "to": Config.NOTIFICATION_EMAIL,
        "subject": subject,
        "body": body,
    }

def _send_smtp_message(
    to: str,
    subject: str,
    body: str,
    files: list[str] | None = None,
) -> None:
    html_content = f"""
    <pre style="font-family: monospace;">
    {html.escape(body)}
    </pre>
    """

    with SmtpHook(smtp_conn_id=Config.SMTP_CONN_ID) as smtp_hook:
        smtp_hook.send_email_smtp(
            to=to,
            subject=subject,
            html_content=html_content,
            from_email=Config.EMAIL_FROM,
            files=files or [],
        )

def _send_failure_notification(context: dict) -> None:
    try:
        dag_run = context.get("dag_run")
        task_instance = context.get("task_instance")
        exception = context.get("exception")

        dag_id = getattr(dag_run, "dag_id", "unknown_dag")
        run_id = getattr(dag_run, "run_id", "unknown_run")

        task_id = getattr(task_instance, "task_id", "unknown_task")
        log_url = getattr(task_instance, "log_url", "log_url_not_available")

        subject = f"[FAILED] Self-Healing Synthea Pipeline - {run_id}"

        body = f"""
Self-Healing Synthea Pipeline failed.

DAG ID: {dag_id}
Run ID: {run_id}
Failed task: {task_id}

Error:
{exception}

Task log:
{log_url}
""".strip()

        _send_smtp_message(
            to=Config.NOTIFICATION_EMAIL,
            subject=subject,
            body=body,
        )

        logger.info("Failure notification sent.")

    except Exception as error:
        logger.error(f"Failed to send failure notification: {error}")

def _ensure_pipeline_metadata_tables(hook: PostgresHook) -> None:
    hook.run("""
        CREATE SCHEMA IF NOT EXISTS pipeline;

        CREATE TABLE IF NOT EXISTS pipeline.runs (
            id BIGSERIAL PRIMARY KEY,

            batch_id TEXT NOT NULL,
            dag_id TEXT NOT NULL,
            dag_run_id TEXT NOT NULL,

            status TEXT NOT NULL,
            total_tables INTEGER NOT NULL DEFAULT 0,

            total_rows BIGINT NOT NULL DEFAULT 0,
            success_rows BIGINT NOT NULL DEFAULT 0,
            healed_rows BIGINT NOT NULL DEFAULT 0,
            quarantined_rows BIGINT NOT NULL DEFAULT 0,

            success_rate NUMERIC(10, 6),
            healing_rate NUMERIC(10, 6),
            quarantine_rate NUMERIC(10, 6),

            summary_path TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS pipeline.quality (
            id BIGSERIAL PRIMARY KEY,

            batch_id TEXT NOT NULL,
            dag_run_id TEXT NOT NULL,
            table_name TEXT NOT NULL,

            status TEXT NOT NULL,

            total_rows BIGINT NOT NULL DEFAULT 0,
            success_rows BIGINT NOT NULL DEFAULT 0,
            healed_rows BIGINT NOT NULL DEFAULT 0,
            quarantined_rows BIGINT NOT NULL DEFAULT 0,

            success_rate NUMERIC(10, 6),
            healing_rate NUMERIC(10, 6),
            quarantine_rate NUMERIC(10, 6),

            report_path TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    """)


@dag(
    dag_id="self_healing_synthea_basic",
    default_args=default_args,
    description="self-healing pipeline for Synthea CSV files",
    schedule=None,
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["synthea", "self-healing", "phase-1"],
    on_failure_callback=_send_failure_notification,
)
def self_healing_synthea_basic():

    @task
    def prepare_batch() -> dict:
        context = get_current_context()
        dag_run = context["dag_run"]

        batch_id = (
            dag_run.conf.get("batch_id", Config.DEFAULT_BATCH_ID)
            if dag_run.conf
            else Config.DEFAULT_BATCH_ID
        )

        paths = _make_batch_dirs(batch_id)

        batch = {
            "batch_id": batch_id,
            "dag_run_id": dag_run.run_id,
            **paths,
        }

        logger.info(f"Prepared batch: {batch}")
        return batch

    @task
    def load_tables(batch: dict) -> dict:
        tables = {}

        for table_name, file_name in Config.TABLES.items():
            file_path = Path(batch["input_dir"]) / file_name
            table_metadata = _read_csv_metadata(table_name, file_path)

            tables[table_name] = table_metadata

        result = {
            **batch,
            "tables": tables,
        }

        logger.info(f"Loaded all table metadata: {result}")
        return result
    
    @task
    def validate_schema(load_result: dict) -> dict:
        schema_results = {}

        for table_name, table_meta in load_result["tables"].items():
            result = _validate_schema(
                table_name=table_name,
                columns=table_meta["columns"],
            )

            schema_results[table_name] = result

        failed_tables = [
            table_name
            for table_name, result in schema_results.items()
            if result["status"] == "failed"
        ]

        if failed_tables:
            raise ValueError(f"Schema validation failed for tables: {failed_tables}")

        logger.info(f"Schema validation passed for all tables: {list(schema_results)}")

        return {
            **load_result,
            "schema_results": schema_results,
        }
    
    @task
    def diagnose_and_heal_tables(validated: dict) -> dict:
        batch_id = validated["batch_id"]
        repaired_dir = Path(validated["repaired_dir"])
        quarantine_dir = Path(validated["quarantine_dir"])

        table_results = {}

        for table_name, table_meta in validated["tables"].items():
            source_file = table_meta["source_file"]

            result = _heal_table(
                table_name=table_name,
                source_file=source_file,
                batch_id=batch_id,
            )

            repaired_path = repaired_dir / f"{table_name}_repaired.csv"
            quarantine_path = quarantine_dir / f"{table_name}_bad_records.csv"

            result["clean_df"].to_csv(repaired_path, index=False)
            result["quarantine_df"].to_csv(quarantine_path, index=False)

            metrics = result["metrics"]

            logger.info(
                f"{table_name}: "
                f"total={metrics['total_rows']}, "
                f"success={metrics['success_rows']}, "
                f"healed={metrics['healed_rows']}, "
                f"quarantined={metrics['quarantined_rows']}"
            )

            table_results[table_name] = {
                "table_name": table_name,
                "source_file": source_file,
                "repaired_path": str(repaired_path),
                "quarantine_path": str(quarantine_path),
                "metrics": metrics,
            }

        return {
            **validated,
            "table_results": table_results,
        }
    
    @task
    def check_relationships(healed_result: dict) -> dict:
        batch_id = healed_result["batch_id"]
        table_results = healed_result["table_results"]

        repaired_tables = _load_repaired_tables(table_results)

        for table_name in Config.RELATIONSHIPS:
            result = table_results[table_name]

            repaired_path = Path(result["repaired_path"])
            quarantine_path = Path(result["quarantine_path"])

            current_clean_df = pd.read_csv(
                repaired_path,
                dtype=str,
                keep_default_na=False,
            )

            clean_df, relationship_quarantine_df = _find_orphan_records(
                table_name=table_name,
                df=current_clean_df,
                repaired_tables=repaired_tables,
                batch_id=batch_id,
                source_file=result["source_file"],
            )

            if relationship_quarantine_df.empty:
                logger.info(f"{table_name}: relationship check passed")
                result["metrics"]["relationship_quarantined_rows"] = 0
                continue

            old_quarantine_df = pd.read_csv(
                quarantine_path,
                dtype=str,
                keep_default_na=False,
            )

            combined_quarantine_df = pd.concat(
                [old_quarantine_df, relationship_quarantine_df],
                ignore_index=True,
            )

            clean_df.to_csv(repaired_path, index=False)
            combined_quarantine_df.to_csv(quarantine_path, index=False)

            relationship_count = len(relationship_quarantine_df)

            result["metrics"]["relationship_quarantined_rows"] = relationship_count
            result["metrics"]["quarantined_rows"] += relationship_count
            result["metrics"]["success_rows"] -= relationship_count

            logger.info(
                f"{table_name}: relationship check quarantined "
                f"{relationship_count} orphan records"
            )

        return healed_result
    
    @task
    def write_quality_reports(checked_result: dict) -> dict:
        report_dir = Path(checked_result["report_dir"])
        table_results = checked_result["table_results"]

        table_reports = {}

        for table_name, result in table_results.items():
            metrics = result["metrics"]
            health_status = _decide_table_health(metrics)

            report = {
                "batch_id": checked_result["batch_id"],
                "dag_run_id": checked_result["dag_run_id"],
                "table_name": table_name,
                "source_file": result["source_file"],
                "outputs": {
                    "repaired_path": result["repaired_path"],
                    "quarantine_path": result["quarantine_path"],
                },
                "metrics": {
                    **metrics,
                    "success_rate": round(
                        metrics["success_rows"] / max(metrics["total_rows"], 1),
                        4,
                    ),
                    "healing_rate": round(
                        metrics["healed_rows"] / max(metrics["total_rows"], 1),
                        4,
                    ),
                    "quarantine_rate": round(
                        metrics["quarantined_rows"] / max(metrics["total_rows"], 1),
                        4,
                    ),
                },
                "health_status": health_status,
            }

            report_path = report_dir / f"{table_name}_quality_report.json"
            _write_json(report_path, report)

            table_reports[table_name] = {
                "report_path": str(report_path),
                "health_status": health_status,
                "metrics": report["metrics"],
            }

            logger.info(f"{table_name}: quality report written to {report_path}")

        return {
            **checked_result,
            "table_reports": table_reports,
        }
    
    @task
    def write_batch_health_summary(report_result: dict) -> dict:
        report_dir = Path(report_result["report_dir"])
        table_reports = report_result["table_reports"]

        total_rows = 0
        success_rows = 0
        healed_rows = 0
        quarantined_rows = 0
        critical_tables = 0
        warning_tables = 0

        for table_report in table_reports.values():
            metrics = table_report["metrics"]

            total_rows += metrics["total_rows"]
            success_rows += metrics["success_rows"]
            healed_rows += metrics["healed_rows"]
            quarantined_rows += metrics["quarantined_rows"]

            if table_report["health_status"] == "CRITICAL":
                critical_tables += 1

            if table_report["health_status"] == "WARNING":
                warning_tables += 1

        if critical_tables > 0:
            batch_status = "CRITICAL"
        elif warning_tables > 0:
            batch_status = "WARNING"
        else:
            batch_status = "HEALTHY"

        summary = {
            "pipeline": "self_healing_synthea_basic",
            "batch_id": report_result["batch_id"],
            "dag_run_id": report_result["dag_run_id"],
            "total_tables": len(table_reports),
            "totals": {
                "total_rows": total_rows,
                "success_rows": success_rows,
                "healed_rows": healed_rows,
                "quarantined_rows": quarantined_rows,
            },
            "rates": {
                "success_rate": round(success_rows / max(total_rows, 1), 4),
                "healing_rate": round(healed_rows / max(total_rows, 1), 4),
                "quarantine_rate": round(quarantined_rows / max(total_rows, 1), 4),
            },
            "table_health": {
                table_name: {
                    "health_status": table_report["health_status"],
                    "report_path": table_report["report_path"],
                }
                for table_name, table_report in table_reports.items()
            },
            "batch_health_status": batch_status,
        }

        summary_path = report_dir / "batch_health_summary.json"
        _write_json(summary_path, summary)

        logger.info(f"Batch health summary written to {summary_path}")
        logger.info(f"Batch health status: {batch_status}")

        return {
            "batch_id": report_result["batch_id"],
            "summary_path": str(summary_path),
            "batch_health_status": batch_status,
        }
    
    @task
    def final_output_check(report_result: dict, summary_result: dict) -> dict:
        missing_outputs = []

        table_results = report_result["table_results"]
        table_reports = report_result["table_reports"]

        for table_name, result in table_results.items():
            repaired_path = Path(result["repaired_path"])
            quarantine_path = Path(result["quarantine_path"])

            if not repaired_path.exists():
                missing_outputs.append(str(repaired_path))

            if not quarantine_path.exists():
                missing_outputs.append(str(quarantine_path))

            report_path = Path(table_reports[table_name]["report_path"])

            if not report_path.exists():
                missing_outputs.append(str(report_path))

        summary_path = Path(summary_result["summary_path"])

        if not summary_path.exists():
            missing_outputs.append(str(summary_path))

        if missing_outputs:
            raise FileNotFoundError(
                "Missing output files: "
                + ", ".join(missing_outputs)
            )

        logger.info("Final output check passed.")
        logger.info(f"Checked {len(table_results)} repaired/quarantine/report groups.")
        logger.info(f"Batch summary exists: {summary_path}")

        return {
            "batch_id": report_result["batch_id"],
            "checked_tables": list(table_results.keys()),
            "summary_path": str(summary_path),
            "status": "passed",
        }
    
    @task
    def send_email_notification(summary_result: dict) -> dict:
        summary_path = Path(summary_result["summary_path"])

        with open(summary_path, "r", encoding="utf-8") as file:
            summary = json.load(file)

        message = _build_notification_message(
            summary=summary,
            summary_path=str(summary_path),
        )

        _send_smtp_message(
            to=message["to"],
            subject=message["subject"],
            body=message["body"],
            files=[str(summary_path)],
        )

        logger.info("Email notification sent.")
        logger.info(f"To: {message['to']}")
        logger.info(f"Subject: {message['subject']}")

        return {
            "batch_id": summary["batch_id"],
            "notification_status": "sent",
            "to": message["to"],
            "subject": message["subject"],
        }

    @task
    def test_db_conn() -> dict:
        hook = PostgresHook(postgres_conn_id=Config.POSTGRES_CONN_ID)

        result = hook.get_first("""
            SELECT current_database(), current_user;
        """)

        logger.info(f"Postgres connection test: {result}")

        return {
            "database": result[0],
            "user": result[1],
        }
    
    @task
    def write_metadata_to_postgres(report_result: dict, summary_result: dict) -> dict:
        hook = PostgresHook(postgres_conn_id=Config.POSTGRES_CONN_ID)

        _ensure_pipeline_metadata_tables(hook)

        summary_path = Path(summary_result["summary_path"])

        with open(summary_path, "r", encoding="utf-8") as file:
            summary = json.load(file)

        batch_id = summary["batch_id"]
        dag_run_id = summary["dag_run_id"]
        dag_id = summary["pipeline"]
        status = summary["batch_health_status"]

        totals = summary["totals"]
        rates = summary["rates"]

        
        hook.run(
            """
            DELETE FROM pipeline.quality 
            WHERE dag_run_id = %s;
            """,
            parameters=(dag_run_id,),
        )

        hook.run(
            """
            DELETE FROM pipeline.quarantine
            WHERE dag_run_id = %s;
            """,
            parameters=(dag_run_id,),
        )

        hook.run(
            """
            DELETE FROM pipeline.runs
            WHERE dag_run_id = %s;
            """,
            parameters=(dag_run_id,),
        )

        hook.run(
            """
            INSERT INTO pipeline.runs (
                batch_id,
                dag_id,
                dag_run_id,
                status,
                total_tables,
                total_rows,
                success_rows,
                healed_rows,
                quarantined_rows,
                success_rate,
                healing_rate,
                quarantine_rate,
                summary_path
            )
            VALUES (
                %s, %s, %s, %s,
                %s,
                %s, %s, %s, %s,
                %s, %s, %s,
                %s
            );
            """,
            parameters=(
                batch_id,
                dag_id,
                dag_run_id,
                status,
                summary["total_tables"],
                totals["total_rows"],
                totals["success_rows"],
                totals["healed_rows"],
                totals["quarantined_rows"],
                rates["success_rate"],
                rates["healing_rate"],
                rates["quarantine_rate"],
                str(summary_path),
            ),
        )

        inserted_quality_rows = 0

        for table_name, table_report in report_result["table_reports"].items():
            metrics = table_report["metrics"]

            hook.run(
                """
                INSERT INTO pipeline.quality (
                    batch_id,
                    dag_run_id,
                    table_name,
                    status,
                    total_rows,
                    success_rows,
                    healed_rows,
                    quarantined_rows,
                    success_rate,
                    healing_rate,
                    quarantine_rate,
                    report_path
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s,
                    %s
                );
                """,
                parameters=(
                    batch_id,
                    dag_run_id,
                    table_name,
                    table_report["health_status"],
                    metrics["total_rows"],
                    metrics["success_rows"],
                    metrics["healed_rows"],
                    metrics["quarantined_rows"],
                    metrics["success_rate"],
                    metrics["healing_rate"],
                    metrics["quarantine_rate"],
                    table_report["report_path"],
                ),
            )

            inserted_quality_rows += 1
        
        inserted_quarantine_rows = 0
        rows_to_insert = []
        

        for table_name, result in report_result["table_results"].items():

            quarantine_path = result["quarantine_path"]

            quarantine_df = pd.read_csv(
                quarantine_path,
                dtype=str,
                keep_default_na=False,
            )

            logger.info(
                f"{table_name}: quarantine rows={len(quarantine_df)}"
            )

            for _, row in quarantine_df.iterrows():

                rows_to_insert.append(
                    (
                        row["batch_id"],
                        dag_run_id,
                        row["table_name"],
                        row["record_key"],
                        row["error_type"],
                        row["issue_detail"],
                        row["severity"],
                        row["action_taken"],
                        row["raw_record_json"],
                        row["source_file"],
                    )
                )

                inserted_quarantine_rows += 1

        logger.info(
            f"Rows prepared for quarantine insert: "
            f"{len(rows_to_insert)}"
        )

        logger.info(
            f"Quarantine rows ready for insert: "
            f"{inserted_quarantine_rows}"
        )

        for row_data in rows_to_insert:

            hook.run(
                """
                INSERT INTO pipeline.quarantine (
                    batch_id,
                    dag_run_id,
                    table_name,
                    record_key,
                    error_type,
                    issue_detail,
                    severity,
                    action_taken,
                    raw_record,
                    source_file
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s::jsonb, %s
                );
                """,
                parameters=row_data,
            )

        logger.info(
            f"Metadata written to PostgreSQL: "
            f"runs=1, quality={inserted_quality_rows}"
        )

        return {
            "batch_id": batch_id,
            "dag_run_id": dag_run_id,
            "run_rows_inserted": 1,
            "quality_rows_inserted": inserted_quality_rows,
            "status": "written",
        }
    
    @task(execution_timeout=timedelta(minutes=5))
    def run_self_healing(metadata_result: dict) -> dict:
        from spark.healing.orchestrator import trigger_self_healing
        hook = PostgresHook(postgres_conn_id=Config.POSTGRES_CONN_ID)
        return trigger_self_healing(
            batch_id=metadata_result["batch_id"],
            dag_run_id=metadata_result["dag_run_id"],
            hook=hook,
        )

    @task.sensor(poke_interval=60, timeout=3600, execution_timeout=None)
    def wait_for_approval(healing_result: dict) -> bool:
        """
        Only activates when there are pending CRITICAL action approvals.
        Polls pipeline.ai_suggestions for approved status.
        """
        pending = healing_result.get("pending_approvals", 0)
        if pending == 0:
            return True  # No approvals needed — pass through immediately

        hook = PostgresHook(postgres_conn_id=Config.POSTGRES_CONN_ID)
        rows = hook.get_records("""
            SELECT COUNT(*) FROM pipeline.ai_suggestions
            WHERE suggestion_type = 'recovery_action'
              AND status = 'pending'
              AND created_at >= NOW() - INTERVAL '2 hours'
        """)
        still_pending = (rows[0][0] if rows else 0)
        if still_pending > 0:
            logger.info(f"Waiting for {still_pending} action approval(s)...")
            return False
        logger.info("All recovery action approvals resolved — proceeding")
        return True

    @task
    def test_patients_loader(batch_info: dict):

        patients_csv = (
            Path(batch_info["repaired_dir"])
            / "patients_repaired.csv"
        )

        result = load_patients_to_postgres(
            csv_path=str(patients_csv),
            batch_id=batch_info["batch_id"],
            postgres_conn_id=Config.POSTGRES_CONN_ID,
        )

        logger.info(result)

        return result
    
    @task
    def load_conditions_to_postgres(batch_info: dict):

        conditions_csv = (
            Path(batch_info["repaired_dir"])
            / "conditions_repaired.csv"
        )

        result = insert_conditions_to_postgres(
            csv_path=str(conditions_csv),
            batch_id=batch_info["batch_id"],
            postgres_conn_id=Config.POSTGRES_CONN_ID,
        )

        logger.info(result)

        return result
    
    @task
    def load_encounters_to_postgres(batch_info: dict):

        encounters_csv = (
            Path(batch_info["repaired_dir"])
            / "encounters_repaired.csv"
        )

        result = insert_encounters_to_postgres(
            csv_path=str(encounters_csv),
            batch_id=batch_info["batch_id"],
            postgres_conn_id=Config.POSTGRES_CONN_ID,
        )

        logger.info(result)

        return result

    @task
    def load_medications_to_postgres(batch_info: dict):

        medications_csv = (
            Path(batch_info["repaired_dir"])
            / "medications_repaired.csv"
        )

        result = insert_medications_to_postgres(
            csv_path=str(medications_csv),
            batch_id=batch_info["batch_id"],
            postgres_conn_id=Config.POSTGRES_CONN_ID,
        )

        logger.info(result)

        return result
    
    @task
    def load_observations_to_postgres(batch_info: dict):

        observations_csv = (
            Path(batch_info["repaired_dir"])
            / "observations_repaired.csv"
        )

        result = insert_observations_to_postgres(
            csv_path=str(observations_csv),
            batch_id=batch_info["batch_id"],
            postgres_conn_id=Config.POSTGRES_CONN_ID,
        )

        logger.info(result)

        return result
    
    batch = prepare_batch()
    loaded = load_tables(batch)
    validated = validate_schema(loaded)
    healed = diagnose_and_heal_tables(validated)
    checked = check_relationships(healed)
    reports = write_quality_reports(checked)
    summary = write_batch_health_summary(reports)
    final_check = final_output_check(reports, summary)
    db_test = test_db_conn()


    metadata = write_metadata_to_postgres(reports, summary)
    healing = run_self_healing(metadata)
    approval = wait_for_approval(healing)
    loader_test = test_patients_loader(checked)
    conditions_loader = load_conditions_to_postgres(checked)
    encounters_loader = load_encounters_to_postgres(checked)
    medications_loader = load_medications_to_postgres(checked)
    observations_loader = load_observations_to_postgres(checked)
    notification = send_email_notification(summary)

    final_check >> db_test >> metadata >> healing >> approval >> loader_test >> conditions_loader >> encounters_loader >> medications_loader >> observations_loader >> notification
  


self_healing_synthea_basic()