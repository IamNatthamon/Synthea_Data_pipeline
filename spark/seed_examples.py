import os

import psycopg2

from spark.ai.embedding_client import get_embedding


WRITE_DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
}


# Question-SQL pairs — Population Analytics เท่านั้น
# ทุก SQL ต้อง: ไม่มี patient_id/full_name, ไม่มี SELECT *,
# table ต้องอยู่ใน AGGREGATE_ONLY_TABLES (sql_validator.py)
EXAMPLES = [
    {
        "question": "condition ที่พบบ่อยที่สุดคืออะไร",
        "sql": (
            "SELECT condition_description, patient_count "
            "FROM marts.condition_summary "
            "ORDER BY patient_count DESC LIMIT 5"
        ),
    },
    {
        "question": "มีผู้ป่วยกี่คนในระบบ",
        "sql": (
            "SELECT SUM(patient_count) AS total_patients "
            "FROM marts.patient_demographic_summary"
        ),
    },
    {
        "question": "อายุเฉลี่ยของผู้ป่วยเท่าไร",
        "sql": (
            "SELECT age_group, SUM(patient_count) AS total "
            "FROM marts.patient_demographic_summary "
            "GROUP BY age_group ORDER BY total DESC"
        ),
    },
    {
        "question": "ผู้ป่วยเพศชายกับเพศหญิงมีกี่คน",
        "sql": (
            "SELECT gender, SUM(patient_count) AS total "
            "FROM marts.patient_demographic_summary "
            "GROUP BY gender"
        ),
    },
    {
        "question": "ค่าใช้จ่ายรวมของทั้ง platform เท่าไร",
        "sql": (
            "SELECT SUM(total_cost) AS grand_total "
            "FROM marts.cost_by_condition_age"
        ),
    },
    {
        "question": "โรคไหนมี case ที่ยังรักษาอยู่มากที่สุด",
        "sql": (
            "SELECT condition_description, active_case_count "
            "FROM marts.condition_summary "
            "ORDER BY active_case_count DESC LIMIT 5"
        ),
    },
    {
        "question": "health score ของ pipeline ล่าสุดเท่าไร",
        "sql": (
            "SELECT health_score, health_label, run_timestamp "
            "FROM pipeline.pipeline_health "
            "ORDER BY run_timestamp DESC LIMIT 1"
        ),
    },
    {
        "question": "table ไหนมี row มากที่สุด",
        "sql": (
            "SELECT table_name, row_count "
            "FROM pipeline.table_statistics "
            "ORDER BY row_count DESC LIMIT 5"
        ),
    },
    {
        "question": "มี data quality rule ไหนที่ fail บ้าง",
        "sql": (
            "SELECT table_name, column_name, rule_type, failed_rows "
            "FROM pipeline.spark_quality "
            "WHERE passed = false "
            "ORDER BY run_timestamp DESC LIMIT 10"
        ),
    },
    {
        "question": "กลุ่มอายุไหนเป็นโรคอะไรมากที่สุด",
        "sql": (
            "SELECT age_group, condition_description, patient_count "
            "FROM marts.condition_age_summary "
            "ORDER BY patient_count DESC LIMIT 10"
        ),
    },
    {
        "question": "Diabetes พบมากในกลุ่มอายุไหน",
        "sql": (
            "SELECT age_group, patient_count "
            "FROM marts.condition_age_summary "
            "WHERE condition_description ILIKE '%diabetes%' "
            "ORDER BY patient_count DESC LIMIT 10"
        ),
    },
    {
        "question": "ผู้ป่วยอายุมากกว่า 60 ปี เป็นโรคอะไรบ่อยที่สุด",
        "sql": (
            "SELECT condition_description, SUM(patient_count) AS total "
            "FROM marts.condition_age_summary "
            "WHERE age_group IN ('61-80', '81+') "
            "GROUP BY condition_description "
            "ORDER BY total DESC LIMIT 10"
        ),
    },
    {
        "question": "กลุ่มอายุไหนมีค่าใช้จ่ายเฉลี่ยสูงสุด",
        "sql": (
            "SELECT age_group, gender, avg_total_cost "
            "FROM marts.patient_demographic_summary "
            "ORDER BY avg_total_cost DESC LIMIT 10"
        ),
    },
    {
        "question": "โรคไหนมีค่าใช้จ่ายสูงสุด",
        "sql": (
            "SELECT condition_description, SUM(total_cost) AS total "
            "FROM marts.cost_by_condition_age "
            "GROUP BY condition_description "
            "ORDER BY total DESC LIMIT 10"
        ),
    },
    {
        "question": "กลุ่มอายุไหน cost สูงสุดสำหรับโรคไหน",
        "sql": (
            "SELECT age_group, condition_description, avg_cost, total_cost "
            "FROM marts.cost_by_condition_age "
            "ORDER BY total_cost DESC LIMIT 10"
        ),
    },
    # English patient count queries — always use patient_demographic_summary (no double-counting)
    {
        "question": "How many patients exist?",
        "sql": (
            "SELECT SUM(patient_count) AS total_patients "
            "FROM marts.patient_demographic_summary"
        ),
    },
    {
        "question": "Patient count",
        "sql": (
            "SELECT SUM(patient_count) AS total_patients "
            "FROM marts.patient_demographic_summary"
        ),
    },
    {
        "question": "Total patients in the system",
        "sql": (
            "SELECT SUM(patient_count) AS total_patients "
            "FROM marts.patient_demographic_summary"
        ),
    },
    {
        "question": "Latest patient count",
        "sql": (
            "SELECT SUM(patient_count) AS total_patients "
            "FROM marts.patient_demographic_summary"
        ),
    },
    {
        "question": "What is the most common condition?",
        "sql": (
            "SELECT condition_description, patient_count "
            "FROM marts.condition_summary "
            "ORDER BY patient_count DESC LIMIT 5"
        ),
    },
    {
        "question": "What are the top diseases by patient count?",
        "sql": (
            "SELECT condition_description, patient_count "
            "FROM marts.condition_summary "
            "ORDER BY patient_count DESC LIMIT 10"
        ),
    },
]


def seed() -> None:
    conn = psycopg2.connect(**WRITE_DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            # ลบของเดิมก่อน เพื่อ idempotent (run ซ้ำได้ไม่ซ้ำข้อมูล)
            cursor.execute("TRUNCATE pipeline.sql_examples RESTART IDENTITY")

            for example in EXAMPLES:
                print(f"Embedding: {example['question']}")
                embedding = get_embedding(example["question"])

                cursor.execute("""
                    INSERT INTO pipeline.sql_examples (question, sql_query, embedding)
                    VALUES (%s, %s, %s)
                """, (example["question"], example["sql"], embedding))

        conn.commit()
        print(f"\nSeeded {len(EXAMPLES)} examples.")

    finally:
        conn.close()


if __name__ == "__main__":
    seed()