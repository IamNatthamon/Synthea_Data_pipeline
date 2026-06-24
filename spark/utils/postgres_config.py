import os

POSTGRES_CONFIG = {
    "url": f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:5432/airflow",
    "user": "airflow",
    "password": "airflow",
    "driver": "org.postgresql.Driver",
}