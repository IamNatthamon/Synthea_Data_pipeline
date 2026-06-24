from pyspark.sql import SparkSession

from spark.utils.postgres_config import POSTGRES_CONFIG


JDBC_PROPERTIES = {
    "user": POSTGRES_CONFIG["user"],
    "password": POSTGRES_CONFIG["password"],
    "driver": POSTGRES_CONFIG["driver"],
}

# tables ที่จะ load จาก PostgreSQL → Bronze
BRONZE_TABLES = [
    "patients",
    "conditions",
    "encounters",
    "medications",
    "observations",
]


def _read_from_postgres(spark: SparkSession, table_name: str):
    return spark.read.jdbc(
        url=POSTGRES_CONFIG["url"],
        table=f"synthea.{table_name}",
        properties=JDBC_PROPERTIES,
    )


def _write_to_bronze(df, table_name: str, mode: str = "overwrite") -> None:
    df.writeTo(f"nessie.bronze.{table_name}").using("iceberg").createOrReplace()


def load_bronze(spark: SparkSession) -> None:
    # สร้าง namespace ถ้ายังไม่มี
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")

    for table_name in BRONZE_TABLES:
        print(f"Loading bronze.{table_name}...")

        df = _read_from_postgres(spark, table_name)
        _write_to_bronze(df, table_name)

        row_count = spark.table(f"nessie.bronze.{table_name}").count()
        print(f"  Done — {row_count} rows written")


if __name__ == "__main__":
    from spark.utils.spark_session import create_spark_session

    spark = create_spark_session()

    try:
        load_bronze(spark)
        print("\nBronze layer loaded successfully.")
    finally:
        spark.stop()