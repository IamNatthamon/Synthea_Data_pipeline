import os

from pyspark.sql import SparkSession


def create_spark_session(branch: str = "main"):
    # รับ branch จาก parameter หรือ environment variable
    # NESSIE_BRANCH=dev python lakehouse/bronze.py
    nessie_branch = os.getenv("NESSIE_BRANCH", branch)
    JAR_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "jars")


    spark = (
        SparkSession.builder
        .appName(f"self_healing_synthea_{nessie_branch}")

        # --- Iceberg + Nessie extensions ---
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            ",org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        )

        # --- Nessie catalog ---
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
        .config("spark.sql.catalog.nessie.ref", nessie_branch)
        .config("spark.sql.catalog.nessie.warehouse", "s3://warehouse/")

        # --- MinIO ---
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nessie.s3.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.jars",
            f"{JAR_DIR}/postgresql-42.7.11.jar"
            f",{JAR_DIR}/nessie-spark-extensions-3.5_2.12-0.99.0.jar"
        )

        .getOrCreate()
    )

    print(f"Spark session created — Nessie branch: {nessie_branch}")
    return spark