"""
Lakehouse pipeline — Bronze → Silver → Gold
รันจาก spark-iceberg container:
  docker exec spark-iceberg python /home/iceberg/spark/lakehouse_main.py
"""
from spark.utils.spark_session import create_spark_session
from spark.lakehouse.bronze import load_bronze
from spark.lakehouse.silver import load_silver
from spark.lakehouse.gold import load_gold


def main():
    spark = create_spark_session()

    print("\n=== BRONZE: PostgreSQL → Iceberg ===")
    load_bronze(spark)

    print("\n=== SILVER: Clean & Transform ===")
    load_silver(spark)

    print("\n=== GOLD: Business Mart ===")
    load_gold(spark)

    print("\nLakehouse pipeline complete.")
    spark.stop()


if __name__ == "__main__":
    main()
