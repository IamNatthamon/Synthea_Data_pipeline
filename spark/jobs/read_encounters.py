from spark.utils.postgres_reader import read_table

def load_encounters(spark):
    encounters_df = read_table(
        spark,
        "synthea.encounters"
    )
    return encounters_df