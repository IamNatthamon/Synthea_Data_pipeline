from spark.utils.postgres_reader import read_table

def load_conditions(spark):
    conditions_df = read_table(
        spark,
        "synthea.conditions"
    )
    return conditions_df