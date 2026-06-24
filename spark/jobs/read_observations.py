from spark.utils.postgres_reader import read_table

def load_observations(spark):
    observations_df = read_table(
        spark,
        "synthea.observations"
    )
    return observations_df