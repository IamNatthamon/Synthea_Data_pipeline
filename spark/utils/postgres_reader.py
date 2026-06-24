from spark.utils.postgres_config import POSTGRES_CONFIG
def read_table(
    spark,
    table_name: str
):

    dataframe = (
        spark.read
        .format("jdbc")
        .option(
            "url",
            POSTGRES_CONFIG["url"]
        )
        .option(
            "dbtable",
            table_name
        )
        .option(
            "user",
            POSTGRES_CONFIG["user"]
        )
        .option(
            "password",
            POSTGRES_CONFIG["password"]
        )
        .option(
            "driver",
            POSTGRES_CONFIG["driver"]
        )
        .load()
    )

    return dataframe