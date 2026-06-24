from spark.utils.postgres_reader import read_table

def load_medications(spark):
    medications_df = read_table(
        spark,
        "synthea.medications"
    )
    return medications_df