from spark.utils.postgres_reader import read_table

def load_patients(spark):
    patients_df = read_table(
        spark,
        "synthea.patients"
    )
    return patients_df