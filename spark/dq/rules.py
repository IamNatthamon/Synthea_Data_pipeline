from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _check_nulls(
    df: DataFrame,
    table_name: str,
    columns: list[str],
) -> list[dict]:
    total_rows = df.count()
    results = []

    for column in columns:
        failed_rows = df.filter(F.col(column).isNull()).count()
        results.append({
            "table_name": table_name,
            "rule_type": "null_check",
            "column_name": column,
            "total_rows": total_rows,
            "failed_rows": failed_rows,
            "passed": failed_rows == 0,
        })

    return results


def _check_duplicates(
    df: DataFrame,
    table_name: str,
    columns: list[str],
) -> list[dict]:
    total_rows = df.count()
    results = []

    for column in columns:
        failed_rows = total_rows - df.select(column).dropDuplicates().count()
        results.append({
            "table_name": table_name,
            "rule_type": "duplicate_check",
            "column_name": column,
            "total_rows": total_rows,
            "failed_rows": failed_rows,
            "passed": failed_rows == 0,
        })

    return results


def _check_range(
    df: DataFrame,
    table_name: str,
    column: str,
    min_value=None,
    max_value=None,
) -> list[dict]:
    total_rows = df.count()

    condition = F.lit(False)
    if min_value is not None:
        condition = condition | (F.col(column) < min_value)
    if max_value is not None:
        condition = condition | (F.col(column) > max_value)

    failed_rows = df.filter(condition).count()

    return [{
        "table_name": table_name,
        "rule_type": "range_check",
        "column_name": column,
        "total_rows": total_rows,
        "failed_rows": failed_rows,
        "passed": failed_rows == 0,
    }]