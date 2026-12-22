from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def assert_no_null_keys(df: DataFrame, key_cols: list[str], table_name: str) -> None:
    """Fails fast if any primary/business key is NULL."""
    for col_name in key_cols:
        null_cnt = df.filter(F.col(col_name).isNull()).count()
        if null_cnt > 0:
            raise ValueError(f"DQ FAILED on {table_name}: {null_cnt} NULLs found in '{col_name}'")