from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def add_surrogate_key(df: DataFrame, key_cols: list[str], output_col: str) -> DataFrame:
    """Generates a deterministic SHA-256 surrogate key across multiple OUs."""
    return df.withColumn(
        output_col,
        F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in key_cols]), 256)
    )