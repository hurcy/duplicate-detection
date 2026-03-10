from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType, StructField, StringType, LongType

# --- Bronze: Table Storage Size Collection ---
# Collects physical storage size (bytes) and file count per table
# using DESCRIBE DETAIL, which works for Delta, Parquet, and other formats.


@dp.table
def bronze_table_storage_dedup_ops():
    """
    Collect storage size and file count for each table via DESCRIBE DETAIL.
    Produces per-table metrics: size_in_bytes and num_files.

    Tables that are not accessible or do not support DESCRIBE DETAIL
    are silently skipped.
    """
    metadata = spark.read.table("bronze_table_metadata_dedup_ops")
    table_names = [
        row.full_table_name
        for row in metadata.select("full_table_name").distinct().collect()
    ]

    empty_schema = StructType([
        StructField("full_table_name", StringType(), False),
        StructField("size_in_bytes", LongType(), True),
        StructField("num_files", LongType(), True),
    ])

    results = []
    for name in table_names:
        try:
            parts = name.split(".")
            escaped = ".".join(f"`{p}`" for p in parts)
            detail = spark.sql(f"DESCRIBE DETAIL {escaped}")
            results.append(
                detail.select(
                    lit(name).alias("full_table_name"),
                    col("sizeInBytes").cast("long").alias("size_in_bytes"),
                    col("numFiles").cast("long").alias("num_files"),
                )
            )
        except Exception:
            pass

    if results:
        return reduce(lambda a, b: a.union(b), results)
    return spark.createDataFrame([], schema=empty_schema)
