from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat_ws
from utilities.utils import system_table

# --- Bronze: Column Lineage Collection (R3, R5, R6) ---
# Reads column_lineage from configurable system table path.


@dp.table
def bronze_column_lineage_dedup_ops():
    """
    Collect column-level lineage from UC system tables (or MV replica).
    Source path is parameterized via SYSTEM_TABLE_CATALOG / SYSTEM_TABLE_SCHEMA.
    """
    src = system_table("column_lineage")
    return (
        spark.read.table(src)
        .select(
            col("source_table_full_name").alias("source_table"),
            col("source_column_name").alias("source_column"),
            col("target_table_full_name").alias("target_table"),
            col("target_column_name").alias("target_column"),
            col("event_time"),
        )
        .filter(col("source_table").isNotNull() & col("target_table").isNotNull())
    )
