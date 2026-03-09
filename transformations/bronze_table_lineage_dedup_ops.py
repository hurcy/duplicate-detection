from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat_ws
from utilities.utils import system_table

# --- Bronze: Table Lineage Collection (R3, R4, R6, R8) ---
# Reads table_lineage from configurable system table path.


@dp.table
def bronze_table_lineage_dedup_ops():
    """
    Collect table-level lineage from UC system tables (or MV replica).
    Source path is parameterized via SYSTEM_TABLE_CATALOG / SYSTEM_TABLE_SCHEMA.
    """
    src = system_table("table_lineage")
    return (
        spark.read.table(src)
        .select(
            col("source_table_full_name").alias("source_table"),
            col("target_table_full_name").alias("target_table"),
            col("source_type"),
            col("target_type"),
            col("event_time"),
        )
        .filter(col("source_table").isNotNull() & col("target_table").isNotNull())
    )
