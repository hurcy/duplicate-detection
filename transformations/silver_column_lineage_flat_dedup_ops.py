from pyspark import pipelines as dp
from pyspark.sql.functions import col, collect_set, struct

# --- Silver: Column Lineage Flat (R10) ---
# Normalizes column-level lineage for downstream similarity analysis.


@dp.table
def silver_column_lineage_flat_dedup_ops():
    """
    Flatten column lineage into per-table-pair column mapping summaries.
    For each (source_table, target_table) pair, collect all column mappings.
    """
    col_lineage = spark.read.table("bronze_column_lineage_dedup_ops")

    return (
        col_lineage
        .groupBy("source_table", "target_table")
        .agg(
            collect_set(
                struct("source_column", "target_column")
            ).alias("column_mappings"),
            collect_set("source_column").alias("source_columns_used"),
            collect_set("target_column").alias("target_columns_derived"),
        )
    )
