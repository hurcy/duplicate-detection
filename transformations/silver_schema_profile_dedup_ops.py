from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, size, collect_set, array_sort, concat_ws, sha2,
    count, when, lit, coalesce, round as spark_round,
)

# --- Silver: Schema/Column Profiling (R7~R10 in section 6.2) ---
# Computes schema-level profile per table for similarity comparison.


@dp.table
def silver_schema_profile_dedup_ops():
    """
    Build schema profile for each table including:
    - column count
    - sorted column names hash (for exact schema match detection)
    - schema signature hash (column name + type pairs)
    - data type distribution summary
    - total_size_gb (from bronze_table_storage via DESCRIBE DETAIL)
    """
    metadata = spark.read.table("bronze_table_metadata_dedup_ops")
    storage = spark.read.table("bronze_table_storage_dedup_ops")

    # Compute total_size_gb from storage bytes
    sizes = (
        storage
        .select(
            col("full_table_name"),
            spark_round(col("size_in_bytes") / lit(1073741824), 4).alias("total_size_gb"),
        )
    )

    profile = (
        metadata
        .select(
            col("full_table_name"),
            col("table_catalog"),
            col("table_schema"),
            col("table_name"),
            col("table_type"),
            col("table_owner"),
            col("comment"),
            col("column_names"),
            col("schema_signature"),
            size(col("column_names")).alias("column_count"),
            # Hash of sorted column names (for fast exact-match grouping)
            sha2(
                concat_ws("|", array_sort(col("column_names"))),
                256,
            ).alias("column_names_hash"),
            # Hash of sorted column name:type pairs (stricter match)
            sha2(
                concat_ws("|", array_sort(col("schema_signature"))),
                256,
            ).alias("schema_signature_hash"),
        )
    )

    return (
        profile
        .join(sizes, on="full_table_name", how="left")
        .withColumn("total_size_gb", coalesce(col("total_size_gb"), lit(0.0)))
    )
