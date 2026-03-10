from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat_ws, collect_list, struct
from utilities.utils import system_table, get_exclude_table_prefixes

# --- Bronze: UC Table/Column Metadata Collection (R1, R2) ---
# Collects table and column metadata from information_schema across all catalogs.
# Tables whose name starts with any prefix in pipeline.exclude_table_prefixes are excluded.


@dp.table
def bronze_table_metadata_dedup_ops():
    """
    Collect table-level metadata from Unity Catalog information_schema.
    Includes table name, type, owner, creation time, and column schema summary.

    Excludes internal/derived tables whose name starts with any prefix
    listed in the pipeline.exclude_table_prefixes parameter.
    """
    exclude_prefixes = get_exclude_table_prefixes()

    tables = (
        spark.read.table(system_table("information_schema.tables", schema_override=""))
        .filter(col("table_schema") != "information_schema")
    )

    columns = (
        spark.read.table(system_table("information_schema.columns", schema_override=""))
        .filter(col("table_schema") != "information_schema")
    )

    # Apply prefix exclusion filters
    if exclude_prefixes:
        prefix_filter = reduce(
            lambda a, b: a & b,
            [~col("table_name").startswith(p) for p in exclude_prefixes],
        )
        tables = tables.filter(prefix_filter)
        columns = columns.filter(prefix_filter)

    tables = tables.select(
        col("table_catalog"),
        col("table_schema"),
        col("table_name"),
        col("table_type"),
        col("table_owner"),
        col("created"),
        col("last_altered"),
        col("comment"),
        concat_ws(".", col("table_catalog"), col("table_schema"), col("table_name")).alias("full_table_name"),
    )

    columns = columns.select(
        concat_ws(".", col("table_catalog"), col("table_schema"), col("table_name")).alias("full_table_name"),
        col("column_name"),
        col("data_type"),
        col("ordinal_position"),
        concat_ws(":", col("column_name"), col("data_type")).alias("col_name_type"),
    )

    # Aggregate column info per table
    col_agg = (
        columns
        .groupBy("full_table_name")
        .agg(
            collect_list("column_name").alias("column_names"),
            collect_list("col_name_type").alias("schema_signature"),
            collect_list(
                struct("column_name", "data_type", "ordinal_position")
            ).alias("columns_detail"),
        )
    )

    return tables.join(col_agg, on="full_table_name", how="left")
