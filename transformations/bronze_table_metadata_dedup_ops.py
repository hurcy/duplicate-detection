from pyspark import pipelines as dp
from pyspark.sql.functions import col, concat_ws, collect_list, struct
from utilities.utils import system_table

# --- Bronze: UC Table/Column Metadata Collection (R1, R2) ---
# Collects table and column metadata from information_schema across all catalogs.


@dp.table
def bronze_table_metadata_dedup_ops():
    """
    Collect table-level metadata from Unity Catalog information_schema.
    Includes table name, type, owner, creation time, and column schema summary.
    """
    tables = (
        spark.read.table(system_table("information_schema.tables", schema_override=""))
        .filter(col("table_schema") != "information_schema")
        .select(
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
    )

    columns = (
        spark.read.table(system_table("information_schema.columns", schema_override=""))
        .filter(col("table_schema") != "information_schema")
        .select(
            concat_ws(".", col("table_catalog"), col("table_schema"), col("table_name")).alias("full_table_name"),
            col("column_name"),
            col("data_type"),
            col("ordinal_position"),
            concat_ws(":", col("column_name"), col("data_type")).alias("col_name_type"),
        )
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
