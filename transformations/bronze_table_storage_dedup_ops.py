from pyspark import pipelines as dp

# --- Bronze: Table Storage Size Collection ---
# Reads pre-computed storage sizes from an external staging table.
#
# DLT does not support DataFrame.collect() or DESCRIBE DETAIL loops
# inside @dp.table functions. Storage sizes are pre-computed outside
# the pipeline into hurcy_ws_catalog.default._table_storage_sizes
# and read here as a simple table scan.


@dp.table
def bronze_table_storage_dedup_ops():
    """
    Read pre-computed table storage sizes.

    Source: hurcy_ws_catalog.default._table_storage_sizes
    populated externally via DESCRIBE DETAIL for each DELTA table.
    """
    return spark.read.table("hurcy_ws_catalog.default._table_storage_sizes")
