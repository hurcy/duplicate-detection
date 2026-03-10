from pyspark import pipelines as dp
from pyspark.sql.functions import col, lit
from utilities.utils import system_table

# --- Bronze: Workload References Collection ---
# Captures which jobs, pipelines, and queries read/write each table.


@dp.table
def bronze_workload_refs_dedup_ops():
    """
    Collect workload references for each table from table lineage system table.
    Captures entity_type (JOB, PIPELINE, DBSQL_QUERY, NOTEBOOK) and entity_id
    for every table that appears as source (read) or target (write).
    """
    src = system_table("table_lineage")
    raw = spark.read.table(src).filter(col("entity_type").isNotNull())

    # Tables referenced as source (read from)
    as_source = (
        raw
        .filter(col("source_table_full_name").isNotNull())
        .select(
            col("source_table_full_name").alias("table_name"),
            col("entity_type"),
            col("entity_id"),
            lit("READ").alias("access_type"),
            col("event_time"),
        )
    )

    # Tables referenced as target (written to)
    as_target = (
        raw
        .filter(col("target_table_full_name").isNotNull())
        .select(
            col("target_table_full_name").alias("table_name"),
            col("entity_type"),
            col("entity_id"),
            lit("WRITE").alias("access_type"),
            col("event_time"),
        )
    )

    return as_source.union(as_target).distinct()
