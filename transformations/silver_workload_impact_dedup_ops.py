from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, countDistinct, collect_set, when,
)

# --- Silver: Workload Impact Aggregation ---
# Per-table summary of referencing jobs, pipelines, and queries.


@dp.table
def silver_workload_impact_dedup_ops():
    """
    Aggregate workload impact per table: count of distinct jobs, pipelines,
    and SQL queries that reference each table (read or write).
    """
    refs = spark.read.table("bronze_workload_refs_dedup_ops")

    return (
        refs
        .groupBy("table_name")
        .agg(
            countDistinct(
                when(col("entity_type") == "JOB", col("entity_id"))
            ).alias("job_count"),
            countDistinct(
                when(col("entity_type") == "PIPELINE", col("entity_id"))
            ).alias("pipeline_count"),
            countDistinct(
                when(col("entity_type").isin("DBSQL_QUERY", "QUERY"), col("entity_id"))
            ).alias("query_count"),
            countDistinct(
                when(col("entity_type") == "NOTEBOOK", col("entity_id"))
            ).alias("notebook_count"),
            countDistinct("entity_id").alias("total_workload_count"),
            collect_set(
                when(col("entity_type") == "JOB", col("entity_id"))
            ).alias("job_ids"),
            collect_set(
                when(col("entity_type") == "PIPELINE", col("entity_id"))
            ).alias("pipeline_ids"),
        )
    )
