from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, coalesce, lit, when, current_timestamp, least, greatest,
    round as spark_round, log1p, split,
)

# --- Gold: Duplicate Impact Analysis ---
# Combines duplicate scores with workload impact to quantify
# the blast radius of deleting each duplicate table.
# Produces workload_impact_score and action_status for dashboard consumption.

# Normalization cap: workload counts above this are treated as max impact
WORKLOAD_CAP = 20


@dp.table
def gold_dup_impact_dedup_ops():
    """
    Combine duplicate scores with workload impact analysis.
    For each duplicate pair, quantify the impact of deleting each table
    based on how many jobs, pipelines, and queries reference it.

    Outputs:
    - workload_impact_score (0-1): normalized downstream dependency for the
      suggested delete candidate. 0 = no dependencies, 1 = heavy usage.
    - action_status: deterministic classification:
        'Safe to Drop'           — high dup_score, zero workloads on delete candidate
        'Redirect Queries First' — high dup_score, but delete candidate has active consumers
        'Requires Migration'     — both tables have significant workloads
        'Review'                 — moderate similarity, needs manual inspection
    """
    dup_score = spark.read.table("gold_dup_score_dedup_ops")
    impact = spark.read.table("silver_workload_impact_dedup_ops")
    storage = spark.read.table("bronze_table_storage_dedup_ops")

    # Join impact for table_a
    with_impact_a = (
        dup_score.alias("d")
        .join(
            impact.alias("ia"),
            col("d.table_a") == col("ia.table_name"),
            "left",
        )
        .select(
            col("d.*"),
            coalesce(col("ia.job_count"), lit(0)).alias("job_count_a"),
            coalesce(col("ia.pipeline_count"), lit(0)).alias("pipeline_count_a"),
            coalesce(col("ia.query_count"), lit(0)).alias("query_count_a"),
            coalesce(col("ia.notebook_count"), lit(0)).alias("notebook_count_a"),
            coalesce(col("ia.total_workload_count"), lit(0)).alias("total_workload_a"),
            col("ia.job_ids").alias("job_ids_a"),
            col("ia.pipeline_ids").alias("pipeline_ids_a"),
        )
    )

    # Join impact for table_b
    with_impact_b = (
        with_impact_a.alias("wa")
        .join(
            impact.alias("ib"),
            col("wa.table_b") == col("ib.table_name"),
            "left",
        )
        .select(
            col("wa.table_a"),
            col("wa.table_b"),
            col("wa.catalog_a"),
            col("wa.catalog_b"),
            col("wa.schema_a"),
            col("wa.schema_b"),
            col("wa.owner_a"),
            col("wa.owner_b"),
            col("wa.col_count_a"),
            col("wa.col_count_b"),
            col("wa.dup_score"),
            col("wa.recommendation"),
            col("wa.exact_schema_match"),
            col("wa.schema_sim"),
            col("wa.col_name_overlap"),
            col("wa.lineage_root_overlap"),
            col("wa.size_similarity"),
            # Impact for table_a
            col("wa.job_count_a"),
            col("wa.pipeline_count_a"),
            col("wa.query_count_a"),
            col("wa.notebook_count_a"),
            col("wa.total_workload_a"),
            col("wa.job_ids_a"),
            col("wa.pipeline_ids_a"),
            # Table storage from delta_optimization_report
            col("wa.total_size_gb_a"),
            col("wa.total_size_gb_b"),
            # Impact for table_b
            coalesce(col("ib.job_count"), lit(0)).alias("job_count_b"),
            coalesce(col("ib.pipeline_count"), lit(0)).alias("pipeline_count_b"),
            coalesce(col("ib.query_count"), lit(0)).alias("query_count_b"),
            coalesce(col("ib.notebook_count"), lit(0)).alias("notebook_count_b"),
            coalesce(col("ib.total_workload_count"), lit(0)).alias("total_workload_b"),
            col("ib.job_ids").alias("job_ids_b"),
            col("ib.pipeline_ids").alias("pipeline_ids_b"),
        )
    )

    # Join storage size for table_a and table_b
    joined = (
        with_impact_b.alias("j")
        .join(
            storage.alias("sa"),
            col("j.table_a") == col("sa.full_table_name"),
            "left",
        )
        .join(
            storage.alias("sb"),
            col("j.table_b") == col("sb.full_table_name"),
            "left",
        )
        .select(
            col("j.*"),
            coalesce(col("sa.size_in_bytes"), lit(0)).alias("size_bytes_a"),
            coalesce(col("sb.size_in_bytes"), lit(0)).alias("size_bytes_b"),
        )
    )

    # Compute derived columns
    result = (
        joined
        # Deletion suggestion: table with fewer workloads is safer to remove
        .withColumn(
            "suggested_delete_candidate",
            when(
                col("total_workload_a") <= col("total_workload_b"),
                col("table_a"),
            ).otherwise(col("table_b")),
        )
        # Workload count for the suggested delete candidate
        .withColumn(
            "delete_candidate_workloads",
            least(col("total_workload_a"), col("total_workload_b")),
        )
        # Total combined impact across both tables
        .withColumn(
            "total_combined_impact",
            col("total_workload_a") + col("total_workload_b"),
        )
        # Storage size of the pair (sum of both tables)
        .withColumn(
            "pair_storage_bytes",
            col("size_bytes_a") + col("size_bytes_b"),
        )
        # Storage size of the suggested delete candidate
        .withColumn(
            "delete_candidate_storage_bytes",
            when(
                col("total_workload_a") <= col("total_workload_b"),
                col("size_bytes_a"),
            ).otherwise(col("size_bytes_b")),
        )
        # Workload impact score: normalized 0-1 via log scale, capped
        # 0 workloads → 0.0, WORKLOAD_CAP+ workloads → 1.0
        .withColumn(
            "workload_impact_score",
            spark_round(
                least(
                    log1p(col("delete_candidate_workloads")) / log1p(lit(WORKLOAD_CAP)),
                    lit(1.0),
                ),
                4,
            ),
        )
        # Action status: deterministic classification
        .withColumn(
            "action_status",
            when(
                (col("dup_score") >= 0.8) & (col("delete_candidate_workloads") == 0),
                lit("Safe to Drop"),
            )
            .when(
                (col("dup_score") >= 0.5) & (col("delete_candidate_workloads") == 0),
                lit("Safe to Drop"),
            )
            .when(
                (col("dup_score") >= 0.5) & (col("total_workload_a") > 5) & (col("total_workload_b") > 5),
                lit("Requires Migration"),
            )
            .when(
                (col("dup_score") >= 0.5) & (col("delete_candidate_workloads") > 0),
                lit("Redirect Queries First"),
            )
            .otherwise(lit("Review")),
        )
        .withColumn("analyzed_at", current_timestamp())
        .orderBy(col("dup_score").desc())
    )

    return result
