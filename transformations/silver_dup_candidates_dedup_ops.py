from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, lit, when, greatest, least, concat_ws, coalesce,
    size, array_intersect, round as spark_round,
)
from utilities.utils import jaccard_similarity, column_name_overlap, schema_similarity, get_exclude_tables

# --- Silver: Duplicate Candidate Detection (R11~R24) ---
# Detects duplicate candidate pairs across bronze/silver/gold layers.
# Combines schema similarity, lineage overlap, and naming heuristics.


@dp.table
def silver_dup_candidates_dedup_ops():
    """
    Generate duplicate candidate table pairs with similarity signals:
    1. Schema similarity (column names + types)
    2. Lineage root overlap (same upstream sources)
    3. Column name overlap ratio

    Candidate pairs are generated via self-join on schema profiles,
    filtered by a minimum similarity threshold.
    """
    profile = spark.read.table("silver_schema_profile_dedup_ops")
    lineage = spark.read.table("silver_lineage_flat_dedup_ops")

    # Exclude tables specified via pipeline.exclude_tables parameter
    exclude_list = get_exclude_tables()
    if exclude_list:
        profile = profile.filter(~col("full_table_name").isin(exclude_list))

    # Enrich profiles with lineage root info
    enriched = (
        profile.alias("p")
        .join(
            lineage.alias("l"),
            col("p.full_table_name") == col("l.table_name"),
            "left",
        )
        .select(
            col("p.full_table_name"),
            col("p.table_catalog"),
            col("p.table_schema"),
            col("p.table_name"),
            col("p.table_type"),
            col("p.table_owner"),
            col("p.column_names"),
            col("p.schema_signature"),
            col("p.column_count"),
            col("p.column_names_hash"),
            col("p.schema_signature_hash"),
            col("p.total_size_gb"),
            col("l.root_upstreams"),
            col("l.upstream_roots_hash"),
        )
    )

    # Self-join to form candidate pairs (avoid duplicates with ordering)
    a = enriched.alias("a")
    b = enriched.alias("b")

    candidates = (
        a.join(
            b,
            (col("a.full_table_name") < col("b.full_table_name"))
            & (
                # At least one signal must suggest similarity:
                # Same schema hash, or same roots hash, or same catalog
                (col("a.schema_signature_hash") == col("b.schema_signature_hash"))
                | (
                    col("a.upstream_roots_hash").isNotNull()
                    & (col("a.upstream_roots_hash") == col("b.upstream_roots_hash"))
                )
                | (col("a.column_names_hash") == col("b.column_names_hash"))
                | (col("a.table_catalog") == col("b.table_catalog"))
            ),
            "inner",
        )
        .select(
            col("a.full_table_name").alias("table_a"),
            col("b.full_table_name").alias("table_b"),
            col("a.table_catalog").alias("catalog_a"),
            col("b.table_catalog").alias("catalog_b"),
            col("a.table_schema").alias("schema_a"),
            col("b.table_schema").alias("schema_b"),
            col("a.table_owner").alias("owner_a"),
            col("b.table_owner").alias("owner_b"),
            col("a.column_count").alias("col_count_a"),
            col("b.column_count").alias("col_count_b"),
            # Exact schema match
            (col("a.schema_signature_hash") == col("b.schema_signature_hash")).alias("exact_schema_match"),
            # Column name overlap
            column_name_overlap(col("a.column_names"), col("b.column_names")).alias("col_name_overlap"),
            # Schema similarity (name:type pairs)
            schema_similarity(col("a.schema_signature"), col("b.schema_signature")).alias("schema_sim"),
            # Lineage root overlap
            when(
                col("a.root_upstreams").isNotNull() & col("b.root_upstreams").isNotNull(),
                jaccard_similarity(col("a.root_upstreams"), col("b.root_upstreams")),
            ).otherwise(lit(0.0)).alias("lineage_root_overlap"),
            # Table storage size (from delta_optimization_report)
            col("a.total_size_gb").alias("total_size_gb_a"),
            col("b.total_size_gb").alias("total_size_gb_b"),
            # Size similarity: min/max ratio (0-1), 1 = identical size
            when(
                col("a.total_size_gb").isNotNull() & col("b.total_size_gb").isNotNull()
                & (greatest(col("a.total_size_gb"), col("b.total_size_gb")) > 0),
                spark_round(
                    least(col("a.total_size_gb"), col("b.total_size_gb"))
                    / greatest(col("a.total_size_gb"), col("b.total_size_gb")),
                    4,
                ),
            ).otherwise(lit(0.0)).alias("size_similarity"),
            # Same upstream roots hash
            when(
                col("a.upstream_roots_hash").isNotNull()
                & (col("a.upstream_roots_hash") == col("b.upstream_roots_hash")),
                lit(True),
            ).otherwise(lit(False)).alias("same_root_sources"),
        )
    )

    # Filter: keep only pairs with meaningful similarity
    return (
        candidates
        .filter(
            (col("exact_schema_match") == True)
            | (col("col_name_overlap") >= 0.5)
            | (col("schema_sim") >= 0.5)
            | (col("lineage_root_overlap") >= 0.5)
        )
    )
