from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, lit, when, round as spark_round, greatest,
    current_timestamp,
)

# --- Gold: Duplicate Score Aggregation (R25+) ---
# Computes a composite duplication score and ranks candidate pairs
# for dashboard consumption and domain owner review.

# Scoring weights (configurable)
W_SCHEMA = 0.30
W_COL_OVERLAP = 0.20
W_LINEAGE = 0.25
W_SIZE = 0.15
W_EXACT_MATCH = 0.10


@dp.table
def gold_dup_score_dedup_ops():
    """
    Compute composite duplication score for each candidate pair.

    Score = weighted combination of:
    - schema_sim (30%): column name + type Jaccard similarity
    - col_name_overlap (20%): column name overlap ratio
    - lineage_root_overlap (25%): shared upstream root sources
    - size_similarity (15%): table storage size ratio (min/max)
    - exact_schema_match (10%): bonus for identical schemas

    Output includes score, all component signals, and recommendation tier.
    """
    candidates = spark.read.table("silver_dup_candidates_dedup_ops")

    scored = (
        candidates
        .withColumn(
            "dup_score",
            spark_round(
                col("schema_sim") * lit(W_SCHEMA)
                + col("col_name_overlap") * lit(W_COL_OVERLAP)
                + col("lineage_root_overlap") * lit(W_LINEAGE)
                + col("size_similarity") * lit(W_SIZE)
                + when(col("exact_schema_match"), lit(1.0)).otherwise(lit(0.0)) * lit(W_EXACT_MATCH),
                4,
            ),
        )
        .withColumn(
            "recommendation",
            when(col("dup_score") >= 0.8, lit("HIGH - Likely Duplicate"))
            .when(col("dup_score") >= 0.5, lit("MEDIUM - Review Recommended"))
            .otherwise(lit("LOW - Possible Overlap")),
        )
        .withColumn("scored_at", current_timestamp())
        .select(
            "table_a",
            "table_b",
            "catalog_a",
            "catalog_b",
            "schema_a",
            "schema_b",
            "owner_a",
            "owner_b",
            "col_count_a",
            "col_count_b",
            "exact_schema_match",
            "col_name_overlap",
            "schema_sim",
            "lineage_root_overlap",
            "size_similarity",
            "same_root_sources",
            "total_size_gb_a",
            "total_size_gb_b",
            "dup_score",
            "recommendation",
            "scored_at",
        )
        .orderBy(col("dup_score").desc())
    )

    return scored
