from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, collect_set, array_distinct, array_union, explode, lit, size,
    concat_ws, sha2, array_sort,
)
from pyspark.sql import DataFrame

# --- Silver: Lineage Normalization & Root Upstream Computation (R9, R10) ---
# Flattens lineage graph and computes root upstream tables for each table.
# Outputs: table_lineage_flat, table_roots, column_lineage_flat


@dp.table
def silver_lineage_flat_dedup_ops():
    """
    Flatten table lineage into direct (source, target) edges,
    then compute root upstream tables via iterative graph traversal.

    Each table gets:
    - direct_upstreams: immediate parent tables
    - root_upstreams: tables with no further upstream (leaf sources)
    - upstream_roots_hash: deterministic hash for grouping tables with same roots
    """
    lineage = spark.read.table("bronze_table_lineage_dedup_ops")

    # Deduplicate edges
    edges = lineage.select("source_table", "target_table").distinct()

    # Compute direct upstreams per target
    direct = (
        edges
        .groupBy("target_table")
        .agg(collect_set("source_table").alias("direct_upstreams"))
        .withColumnRenamed("target_table", "table_name")
    )

    # Find all tables (both source and target)
    all_sources = edges.select(col("source_table").alias("table_name")).distinct()
    all_targets = edges.select(col("target_table").alias("table_name")).distinct()
    all_tables = all_sources.union(all_targets).distinct()

    # Tables that appear as source but never as target = root tables
    root_tables = all_sources.subtract(all_targets)

    # Join to get direct upstreams (null means it's a root itself)
    table_with_upstreams = all_tables.join(direct, on="table_name", how="left")

    # Iterative BFS to find root upstreams (max 10 hops)
    # We use a DataFrame-based approach compatible with SDP
    # Convert edges to a lookup and do iterative expansion

    # Start: each table's frontier = direct_upstreams
    current = (
        table_with_upstreams
        .select(
            col("table_name"),
            col("direct_upstreams"),
        )
    )

    # For root computation, we use the edge list
    # Root tables are those that never appear as a target
    root_set = root_tables.select(col("table_name").alias("root_name"))

    # Each table's roots = intersection of its transitive upstreams with root_set
    # For simplicity and SDP compatibility, compute via self-join iterations

    # Build adjacency: target -> source
    adj = edges.select(
        col("target_table").alias("node"),
        col("source_table").alias("upstream"),
    )

    # Iteration: expand upstreams through the graph
    # Start with direct upstreams
    reachable = adj.select(
        col("node").alias("table_name"),
        col("upstream").alias("reachable_table"),
    )

    for _ in range(9):  # up to 10 hops total
        # Join reachable tables with their upstreams
        new_reach = (
            reachable.alias("r")
            .join(
                adj.alias("a"),
                col("r.reachable_table") == col("a.node"),
                "inner",
            )
            .select(
                col("r.table_name"),
                col("a.upstream").alias("reachable_table"),
            )
        )
        expanded = reachable.union(new_reach).distinct()

        # Stop if no new nodes found
        if expanded.count() == reachable.count():
            break
        reachable = expanded

    # Filter reachable to only root tables
    roots_per_table = (
        reachable
        .join(root_set, reachable.reachable_table == root_set.root_name, "inner")
        .groupBy("table_name")
        .agg(collect_set("reachable_table").alias("root_upstreams"))
    )

    # Tables that are themselves roots
    self_roots = (
        root_set
        .select(
            col("root_name").alias("table_name"),
            lit(None).cast("array<string>").alias("root_upstreams"),
        )
    )

    # Combine
    result = (
        current
        .join(roots_per_table, on="table_name", how="left")
        .withColumn(
            "upstream_roots_hash",
            sha2(concat_ws("|", array_sort(col("root_upstreams"))), 256),
        )
    )

    return result
