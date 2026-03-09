# Databricks notebook source
# MAGIC %md
# MAGIC ### Dedup Ops - Exploration Notebook
# MAGIC
# MAGIC Use this notebook to explore duplicate detection results after running the pipeline.
# MAGIC
# MAGIC **Note**: This notebook is not executed as part of the pipeline.

# COMMAND ----------

import sys

sys.path.append("/Workspace/Users/cinyoung.hur@databricks.com/dedup_ops")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Top Duplicate Candidates (sorted by score)

# COMMAND ----------

display(
    spark.sql("""
        SELECT table_a, table_b, dup_score, recommendation,
               exact_schema_match, col_name_overlap, schema_sim,
               lineage_root_overlap, same_root_sources
        FROM gold_dup_score_dedup_ops
        ORDER BY dup_score DESC
        LIMIT 50
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Schema Profile Summary

# COMMAND ----------

display(
    spark.sql("""
        SELECT full_table_name, table_catalog, table_schema, table_name,
               column_count, table_type, table_owner
        FROM silver_schema_profile_dedup_ops
        ORDER BY table_catalog, table_schema, table_name
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Lineage Root Upstream Groups
# MAGIC Tables sharing the same root upstream sources (potential duplicates from same origin)

# COMMAND ----------

display(
    spark.sql("""
        SELECT table_name, root_upstreams, upstream_roots_hash
        FROM silver_lineage_flat_dedup_ops
        WHERE upstream_roots_hash IS NOT NULL
        ORDER BY upstream_roots_hash, table_name
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### HIGH Recommendation Pairs - Action Required

# COMMAND ----------

display(
    spark.sql("""
        SELECT table_a, table_b, dup_score, owner_a, owner_b,
               col_count_a, col_count_b, exact_schema_match
        FROM gold_dup_score_dedup_ops
        WHERE recommendation LIKE 'HIGH%'
        ORDER BY dup_score DESC
    """)
)
