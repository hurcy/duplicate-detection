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

# COMMAND ----------

# MAGIC %md
# MAGIC #### Workload Impact Analysis
# MAGIC For each duplicate pair, shows how many jobs, pipelines, and queries reference each table.

# COMMAND ----------

display(
    spark.sql("""
        SELECT table_a, table_b, dup_score, workload_impact_score, action_status,
               recommendation, total_workload_a, total_workload_b,
               suggested_delete_candidate, total_combined_impact
        FROM gold_dup_impact_dedup_ops
        ORDER BY dup_score DESC, total_combined_impact DESC
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Workload References per Table
# MAGIC Summary of jobs, pipelines, and queries referencing each table.

# COMMAND ----------

display(
    spark.sql("""
        SELECT table_name, job_count, pipeline_count, query_count,
               notebook_count, total_workload_count
        FROM silver_workload_impact_dedup_ops
        WHERE total_workload_count > 0
        ORDER BY total_workload_count DESC
        LIMIT 50
    """)
)
