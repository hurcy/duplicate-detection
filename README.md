# Dedup Ops — Medallion Duplicate Detection

A **Spark Declarative Pipeline (SDP)** that uses Unity Catalog metadata, lineage, and schema profiles to detect duplicate and near-duplicate tables across medallion layers (Bronze / Silver / Gold).

## Features

- **Metadata & lineage**: Reads UC `information_schema` and `system.access.table_lineage` / `column_lineage` (or configurable system table paths).
- **Duplicate candidates**: Detects pairs using schema similarity, column name overlap, and shared lineage root upstreams.
- **Scoring**: Computes a weighted duplication score (`dup_score`) and recommendation tier for dashboard review.
- **Configuration**: Parameterized system table catalog/schema (e.g. for secured or MV environments).
- **Exclusions**: Optional exclude list for tables to skip in comparison.

## Preview

![Dashboard example](dashboard_example.png)

## Directory Structure

```
dedup_ops/
├── pipeline.yaml              # Pipeline definition and parameters
├── dashboard/
│   └── dedup_dashboard.lvdash.json   # Lakeview AI/BI dashboard
├── explorations/
│   └── exploration_dedup_ops.py      # Exploration notebook (not part of pipeline)
├── transformations/           # SDP dataset transformations
│   ├── bronze_table_metadata_dedup_ops.py
│   ├── bronze_table_lineage_dedup_ops.py
│   ├── bronze_column_lineage_dedup_ops.py
│   ├── silver_schema_profile_dedup_ops.py
│   ├── silver_lineage_flat_dedup_ops.py
│   ├── silver_column_lineage_flat_dedup_ops.py
│   ├── silver_dup_candidates_dedup_ops.py
│   └── gold_dup_score_dedup_ops.py
├── utilities/
│   └── utils.py               # System table path helper, exclude list, UDFs
└── doc/                       # Additional documentation (local)
```

## Data Flow (Medallion Layers)

| Layer  | Dataset                         | Description |
|--------|---------------------------------|-------------|
| Bronze | `bronze_table_metadata_dedup_ops`  | Table/column metadata from UC `information_schema` |
| Bronze | `bronze_table_lineage_dedup_ops`   | Table lineage from configurable system table |
| Bronze | `bronze_column_lineage_dedup_ops`  | Column lineage from configurable system table |
| Silver | `silver_schema_profile_dedup_ops`  | Per-table schema profile (column count, hashes, signature) |
| Silver | `silver_lineage_flat_dedup_ops`    | Flattened lineage and root upstream computation |
| Silver | `silver_column_lineage_flat_dedup_ops` | Flattened column lineage |
| Silver | `silver_dup_candidates_dedup_ops`  | Duplicate candidate pairs (schema/lineage/column signals); respects `pipeline.exclude_tables` |
| Gold   | `gold_dup_score_dedup_ops`         | Weighted duplication score and recommendation tier |

## Duplication Score (Gold)

```
dup_score = schema_sim           × 0.35   (schema name+type similarity)
          + col_name_overlap     × 0.25   (column name overlap ratio)
          + lineage_root_overlap × 0.30   (shared lineage roots)
          + exact_schema_match   × 0.10   (bonus for identical schema)
```

| Score   | Recommendation              |
|---------|-----------------------------|
| ≥ 0.8   | HIGH - Likely Duplicate     |
| ≥ 0.5   | MEDIUM - Review Recommended |
| &lt; 0.5 | LOW - Possible Overlap       |

## Pipeline Parameters

Configured in `pipeline.yaml` (or pipeline `configuration`):

| Parameter                         | Default    | Description |
|----------------------------------|------------|-------------|
| `pipeline.system_table_catalog`   | `"system"` | System table catalog (e.g. `system_ws` for secured env) |
| `pipeline.system_table_schema`    | `"access"` | System table schema (e.g. `default` for MV) |
| `pipeline.exclude_tables`         | `"[]"`     | JSON array of full table names to exclude from comparison |

## Utilities (`utilities/utils.py`)

- **`system_table(name, schema_override=None)`** — Builds fully qualified system table path from pipeline config.
- **`get_exclude_tables()`** — Parses `pipeline.exclude_tables` JSON array.
- **UDFs**: `jaccard_similarity`, `column_name_overlap`, `schema_similarity` for similarity metrics.

## Deployment

1. **Upload** `dashboard/`, `explorations/`, `transformations/`, `utilities/` to the workspace (e.g. `/Workspace/Users/<user>/dedup_ops`).
2. **Create the Lakeflow pipeline** with the same `root_path` and `libraries` glob for `transformations/**`.
3. **Run**: `databricks pipelines start-update <pipeline_id>` (use `--validate-only` for a dry run).

See `doc/DEPLOYMENT.md` for step-by-step commands and `doc/CLAUDE.md` for full design and conventions.

## Execution Notes

- One dataset per file; file naming: `<layer>_<dataset_name>_dedup_ops.py`.
- Do not use `spark` at module level; use it only inside `@dp.table` functions or via `SparkSession.getActiveSession()`.
- Pipeline target: Unity Catalog catalog/schema defined in `pipeline.yaml` (e.g. `hurcy_ws_catalog.default`).

## Out of Scope (v1)

- Automatic delete/merge/rename of tables.
- ML-based semantic similarity (v1 is rule- and statistics-based).
