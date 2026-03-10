import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, lit, array_sort, concat_ws, sha2
from pyspark.sql.types import BooleanType, DoubleType, ArrayType, StringType


def system_table(name, schema_override=None):
    """Build fully qualified system table path from configurable catalog/schema.

    Args:
        name: Table name (e.g., "table_lineage", "information_schema.tables")
        schema_override: If set, overrides the schema portion.
            Use "" to skip schema (e.g., for "{catalog}.information_schema.tables").
    """
    spark = SparkSession.getActiveSession()
    catalog = spark.conf.get("pipeline.system_table_catalog", "system")
    if schema_override is not None:
        if schema_override == "":
            return f"{catalog}.{name}"
        return f"{catalog}.{schema_override}.{name}"
    schema = spark.conf.get("pipeline.system_table_schema", "access")
    return f"{catalog}.{schema}.{name}"


def get_exclude_tables():
    """Get list of tables to exclude from duplicate comparison.

    Reads from pipeline parameter 'pipeline.exclude_tables' which should be
    a JSON array string, e.g.: '["catalog.schema.table1", "catalog.schema.table2"]'
    Returns an empty list if the parameter is not set.
    """
    spark = SparkSession.getActiveSession()
    raw = spark.conf.get("pipeline.exclude_tables", "[]")
    return json.loads(raw)


def get_exclude_table_prefixes():
    """Get list of table name prefixes to exclude from metadata collection.

    Reads from pipeline parameter 'pipeline.exclude_table_prefixes' which should
    be a JSON array of prefix strings, e.g.: '["__materialization", "__apply_changes"]'

    Tables whose table_name starts with any of these prefixes will be
    excluded from bronze metadata (and consequently from all downstream layers).
    Returns an empty list if the parameter is not set.
    """
    spark = SparkSession.getActiveSession()
    raw = spark.conf.get("pipeline.exclude_table_prefixes", "[]")
    return json.loads(raw)


def three_part_name(catalog, schema, table):
    """Build three-part table name from columns."""
    return concat_ws(".", catalog, schema, table)


def compute_upstream_roots_hash(root_tables_col):
    """Compute a deterministic hash of sorted root upstream table names."""
    return sha2(concat_ws("|", array_sort(root_tables_col)), 256)


@udf(returnType=DoubleType())
def jaccard_similarity(set_a, set_b):
    """Compute Jaccard similarity between two sets (represented as arrays)."""
    if set_a is None or set_b is None:
        return 0.0
    a = set(set_a)
    b = set(set_b)
    if len(a) == 0 and len(b) == 0:
        return 1.0
    intersection = len(a & b)
    union = len(a | b)
    return float(intersection / union) if union > 0 else 0.0


@udf(returnType=DoubleType())
def column_name_overlap(cols_a, cols_b):
    """Compute overlap ratio of column names between two tables."""
    if cols_a is None or cols_b is None:
        return 0.0
    a = set(cols_a)
    b = set(cols_b)
    if len(a) == 0 and len(b) == 0:
        return 1.0
    intersection = len(a & b)
    union = len(a | b)
    return float(intersection / union) if union > 0 else 0.0


@udf(returnType=DoubleType())
def schema_similarity(schema_a, schema_b):
    """
    Compute schema similarity based on column name+type pairs.
    schema_a, schema_b: arrays of 'col_name:col_type' strings.
    """
    if schema_a is None or schema_b is None:
        return 0.0
    a = set(schema_a)
    b = set(schema_b)
    if len(a) == 0 and len(b) == 0:
        return 1.0
    intersection = len(a & b)
    union = len(a | b)
    return float(intersection / union) if union > 0 else 0.0
