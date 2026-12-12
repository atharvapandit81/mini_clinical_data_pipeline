"""Single generic, metadata-driven Bronze adapter for ANY flat CSV feed.

Initial design note:
We originally had separate `read_csv_patients` and `read_csv_observations` functions with
hardcoded Synthea column names ("Id", "BIRTHDATE", "SSN", etc.). That meant onboarding a
new hospital with renamed/missing/extra columns required editing Python code.

This refactored adapter eliminates that coupling:
- Column renames live in `config/sources.yml` (`column_map`).
- Missing canonical columns are safely emitted as typed NULLs.
- Unexpected extra columns (not in `column_map` or `known_source_cols`) are captured
  automatically inside `_rescued_data` JSON without leaking into Silver/Gold.
- Optional value normalization (e.g., `gender: {"1": "M", "2": "F"}`) and custom
  timestamp formats (`timestamp_formats`) are also driven by YAML config.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, TimestampType

from src.config import CANONICAL_ENTITY_SCHEMAS

METADATA_COLS = {"source_id", "source_format", "_rescued_data", "batch_id"}


def _build_rescued_data_expr(raw_cols: list[str], allowed_raw_cols: set[str]) -> Column:
    """Bundle any unmapped/unexpected raw CSV columns into a JSON string."""
    extra_cols = [c for c in raw_cols if c not in allowed_raw_cols]
    if not extra_cols:
        return F.lit(None).cast("string")

    rescued_json = F.to_json(F.struct(*[F.col(c).alias(c) for c in extra_cols]))
    any_present = F.col(extra_cols[0]).isNotNull() & (F.trim(F.col(extra_cols[0])) != "")
    for col_name in extra_cols[1:]:
        any_present = any_present | (F.col(col_name).isNotNull() & (F.trim(F.col(col_name)) != ""))
    return F.when(any_present, rescued_json).otherwise(F.lit(None)).cast("string")


def _apply_value_map(expr: Column, mapping: dict[str, str] | None) -> Column:
    if not mapping:
        return expr
    upper_expr = F.upper(expr)
    mapped_expr = upper_expr
    for raw_val, canonical_val in reversed(list(mapping.items())):
        mapped_expr = F.when(upper_expr == F.lit(raw_val.upper()), F.lit(canonical_val)).otherwise(mapped_expr)
    return mapped_expr


def read_csv_canonical(
    spark: SparkSession,
    path: str,
    entity: str,
    source_id: str,
    batch_id: str,
    column_map: dict[str, str],
    known_source_cols: list[str] | None = None,
    value_maps: dict[str, dict[str, str]] | None = None,
    timestamp_formats: dict[str, str] | None = None,
) -> DataFrame:
    """Read ANY hospital CSV and project it into the canonical Bronze entity schema."""
    target_schema = CANONICAL_ENTITY_SCHEMAS[entity]
    raw = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(path)
    raw_col_set = set(raw.columns)

    allowed_raw_cols = set(column_map.values()) | set(known_source_cols or [])
    rescued_expr = _build_rescued_data_expr(raw.columns, allowed_raw_cols)
    val_maps = value_maps or {}
    ts_formats = timestamp_formats or {}

    projections: list[Column] = []
    for field in target_schema.fields:
        name = field.name
        if name == "source_id":
            projections.append(F.lit(source_id).alias(name))
        elif name == "source_format":
            projections.append(F.lit("csv").alias(name))
        elif name == "_rescued_data":
            projections.append(rescued_expr.alias(name))
        elif name == "batch_id":
            projections.append(F.lit(batch_id).alias(name))
        else:
            raw_name = column_map.get(name)
            if raw_name is None or raw_name not in raw_col_set:
                # Missing optional column -> safe typed NULL instead of crashing!
                projections.append(F.lit(None).cast(field.dataType).alias(name))
            elif isinstance(field.dataType, TimestampType):
                fmt = ts_formats.get(name)
                ts_expr = F.to_timestamp(F.col(raw_name), fmt) if fmt else F.to_timestamp(F.col(raw_name))
                projections.append(ts_expr.alias(name))
            elif isinstance(field.dataType, DoubleType):
                projections.append(F.expr(f"try_cast(`{raw_name}` as double)").alias(name))
            else:
                base_expr = F.nullif(F.trim(F.col(raw_name)), F.lit(""))
                if name in val_maps:
                    base_expr = _apply_value_map(base_expr, val_maps[name])
                elif name == "gender":
                    base_expr = F.upper(base_expr)
                projections.append(base_expr.cast(field.dataType).alias(name))

    # Single select() projection — zero chained .withColumn() loops.
    return raw.select(*projections)
