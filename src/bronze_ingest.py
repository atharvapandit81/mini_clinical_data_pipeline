"""Metadata-driven Bronze ingestion runner with lookback watermark control table."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from src.adapters.csv_adapter import read_csv_canonical
from src.adapters.fhir_adapter import read_fhir_observations, read_fhir_patients
from src.config import DELTA_DIR, PROJECT_ROOT

WATERMARK_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("entity", StringType(), False),
    StructField("last_watermark", TimestampType(), True),
    StructField("last_batch_id", StringType(), True),
    StructField("rows_committed", LongType(), True),
    StructField("updated_at", TimestampType(), False),
])

FHIR_ADAPTER_REGISTRY: dict[str, Callable] = {
    "patients": read_fhir_patients,
    "observations": read_fhir_observations,
}


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    entity: str
    adapter: str
    path_pattern: str
    primary_key: str
    watermark_col: str
    lookback_minutes: int
    enabled: bool = True
    column_map: dict[str, str] = field(default_factory=dict)
    known_source_cols: list[str] = field(default_factory=list)
    value_maps: dict[str, dict[str, str]] = field(default_factory=dict)
    timestamp_formats: dict[str, str] = field(default_factory=dict)


def load_source_configs(config_path: Path | None = None) -> list[SourceConfig]:
    path = config_path or (PROJECT_ROOT / "config" / "sources.yml")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    return [SourceConfig(**item) for item in data["sources"] if item.get("enabled", True)]


def get_watermark(spark: SparkSession, watermark_path: str, source_id: str) -> datetime | None:
    if not DeltaTable.isDeltaTable(spark, watermark_path):
        return None
    row = (
        spark.read.format("delta")
        .load(watermark_path)
        .filter(F.col("source_id") == source_id)
        .select("last_watermark")
        .first()
    )
    return row["last_watermark"] if row else None


def commit_watermark(
    spark: SparkSession,
    watermark_path: str,
    source_id: str,
    entity: str,
    new_watermark: datetime,
    batch_id: str,
    rows_committed: int,
) -> None:
    """Atomically upsert watermark ONLY after downstream Silver MERGE succeeds."""
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    update_df = spark.createDataFrame(
        [(source_id, entity, new_watermark, batch_id, int(rows_committed), now_utc)],
        schema=WATERMARK_SCHEMA,
    )
    if DeltaTable.isDeltaTable(spark, watermark_path):
        target = DeltaTable.forPath(spark, watermark_path)
        (
            target.alias("t")
            .merge(update_df.alias("s"), "t.source_id = s.source_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        update_df.write.format("delta").mode("overwrite").save(watermark_path)


def filter_with_lookback(
    df: DataFrame,
    watermark_col: str,
    last_watermark: datetime | None,
    lookback_minutes: int,
) -> DataFrame:
    """Apply overlap lookback window so late/uncommitted rows are never silently skipped."""
    if last_watermark is None:
        return df
    cutoff = last_watermark - timedelta(minutes=lookback_minutes)
    return df.filter(F.col(watermark_col).isNull() | (F.col(watermark_col) >= F.lit(cutoff)))


BATCH_DEFAULT_TS = {
    "day1": "2026-12-01T10:00:00Z",
    "day2": "2026-12-02T12:00:00Z",
}


def read_source_via_adapter(spark: SparkSession, src: SourceConfig, input_path: str, batch_id: str) -> DataFrame:
    if src.adapter == "csv":
        return read_csv_canonical(
            spark=spark,
            path=input_path,
            entity=src.entity,
            source_id=src.source_id,
            batch_id=batch_id,
            column_map=src.column_map,
            known_source_cols=src.known_source_cols,
            value_maps=src.value_maps,
            timestamp_formats=src.timestamp_formats,
        )
    if src.adapter == "fhir_bundle":
        adapter_fn = FHIR_ADAPTER_REGISTRY[src.entity]
        batch_ts = BATCH_DEFAULT_TS.get(batch_id, "2026-12-01T10:00:00Z")
        return adapter_fn(spark, input_path, source_id=src.source_id, batch_id=batch_id, batch_ts=batch_ts)
    raise ValueError(f"Unsupported adapter: {src.adapter}")


def ingest_source_to_bronze(
    spark: SparkSession,
    src: SourceConfig,
    batch_id: str,
    delta_root: Path = DELTA_DIR,
) -> tuple[DataFrame, datetime | None]:
    """Read one source via its thin adapter, apply lookback filter, and append to Bronze Delta."""
    input_path = str(PROJECT_ROOT / src.path_pattern.format(batch=batch_id))
    df = read_source_via_adapter(spark, src, input_path, batch_id)

    watermark_path = str(delta_root / "control" / "ingestion_watermarks")
    last_wm = get_watermark(spark, watermark_path, src.source_id)
    incremental_df = filter_with_lookback(df, src.watermark_col, last_wm, src.lookback_minutes)

    bronze_path = str(delta_root / "bronze" / src.entity)
    incremental_df.write.format("delta").mode("append").option("mergeSchema", "true").save(bronze_path)

    max_wm_row = incremental_df.agg(F.max(src.watermark_col).alias("max_wm")).first()
    candidate_wm = max_wm_row["max_wm"] if max_wm_row else None
    return incremental_df, candidate_wm
