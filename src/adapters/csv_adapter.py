"""Thin Bronze adapter for flat relational CSV drops (Synthea EHR export style).

Responsibilities:
- Read CSV with header as strings (safe against silent type coercion / leading-zero ZIP loss).
- Capture any unexpected schema-drift columns into `_rescued_data` JSON instead of
  exposing unvetted columns downstream.
- Project into the canonical Bronze Patient / Observation contract.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import OBSERVATION_ALLOWED_COLS, PATIENT_ALLOWED_COLS


def _attach_rescued_data(df: DataFrame, allowed_cols: set[str]) -> DataFrame:
    """Bundle any unexpected columns into a single JSON string `_rescued_data`."""
    extra_cols = [c for c in df.columns if c not in allowed_cols]
    if not extra_cols:
        return df.withColumn("_rescued_data", F.lit(None).cast("string"))

    rescued_expr = F.to_json(F.struct(*[F.col(c).alias(c) for c in extra_cols]))
    # Replace empty-only JSON records cleanly by checking if any extra col is non-null/non-empty
    non_empty = [
        (F.col(c).isNotNull() & (F.trim(F.col(c)) != ""))
        for c in extra_cols
    ]
    any_present = non_empty[0]
    for cond in non_empty[1:]:
        any_present = any_present | cond

    return df.withColumn("_rescued_data", F.when(any_present, rescued_expr).otherwise(F.lit(None)))


def read_csv_patients(
    spark: SparkSession,
    path: str,
    source_id: str,
    batch_id: str,
) -> DataFrame:
    raw = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(path)
    df = _attach_rescued_data(raw, PATIENT_ALLOWED_COLS)

    return df.select(
        F.lit(source_id).alias("source_id"),
        F.lit("csv").alias("source_format"),
        F.nullif(F.trim(F.col("Id")), F.lit("")).alias("patient_id"),
        F.nullif(F.trim(F.col("BIRTHDATE")), F.lit("")).alias("birthdate"),
        F.nullif(F.trim(F.col("DEATHDATE")), F.lit("")).alias("deathdate"),
        F.nullif(F.trim(F.col("SSN")), F.lit("")).alias("ssn"),
        F.upper(F.nullif(F.trim(F.col("GENDER")), F.lit(""))).alias("gender"),
        F.nullif(F.trim(F.col("RACE")), F.lit("")).alias("race"),
        F.nullif(F.trim(F.col("ETHNICITY")), F.lit("")).alias("ethnicity"),
        F.nullif(F.trim(F.col("STATE")), F.lit("")).alias("state"),
        F.nullif(F.trim(F.col("ZIP")), F.lit("")).alias("zip_code"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.col("_rescued_data").cast("string").alias("_rescued_data"),
        F.lit(batch_id).alias("batch_id"),
    )


def read_csv_observations(
    spark: SparkSession,
    path: str,
    source_id: str,
    batch_id: str,
) -> DataFrame:
    raw = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(path)
    df = _attach_rescued_data(raw, OBSERVATION_ALLOWED_COLS)

    return df.select(
        F.lit(source_id).alias("source_id"),
        F.lit("csv").alias("source_format"),
        F.nullif(F.trim(F.col("observation_id")), F.lit("")).alias("observation_id"),
        F.nullif(F.trim(F.col("PATIENT")), F.lit("")).alias("patient_id"),
        F.nullif(F.trim(F.col("ENCOUNTER")), F.lit("")).alias("encounter_id"),
        F.nullif(F.trim(F.col("CODE")), F.lit("")).alias("code"),
        F.nullif(F.trim(F.col("DESCRIPTION")), F.lit("")).alias("description"),
        F.nullif(F.trim(F.col("VALUE")), F.lit("")).alias("value_raw"),
        F.expr("try_cast(VALUE as double)").alias("value_numeric"),
        F.nullif(F.trim(F.col("UNITS")), F.lit("")).alias("units"),
        F.to_timestamp(F.col("DATE")).alias("event_ts"),
        F.col("_rescued_data").cast("string").alias("_rescued_data"),
        F.lit(batch_id).alias("batch_id"),
    )
