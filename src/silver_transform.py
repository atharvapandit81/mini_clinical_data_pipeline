"""Shared Silver engine: dedup, quarantine, HIPAA Safe Harbor + HMAC, Delta MERGE INTO.

Zero source-specific branching: both CSV and FHIR Bronze feeds flow through these exact
same transformation and governance functions.
"""

from __future__ import annotations

import hashlib
import hmac
from datetime import datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.config import DELTA_DIR, get_phi_hash_salt


def compute_salted_hmac_udf(salt: str):
    """Deterministic salted HMAC-SHA256 tokenizer for cross-table joins on SSN/MRN.

    Why NOT plain SHA-256? SSNs only have 10^9 possibilities, so unsalted hashes can be
    cracked in seconds via lookup tables. HMAC requires the secret salt from Secrets Manager.
    """
    salt_bytes = salt.encode("utf-8")

    def _tokenize(value: str | None) -> str | None:
        if value is None or not value.strip():
            return None
        digest = hmac.new(salt_bytes, value.strip().encode("utf-8"), hashlib.sha256).hexdigest()
        return f"tok_{digest[:24]}"

    return F.udf(_tokenize, StringType())


def transform_patients_to_silver(
    df_bronze: DataFrame,
    reference_year: int = 2026,
    salt: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Split Bronze patients into (clean_deidentified_silver, quarantined_rows)."""
    salt_val = salt if salt is not None else get_phi_hash_salt()
    hmac_udf = compute_salted_hmac_udf(salt_val)

    quarantine = df_bronze.filter(F.col("patient_id").isNull()).withColumn(
        "quarantine_reason", F.lit("NULL_PATIENT_ID")
    )

    valid = df_bronze.filter(F.col("patient_id").isNotNull())
    dedup_win = Window.partitionBy("source_id", "patient_id").orderBy(
        F.col("updated_at").desc_nulls_last(), F.col("batch_id").desc()
    )
    latest = valid.withColumn("_rn", F.row_number().over(dedup_win)).filter(F.col("_rn") == 1).drop("_rn")

    birth_year_expr = F.year(F.to_date(F.col("birthdate")))
    age_expr = F.lit(reference_year) - birth_year_expr

    # Single select() projection — zero chained .withColumn() loops.
    silver = latest.select(
        F.col("source_id"),
        F.col("source_format"),
        F.col("patient_id"),
        hmac_udf(F.col("ssn")).alias("ssn_token"),
        birth_year_expr.alias("birth_year"),
        F.when(age_expr > 89, F.lit("90+"))
         .when(age_expr.isNotNull(), age_expr.cast("string"))
         .otherwise(F.lit(None))
         .alias("age_band"),
        F.when(F.col("deathdate").isNotNull(), F.lit(True)).otherwise(F.lit(False)).alias("is_deceased"),
        F.col("gender"),
        F.col("race"),
        F.col("ethnicity"),
        F.col("state"),
        F.substring(F.col("zip_code"), 1, 3).alias("zip3"),
        F.col("_rescued_data").isNotNull().alias("has_schema_drift"),
        F.col("updated_at"),
        F.col("batch_id"),
    )
    return silver, quarantine


def transform_observations_to_silver(df_bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split Bronze observations into (clean_silver, quarantined_rows)."""
    bad_hr = (F.col("code") == "8867-4") & (
        F.col("value_numeric").isNotNull() & ((F.col("value_numeric") < 25.0) | (F.col("value_numeric") > 240.0))
    )
    quarantine_cond = F.col("patient_id").isNull() | F.col("observation_id").isNull() | bad_hr

    quarantine = df_bronze.filter(quarantine_cond).withColumn(
        "quarantine_reason",
        F.when(F.col("patient_id").isNull(), F.lit("NULL_PATIENT_ID"))
         .when(F.col("observation_id").isNull(), F.lit("NULL_OBSERVATION_ID"))
         .otherwise(F.lit("OUT_OF_RANGE_HEART_RATE")),
    )

    valid = df_bronze.filter(~quarantine_cond)
    dedup_win = Window.partitionBy("source_id", "observation_id").orderBy(
        F.col("updated_at").desc_nulls_last(), F.col("event_ts").desc_nulls_last(), F.col("batch_id").desc()
    )
    silver = (
        valid.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "source_id",
            "source_format",
            "observation_id",
            "patient_id",
            "encounter_id",
            "code",
            "description",
            "value_raw",
            "value_numeric",
            "units",
            "event_ts",
            "updated_at",
            "batch_id",
        )
    )
    return silver, quarantine


def merge_into_delta(
    spark: SparkSession,
    df_updates: DataFrame,
    target_path: str,
    merge_keys: list[str],
) -> None:
    """Idempotent Delta MERGE INTO on composite keys (safe for replays & lookback overlaps)."""
    if DeltaTable.isDeltaTable(spark, target_path):
        target = DeltaTable.forPath(spark, target_path)
        cond = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
        (
            target.alias("t")
            .merge(df_updates.alias("s"), cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df_updates.write.format("delta").mode("overwrite").save(target_path)


def run_silver_entity(
    spark: SparkSession,
    entity: str,
    df_batch: DataFrame,
    delta_root: Path = DELTA_DIR,
) -> tuple[int, int]:
    """Transform and MERGE one batch for either `patients` or `observations`."""
    if entity == "patients":
        silver_df, quarantine_df = transform_patients_to_silver(df_batch)
        merge_keys = ["source_id", "patient_id"]
    elif entity == "observations":
        silver_df, quarantine_df = transform_observations_to_silver(df_batch)
        merge_keys = ["source_id", "observation_id"]
    else:
        raise ValueError(f"Unsupported entity: {entity}")

    silver_path = str(delta_root / "silver" / entity)
    quarantine_path = str(delta_root / "quarantine" / entity)

    merge_into_delta(spark, silver_df, silver_path, merge_keys)
    q_count = quarantine_df.count()
    if q_count > 0:
        quarantine_df.write.format("delta").mode("append").save(quarantine_path)

    return silver_df.count(), q_count
