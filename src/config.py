"""Central configuration, canonical Bronze schemas, and HMAC salt loader."""

from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_CSV_DIR = DATA_DIR / "raw" / "csv"
RAW_FHIR_DIR = DATA_DIR / "raw" / "fhir"
LANDING_DIR = DATA_DIR / "landing"
DELTA_DIR = DATA_DIR / "delta"

CANONICAL_PATIENT_BRONZE_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("source_format", StringType(), False),
    StructField("patient_id", StringType(), True),
    StructField("birthdate", StringType(), True),
    StructField("deathdate", StringType(), True),
    StructField("ssn", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("race", StringType(), True),
    StructField("ethnicity", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip_code", StringType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_rescued_data", StringType(), True),
    StructField("batch_id", StringType(), False),
])

CANONICAL_OBSERVATION_BRONZE_SCHEMA = StructType([
    StructField("source_id", StringType(), False),
    StructField("source_format", StringType(), False),
    StructField("observation_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("encounter_id", StringType(), True),
    StructField("code", StringType(), True),
    StructField("description", StringType(), True),
    StructField("value_raw", StringType(), True),
    StructField("value_numeric", DoubleType(), True),
    StructField("units", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("_rescued_data", StringType(), True),
    StructField("batch_id", StringType(), False),
])

# Registry consumed by the single generic CSV adapter.
CANONICAL_ENTITY_SCHEMAS: dict[str, StructType] = {
    "patients": CANONICAL_PATIENT_BRONZE_SCHEMA,
    "observations": CANONICAL_OBSERVATION_BRONZE_SCHEMA,
}


def get_phi_hash_salt() -> str:
    """Return HMAC secret salt from environment (mirrors AWS Secrets Manager)."""
    return os.environ.get("PHI_HASH_SALT", "dev-only-replace-with-secrets-manager")
