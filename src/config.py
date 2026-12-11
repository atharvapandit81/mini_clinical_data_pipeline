"""Central configuration, explicit schemas, and column allowlists."""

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

# Explicit allowlists protect Silver/Gold from blind schema evolution (HIPAA guard).
PATIENT_ALLOWED_COLS = {
    "Id", "BIRTHDATE", "DEATHDATE", "SSN", "DRIVERS", "PASSPORT",
    "PREFIX", "FIRST", "LAST", "SUFFIX", "MAIDEN", "MARITAL",
    "RACE", "ETHNICITY", "GENDER", "BIRTHPLACE", "ADDRESS",
    "CITY", "STATE", "COUNTY", "ZIP", "LAT", "LON",
    "HEALTHCARE_EXPENSES", "HEALTHCARE_COVERAGE", "updated_at",
}

OBSERVATION_ALLOWED_COLS = {
    "DATE", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION",
    "VALUE", "UNITS", "TYPE", "observation_id",
}

# Explicit Bronze schemas (zero inferSchema double-scans).
RAW_PATIENTS_CSV_SCHEMA = StructType([
    StructField("Id", StringType(), True),
    StructField("BIRTHDATE", StringType(), True),
    StructField("DEATHDATE", StringType(), True),
    StructField("SSN", StringType(), True),
    StructField("DRIVERS", StringType(), True),
    StructField("PASSPORT", StringType(), True),
    StructField("PREFIX", StringType(), True),
    StructField("FIRST", StringType(), True),
    StructField("LAST", StringType(), True),
    StructField("SUFFIX", StringType(), True),
    StructField("MAIDEN", StringType(), True),
    StructField("MARITAL", StringType(), True),
    StructField("RACE", StringType(), True),
    StructField("ETHNICITY", StringType(), True),
    StructField("GENDER", StringType(), True),
    StructField("BIRTHPLACE", StringType(), True),
    StructField("ADDRESS", StringType(), True),
    StructField("CITY", StringType(), True),
    StructField("STATE", StringType(), True),
    StructField("COUNTY", StringType(), True),
    StructField("ZIP", StringType(), True),
    StructField("LAT", StringType(), True),
    StructField("LON", StringType(), True),
    StructField("HEALTHCARE_EXPENSES", StringType(), True),
    StructField("HEALTHCARE_COVERAGE", StringType(), True),
    StructField("updated_at", StringType(), True),
])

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
    StructField("_rescued_data", StringType(), True),
    StructField("batch_id", StringType(), False),
])


def get_phi_hash_salt() -> str:
    """Return HMAC secret salt from environment (mirrors AWS Secrets Manager)."""
    return os.environ.get("PHI_HASH_SALT", "dev-only-replace-with-secrets-manager")
