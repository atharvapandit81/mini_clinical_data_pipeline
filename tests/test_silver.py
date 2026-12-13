"""Tests for shared Silver transformations, deduplication, HIPAA Safe Harbor & HMAC."""

from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.testing.utils import assertDataFrameEqual

from src.config import CANONICAL_OBSERVATION_BRONZE_SCHEMA, CANONICAL_PATIENT_BRONZE_SCHEMA
from src.silver_transform import transform_observations_to_silver, transform_patients_to_silver


@pytest.mark.parametrize("source_format", ["csv", "fhir_r4"])
def test_patients_dedup_quarantine_and_safe_harbor(spark, source_format: str):
    rows = [
        ("hosp_x", source_format, "p1", "1985-03-14", None, "999-11-2222", "M", "white", "nonhispanic", "Texas", "77002", datetime(2026, 12, 1, 10, 0), None, "day1"),
        ("hosp_x", source_format, "p1", "1985-03-14", None, "999-11-2222", "M", "white", "nonhispanic", "Massachusetts", "01013", datetime(2026, 12, 2, 10, 0), '{"x":"1"}', "day2"),
        ("hosp_x", source_format, "p2", "1925-01-01", None, "999-33-4444", "F", "asian", "nonhispanic", "California", "94105", datetime(2026, 12, 2, 10, 0), None, "day2"),
        ("hosp_x", source_format, None, "1990-06-06", None, "999-55-6666", "M", "white", "hispanic", "Texas", "77002", datetime(2026, 12, 2, 10, 0), None, "day2"),
    ]
    df = spark.createDataFrame(rows, schema=CANONICAL_PATIENT_BRONZE_SCHEMA)

    silver, quarantine = transform_patients_to_silver(df, reference_year=2026, salt="unit-test-salt")

    # Raw PII must never appear in Silver
    for raw_col in ("ssn", "birthdate", "deathdate", "zip_code"):
        assert raw_col not in silver.columns

    assert quarantine.count() == 1
    assert quarantine.first()["quarantine_reason"] == "NULL_PATIENT_ID"

    silver_rows = {r["patient_id"]: r for r in silver.collect()}
    assert len(silver_rows) == 2

    # Dedup kept latest row for p1 (Massachusetts / ZIP3=010 / drift flag=True)
    assert silver_rows["p1"]["state"] == "Massachusetts"
    assert silver_rows["p1"]["zip3"] == "010"
    assert silver_rows["p1"]["has_schema_drift"] is True
    assert silver_rows["p1"]["ssn_token"].startswith("tok_")

    # Safe Harbor top-coding: 2026 - 1925 = 101 -> "90+"
    assert silver_rows["p2"]["age_band"] == "90+"


def test_salted_hmac_changes_with_secret_salt(spark):
    rows = [
        ("hosp_x", "csv", "p1", "1990-01-01", None, "999-11-2222", "M", None, None, "TX", "77002", datetime(2026, 12, 1, 10, 0), None, "day1"),
    ]
    df = spark.createDataFrame(rows, schema=CANONICAL_PATIENT_BRONZE_SCHEMA)

    tok_a = transform_patients_to_silver(df, salt="salt-A")[0].first()["ssn_token"]
    tok_b = transform_patients_to_silver(df, salt="salt-B")[0].first()["ssn_token"]
    tok_a_repeat = transform_patients_to_silver(df, salt="salt-A")[0].first()["ssn_token"]

    assert tok_a == tok_a_repeat  # Deterministic for joins
    assert tok_a != tok_b         # Secret-dependent against lookup tables


def test_observations_quarantine_bad_hr_and_null_patient(spark):
    rows = [
        ("hosp_x", "csv", "o1", "p1", "e1", "8867-4", "Heart rate", "72", 72.0, "/min", datetime(2026, 12, 1, 10, 0), datetime(2026, 12, 1, 10, 1), None, "day1"),
        ("hosp_x", "csv", "o2", "p1", "e1", "8867-4", "Heart rate", "999", 999.0, "/min", datetime(2026, 12, 1, 10, 5), datetime(2026, 12, 1, 10, 6), None, "day1"),
        ("hosp_x", "csv", "o3", None, "e1", "8867-4", "Heart rate", "70", 70.0, "/min", datetime(2026, 12, 1, 10, 6), datetime(2026, 12, 1, 10, 7), None, "day1"),
    ]
    df = spark.createDataFrame(rows, schema=CANONICAL_OBSERVATION_BRONZE_SCHEMA)

    silver, quarantine = transform_observations_to_silver(df)

    expected_silver = df.filter("observation_id = 'o1'").drop("_rescued_data")
    assertDataFrameEqual(silver, expected_silver)

    reasons = {r["observation_id"]: r["quarantine_reason"] for r in quarantine.collect()}
    assert reasons == {
        "o2": "OUT_OF_RANGE_HEART_RATE",
        "o3": "NULL_PATIENT_ID",
    }
