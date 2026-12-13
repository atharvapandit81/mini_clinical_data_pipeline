"""Tests for the generic config-driven CSV adapter and FHIR R4 Bundle adapter."""

from __future__ import annotations

import json
from pathlib import Path

from src.adapters.csv_adapter import read_csv_canonical
from src.adapters.fhir_adapter import read_fhir_patients
from src.config import CANONICAL_OBSERVATION_BRONZE_SCHEMA, CANONICAL_PATIENT_BRONZE_SCHEMA


def test_csv_adapter_rescues_schema_drift_and_preserves_leading_zero_zip(spark, tmp_path: Path):
    csv_file = tmp_path / "patients.csv"
    csv_file.write_text(
        "Id,BIRTHDATE,DEATHDATE,SSN,GENDER,RACE,ETHNICITY,STATE,ZIP,FIRST,updated_at,patient_ssn_notes\n"
        "p1,1989-05-25,,999-11-2222,M,white,nonhispanic,Massachusetts,01013,Jose,2026-12-02T12:00:00Z,LEAK_RISK\n",
        encoding="utf-8",
    )

    df = read_csv_canonical(
        spark,
        str(csv_file),
        entity="patients",
        source_id="hospital_a",
        batch_id="day2",
        column_map={
            "patient_id": "Id",
            "birthdate": "BIRTHDATE",
            "deathdate": "DEATHDATE",
            "ssn": "SSN",
            "gender": "GENDER",
            "race": "RACE",
            "ethnicity": "ETHNICITY",
            "state": "STATE",
            "zip_code": "ZIP",
            "updated_at": "updated_at",
        },
        known_source_cols=["FIRST"],
    )
    row = df.first()

    assert "patient_ssn_notes" not in df.columns
    assert row["zip_code"] == "01013"
    assert row["_rescued_data"] is not None
    assert "LEAK_RISK" in row["_rescued_data"]
    assert "Jose" not in row["_rescued_data"]  # Known excluded column is NOT flagged as drift
    assert set(df.columns) == {f.name for f in CANONICAL_PATIENT_BRONZE_SCHEMA.fields}


def test_csv_adapter_onboards_different_hospital_with_zero_python_changes(spark, tmp_path: Path):
    """Hospital C uses renamed columns, omits deathdate & ssn, encodes SEX as 1/2, and adds an extra column."""
    csv_file = tmp_path / "hospital_c_patients.csv"
    csv_file.write_text(
        "PAT_MRN,DOB,SEX,ST_CODE,POSTAL,LAST_MOD_DT,vendor_internal_flag\n"
        "MRN-42,1975-08-20,2,TX,77002,12/02/2026 14:30:00,EXTRA_VAL\n",
        encoding="utf-8",
    )

    df = read_csv_canonical(
        spark,
        str(csv_file),
        entity="patients",
        source_id="hospital_c",
        batch_id="day2",
        column_map={
            "patient_id": "PAT_MRN",
            "birthdate": "DOB",
            "gender": "SEX",
            "state": "ST_CODE",
            "zip_code": "POSTAL",
            "updated_at": "LAST_MOD_DT",
        },
        value_maps={"gender": {"1": "M", "2": "F"}},
        timestamp_formats={"updated_at": "MM/dd/yyyy HH:mm:ss"},
    )
    row = df.first()

    assert row["patient_id"] == "MRN-42"
    assert row["gender"] == "F"
    assert row["deathdate"] is None  # Missing column safely filled with NULL
    assert row["ssn"] is None
    assert row["zip_code"] == "77002"
    assert row["updated_at"].year == 2026
    assert "EXTRA_VAL" in row["_rescued_data"]
    assert set(df.columns) == {f.name for f in CANONICAL_PATIENT_BRONZE_SCHEMA.fields}


def test_csv_adapter_handles_observations_entity_generically(spark, tmp_path: Path):
    csv_file = tmp_path / "obs.csv"
    csv_file.write_text(
        "OBS_ID,PAT_ID,ENC_ID,LOINC,LABEL,READING,UNIT,OBS_TS,LOAD_TS\n"
        "o1,p1,e1,8867-4,Heart rate,72,/min,2026-12-01T10:00:00Z,2026-12-01T10:05:00Z\n",
        encoding="utf-8",
    )

    df = read_csv_canonical(
        spark,
        str(csv_file),
        entity="observations",
        source_id="hospital_c_obs",
        batch_id="day1",
        column_map={
            "observation_id": "OBS_ID",
            "patient_id": "PAT_ID",
            "encounter_id": "ENC_ID",
            "code": "LOINC",
            "description": "LABEL",
            "value_raw": "READING",
            "value_numeric": "READING",
            "units": "UNIT",
            "event_ts": "OBS_TS",
            "updated_at": "LOAD_TS",
        },
    )
    row = df.first()

    assert row["observation_id"] == "o1"
    assert row["value_numeric"] == 72.0
    assert set(df.columns) == {f.name for f in CANONICAL_OBSERVATION_BRONZE_SCHEMA.fields}


def test_fhir_adapter_flattens_bundle_into_canonical_schema(spark, tmp_path: Path):
    bundle = {
        "resourceType": "Bundle",
        "type": "transaction",
        "entry": [
            {
                "resource": {
                    "resourceType": "Patient",
                    "id": "fhir-p1",
                    "gender": "female",
                    "birthDate": "1930-04-12",
                    "address": [{"state": "Texas", "postalCode": "77002"}],
                    "identifier": [
                        {
                            "type": {"coding": [{"code": "SS"}]},
                            "value": "999-88-7777",
                        }
                    ],
                }
            }
        ],
    }
    json_file = tmp_path / "patient_bundle.json"
    json_file.write_text(json.dumps(bundle), encoding="utf-8")

    df = read_fhir_patients(spark, str(json_file), source_id="hosp_b", batch_id="day1")
    row = df.first()

    assert row["patient_id"] == "fhir-p1"
    assert row["gender"] == "F"
    assert row["ssn"] == "999-88-7777"
    assert row["zip_code"] == "77002"
    assert set(df.columns) == {f.name for f in CANONICAL_PATIENT_BRONZE_SCHEMA.fields}
