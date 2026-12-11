"""Tests for thin CSV and FHIR R4 Bronze adapters."""

from __future__ import annotations

import json
from pathlib import Path

from src.adapters.csv_adapter import read_csv_patients
from src.adapters.fhir_adapter import read_fhir_patients
from src.config import CANONICAL_PATIENT_BRONZE_SCHEMA


def test_csv_adapter_rescues_schema_drift_and_preserves_leading_zero_zip(spark, tmp_path: Path):
    csv_file = tmp_path / "patients.csv"
    csv_file.write_text(
        "Id,BIRTHDATE,DEATHDATE,SSN,GENDER,RACE,ETHNICITY,STATE,ZIP,updated_at,patient_ssn_notes\n"
        "p1,1989-05-25,,999-11-2222,M,white,nonhispanic,Massachusetts,01013,2026-12-02T12:00:00Z,LEAK_RISK\n",
        encoding="utf-8",
    )

    df = read_csv_patients(spark, str(csv_file), source_id="hosp_a", batch_id="day2")
    row = df.first()

    assert "patient_ssn_notes" not in df.columns
    assert row["zip_code"] == "01013"
    assert row["_rescued_data"] is not None
    assert "LEAK_RISK" in row["_rescued_data"]
    assert set(df.columns) == {f.name for f in CANONICAL_PATIENT_BRONZE_SCHEMA.fields}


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
