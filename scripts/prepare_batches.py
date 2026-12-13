"""Prepare realistic Day 1 baseline + chaos-injected Day 2 delta batches from Synthea.

Reads raw files from data/raw/{csv,fhir}/ and writes into data/landing/{day1,day2}/.
Zero modification to raw files.
"""

from __future__ import annotations

import csv
import shutil
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_CSV = PROJECT_ROOT / "data" / "raw" / "csv"
RAW_FHIR = PROJECT_ROOT / "data" / "raw" / "fhir"
LANDING = PROJECT_ROOT / "data" / "landing"


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def prepare_patients() -> None:
    src = RAW_CSV / "patients.csv"
    with src.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        base_fields = list(reader.fieldnames or [])
        all_rows = list(reader)

    split = int(len(all_rows) * 0.8)
    day1_rows = []
    for row in all_rows[:split]:
        r = dict(row)
        r["updated_at"] = "2026-12-01T10:00:00Z"
        day1_rows.append(r)

    day1_fields = base_fields + ["updated_at"]
    _write_csv(LANDING / "day1" / "csv" / "patients.csv", day1_fields, day1_rows)

    # Chaos-injected Day 2 delta:
    # 1. Brand-new patients
    day2_rows = []
    for row in all_rows[split:]:
        r = dict(row)
        r["updated_at"] = "2026-12-02T12:00:00Z"
        r["patient_ssn_notes"] = ""
        day2_rows.append(r)

    # 2. Updated existing patient (tests idempotent MERGE upsert)
    updated_pat = dict(all_rows[0])
    updated_pat["ZIP"] = "77002"
    updated_pat["STATE"] = "Texas"
    updated_pat["updated_at"] = "2026-12-02T12:05:00Z"
    updated_pat["patient_ssn_notes"] = "SHOULD_NOT_LEAK_TO_GOLD"
    day2_rows.append(updated_pat)

    # 3. Duplicate key with older timestamp (tests dedup keeps latest)
    stale_dup = dict(all_rows[0])
    stale_dup["ZIP"] = "99999"
    stale_dup["updated_at"] = "2026-12-02T08:00:00Z"
    stale_dup["patient_ssn_notes"] = "STALE_DUPLICATE"
    day2_rows.append(stale_dup)

    # 4. Late-arriving row inside lookback window (10 min before Day 1 max)
    late_pat = dict(all_rows[1])
    late_pat["STATE"] = "California"
    late_pat["updated_at"] = "2026-12-01T09:55:00Z"
    late_pat["patient_ssn_notes"] = ""
    day2_rows.append(late_pat)

    # 5. NULL primary key (must be quarantined, never dropped silently)
    null_pat = dict(all_rows[2])
    null_pat["Id"] = ""
    null_pat["updated_at"] = "2026-12-02T12:10:00Z"
    null_pat["patient_ssn_notes"] = "BAD_NULL_ID"
    day2_rows.append(null_pat)

    # Unexpected schema-drift column added in Day 2!
    day2_fields = base_fields + ["updated_at", "patient_ssn_notes"]
    _write_csv(LANDING / "day2" / "csv" / "patients.csv", day2_fields, day2_rows)
    print(f"Prepared patients: day1={len(day1_rows)}, day2={len(day2_rows)} (with drift + chaos)")


def prepare_observations(max_rows: int = 25000) -> None:
    src = RAW_CSV / "observations.csv"
    with src.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        base_fields = list(reader.fieldnames or [])
        all_rows = []
        for idx, row in enumerate(reader):
            if idx >= max_rows:
                break
            r = dict(row)
            r["observation_id"] = f"csv_obs_{idx:06d}"
            all_rows.append(r)

    fields = base_fields + ["observation_id", "updated_at"]
    split = int(len(all_rows) * 0.8)
    day1_rows = []
    for row in all_rows[:split]:
        r = dict(row)
        r["updated_at"] = "2026-12-01T10:00:00Z"
        day1_rows.append(r)

    day2_rows = []
    for row in all_rows[split:]:
        r = dict(row)
        r["updated_at"] = "2026-12-02T12:00:00Z"
        day2_rows.append(r)

    # Inject duplicate + late-arriving row (inside 10-min lookback) + NULL patient_id + bad HR (999 bpm)
    dup_obs = dict(all_rows[0])
    dup_obs["updated_at"] = "2026-12-01T09:55:00Z"
    day2_rows.append(dup_obs)

    null_obs = dict(all_rows[1])
    null_obs["PATIENT"] = ""
    null_obs["observation_id"] = "csv_obs_bad_null"
    null_obs["updated_at"] = "2026-12-02T12:05:00Z"
    day2_rows.append(null_obs)

    bad_hr = dict(all_rows[2])
    bad_hr["observation_id"] = "csv_obs_bad_hr"
    bad_hr["CODE"] = "8867-4"
    bad_hr["DESCRIPTION"] = "Heart rate"
    bad_hr["VALUE"] = "999"
    bad_hr["UNITS"] = "/min"
    bad_hr["TYPE"] = "numeric"
    bad_hr["updated_at"] = "2026-12-02T12:10:00Z"
    day2_rows.append(bad_hr)

    _write_csv(LANDING / "day1" / "csv" / "observations.csv", fields, day1_rows)
    _write_csv(LANDING / "day2" / "csv" / "observations.csv", fields, day2_rows)
    print(f"Prepared observations: day1={len(day1_rows)}, day2={len(day2_rows)}")


def prepare_fhir_bundles(day1_count: int = 25, day2_count: int = 15) -> None:
    bundles = sorted(RAW_FHIR.glob("*.json"))
    d1_dir = LANDING / "day1" / "fhir"
    d2_dir = LANDING / "day2" / "fhir"
    if d1_dir.exists():
        shutil.rmtree(d1_dir)
    if d2_dir.exists():
        shutil.rmtree(d2_dir)
    d1_dir.mkdir(parents=True, exist_ok=True)
    d2_dir.mkdir(parents=True, exist_ok=True)

    for b in bundles[:day1_count]:
        shutil.copy2(b, d1_dir / b.name)

    # Overlap 1 bundle from day1 into day2 to verify idempotent FHIR MERGE.
    overlap = bundles[0]
    shutil.copy2(overlap, d2_dir / overlap.name)
    for b in bundles[day1_count : day1_count + day2_count]:
        shutil.copy2(b, d2_dir / b.name)

    print(f"Prepared FHIR bundles: day1={day1_count}, day2={day2_count + 1} (incl. 1 duplicate)")


def main() -> None:
    prepare_patients()
    prepare_observations()
    prepare_fhir_bundles()


if __name__ == "__main__":
    main()
