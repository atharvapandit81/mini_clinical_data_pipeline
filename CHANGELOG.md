# Changelog

All notable changes to this clinical data platform are documented here.
This project follows a **`feature/* → dev → stage → main`** Git promotion flow with Pull Requests and automated GitHub Actions CI (`pytest` + syntax validation).

---

## [0.2.1] - 2026-12-13 (`feature/observation-system-watermark` → `dev` → `stage` → `main`)

### Fixed
- **Switched `observations` incremental watermark from clinical `event_ts` to system `updated_at`** (`config/sources.yml`, `src/config.py`, `src/adapters/fhir_adapter.py`, `src/bronze_ingest.py`, `src/silver_transform.py`, `scripts/prepare_batches.py`).
  - **Bug caught during local end-to-end execution:** Because Synthea orders observations by patient rather than chronologically, `day1` contained records dated up to `2020-04-28`. Watermarking on clinical `event_ts` caused `day2` to skip all historical observations from other patients dated earlier than `2020-04-28` (`silver_merged=0`).
  - **Fix:** Added system arrival timestamp `updated_at` across both CSV and FHIR observation streams and switched `watermark_col` to `updated_at`—mirroring production EHR ingestion best practice (never watermark incremental loads on business `event_ts` alone when files contain out-of-order historical charts).

---

## [0.2.0] - 2026-12-11 (`feature/generic-csv-adapter` → `dev` → `stage` → `main`)

### Changed
- **Refactored CSV ingestion adapter to a single generic `read_csv_canonical()` function** (`src/adapters/csv_adapter.py`).
  - **Initial approach (v0.1.0):** Separate `read_csv_patients()` and `read_csv_observations()` functions with Synthea-specific source column names hardcoded in Python (`"Id"`, `"BIRTHDATE"`, `"SSN"`, `"PATIENT"`, `"VALUE"`).
  - **Why we changed it:** Onboarding a new hospital (e.g., Hospital C) with renamed columns (`PAT_MRN`, `DOB`, `SEX`), missing optional columns (`deathdate`, `ssn`), numeric codes (`1`/`2`), custom timestamp formats, or extra vendor columns required writing new Python code—breaking the platform goal of *"add 1 YAML entry, zero new Python."*
  - **New approach (v0.2.0):** Driven entirely by `config/sources.yml` (`column_map`, `known_source_cols`, `value_maps`, `timestamp_formats`) and `CANONICAL_ENTITY_SCHEMAS` in `src/config.py`. Missing optional columns resolve to typed `NULL`s, known excluded columns are ignored cleanly, and unexpected extra columns are automatically captured in `_rescued_data` JSON.

### Added
- **GitHub Actions CI workflow** (`.github/workflows/ci.yml`) running `py_compile` and `pytest -v` on every PR and push targeting `dev`, `stage`, or `main`.
- **Multi-environment Databricks Asset Bundle targets** (`dev`, `stage`, `prod`) in `databricks.yml`.
- **Hospital C onboarding unit test** (`tests/test_adapters.py`) proving renamed columns, missing `deathdate`/`ssn`, value mapping (`1/2 → M/F`), custom timestamp format, and drift rescue work with zero Python changes.
- **Design Evolution section** in `README.md` explaining the v0.1.0 → v0.2.0 refactor and the honest real-world limits of config-driven ingestion.

---

## [0.1.0] - 2026-12-11 (Initial Baseline on `main`)

### Added
- Metadata-driven Bronze → Silver → Gold clinical data platform on official MITRE Synthea™ CSV + HL7 FHIR R4 Bundle samples.
- Separate v0 CSV adapter (`read_csv_patients`, `read_csv_observations`) and FHIR R4 Bundle adapter (`explode_outer` flattening).
- Shared Silver engine: `ROW_NUMBER()` deduplication, `NULL`/vital bounds quarantine, HIPAA Safe Harbor (`birth_year`, `90+`, `ZIP3`), salted `HMAC-SHA256` tokenization, and idempotent Delta `MERGE INTO`.
- Atomic lookback watermark control table (`control/ingestion_watermarks`).
- Gold clinical summary rollup, DQ audit metrics, and Delta `OPTIMIZE` compaction.
- Initial `pytest` suite (`conftest.py`, `test_adapters.py`, `test_silver.py`, `test_watermark.py` with `monkeypatch` fault injection).
- Unity Catalog dynamic column masking & row filter SQL (`sql/unity_catalog_masking.sql`).
