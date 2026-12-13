# Mini Clinical Data Platform (`PySpark` + `Delta Lake` + `HIPAA` + `pytest` CI)

[![CI Pipeline](https://github.com/atharvapandit81/mini_clinical_data_pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/atharvapandit81/mini_clinical_data_pipeline/actions/workflows/ci.yml)

A metadata-driven **clinical data lakehouse** built on official **MITRE Synthea™** synthetic healthcare datasets—combining **flat relational EHR CSV exports** and **nested HL7 FHIR R4 JSON Bundles** into one unified Bronze → Silver → Gold Delta Lake pipeline.

> **Why this repo exists:** Most healthcare portfolios clean one static CSV. This project mirrors production **platform engineering** patterns: repeatable multi-source adapters, schema-drift quarantine, lookback watermark recovery, HIPAA Safe Harbor + salted `HMAC-SHA256` de-identification, automated `pytest` CI (including fault injection), and Databricks Asset Bundles (`DABs`).

---

## 1. End-to-End Pipeline Flow

```mermaid
flowchart LR
    subgraph Sources["Landing Batches (data/landing/{day1,day2})"]
        CSV["Synthea CSV Drop\n(patients.csv, observations.csv)"]
        FHIR["HL7 FHIR R4 Bundles\n(*.json)"]
    end

    subgraph Control["Metadata & Control"]
        YAML["config/sources.yml\n(source registry)"]
        WM["control.ingestion_watermarks\n(lookback + atomic commit)"]
    end

    subgraph Adapters["Thin Format Adapters (Bronze)"]
        A1["csv_adapter.py\n(1 generic read_csv_canonical:\ncolumn_map + NULL fill + _rescued_data)"]
        A2["fhir_adapter.py\n(explode_outer + flatten)"]
    end

    subgraph Lakehouse["Delta Lake Medallion Tables (data/delta/)"]
        B["Bronze Delta\n(raw canonical append)"]
        S["Silver Delta\n(dedup, HIPAA HMAC, Safe Harbor,\nidempotent MERGE INTO)"]
        Q["Quarantine Delta\n(NULL IDs, bad HR=999)"]
        G["Gold Delta\n(clinical_vital_summary +\ndq_audit_metrics + OPTIMIZE)"]
    end

    YAML --> A1
    YAML --> A2
    CSV --> A1
    FHIR --> A2
    A1 --> B
    A2 --> B
    WM -. "read cutoff (last_wm - 10 min)" .-> B
    B --> S
    B --> Q
    S -. "commit ONLY after MERGE succeeds" .-> WM
    S --> G
```

### How One Run Executes (`python -m src.run_pipeline --batch day2`)
1. **Load source config (`config/sources.yml`):** Reads every enabled hospital feed (`source_id`, `entity`, `adapter`, `primary_key`, `watermark_col`, `lookback_minutes`). Adding a new hospital feed = **1 YAML entry**, zero new Silver/Gold code.
2. **Select the thin Bronze adapter:**
   - **`csv` (`src/adapters/csv_adapter.py`):** **One single generic function (`read_csv_canonical`)** driven entirely by `config/sources.yml` (`column_map`, `known_source_cols`, `value_maps`, `timestamp_formats`). It reads all columns as strings (so leading-zero ZIP codes like `01013` are never corrupted), fills any missing optional canonical columns with typed `NULL`s, and bundles unexpected extra columns (e.g., `patient_ssn_notes`) into **`_rescued_data`** JSON.
   - **`fhir_bundle` (`src/adapters/fhir_adapter.py`):** Reads nested multi-line FHIR R4 JSON Bundles, flattens `Bundle.entry[].resource` via **`explode_outer`**, extracts `SSN` using higher-order array `filter(...)`, strips `urn:uuid:` / `Patient/` reference prefixes, and normalizes gender codes (`male` → `M`, `female` → `F`).
3. **Apply lookback overlap filter:** Queries `control/ingestion_watermarks` and pulls records where `watermark_col >= last_watermark - 10 minutes` (or `IS NULL`), ensuring late-arriving or uncommitted EHR rows are never silently skipped.
4. **Append to Bronze Delta:** Writes canonicalized raw rows to `data/delta/bronze/{patients|observations}`.
5. **Run the ONE shared Silver engine (`src/silver_transform.py`):**
   - **Quarantine bad rows:** Routes `NULL` `patient_id` / `observation_id` and out-of-range Heart Rates (`LOINC 8867-4` outside `25–240 bpm`) into `data/delta/quarantine/{entity}` with a `quarantine_reason`.
   - **Deduplicate:** Uses `ROW_NUMBER() OVER (PARTITION BY source_id, pk ORDER BY watermark DESC, batch_id DESC)` to keep only the latest valid record.
   - **HIPAA De-Identification:** Drops raw `ssn`, `birthdate`, `deathdate`, and `zip_code` from Silver; replaces `ssn` with deterministic **salted `HMAC-SHA256`** (`tok_<24 hex chars>`), generalizes `birthdate` → `birth_year` and ages `> 89` → **`90+`**, and truncates `zip_code` → **`zip3`** (`01013` → `010`).
   - **Idempotent Delta `MERGE INTO`:** Upserts on `(source_id, patient_id)` or `(source_id, observation_id)` so overlapping lookback rows and accidental batch replays never create duplicates.
6. **Commit watermark atomically:** Updates `control/ingestion_watermarks` **only after** the Silver `MERGE INTO` completes without error.
7. **Build Gold & DQ Audit (`src/gold_analytics.py`):** Computes `gold/clinical_vital_summary`, appends pass/fail metrics to `gold/dq_audit_metrics`, and runs Delta **`OPTIMIZE`** compaction on Silver & Gold tables.

---

## 2. Lakehouse Database Schema (What Lives in Every Table)

All Delta tables are stored under `data/delta/` locally (and map 1-to-1 to `dev.bronze.*`, `dev.silver.*`, `dev.gold.*` in Databricks Unity Catalog).

| Layer | Table Path | Grain / Primary Key | Key Columns & Purpose |
| :--- | :--- | :--- | :--- |
| **Control** | `control/ingestion_watermarks` | `source_id` | `entity`, `last_watermark`, `last_batch_id`, `rows_committed`, `updated_at` — tracks incremental bookmark per source feed. |
| **Bronze** | `bronze/patients` | Append log | `source_id`, `source_format` (`csv` / `fhir_r4`), `patient_id`, raw `birthdate`, `deathdate`, `ssn`, `gender`, `race`, `ethnicity`, `state`, `zip_code`, `updated_at`, `_rescued_data`, `batch_id`. |
| **Bronze** | `bronze/observations` | Append log | `source_id`, `source_format`, `observation_id`, `patient_id`, `encounter_id`, `code` (LOINC), `description`, `value_raw`, `value_numeric`, `units`, `event_ts`, `_rescued_data`, `batch_id`. |
| **Silver** | `silver/patients` | `(source_id, patient_id)` | **De-identified!** `ssn_token` (`tok_...`), `birth_year`, `age_band` (`90+` top-coded), `is_deceased`, `gender`, `race`, `ethnicity`, `state`, `zip3`, `has_schema_drift`, `updated_at`, `batch_id`. Raw `ssn`/`birthdate`/`zip_code` removed. |
| **Silver** | `silver/observations` | `(source_id, observation_id)` | Cleaned, deduplicated clinical measurements linked by `(source_id, patient_id)` and `encounter_id`. |
| **Quarantine** | `quarantine/{patients,observations}` | Append log | Rejected records + `quarantine_reason` (`NULL_PATIENT_ID`, `NULL_OBSERVATION_ID`, `OUT_OF_RANGE_HEART_RATE`). |
| **Gold** | `gold/clinical_vital_summary` | `(source_format, state, age_band, code)` | Analytics rollup: `distinct_patients`, `total_observations`, `mean_patient_avg` across both CSV and FHIR sources. |
| **Gold** | `gold/dq_audit_metrics` | `(batch_id, table_name, check_name)` | Batch health log: `passed`, `metric_value`, `checked_at` (Great Expectations-style checks). |

---

## 3. Source Data & Chaos-Injected Batches

Generated from official **MITRE Synthea™** downloads (`scripts/download_data.sh`), then split by `scripts/prepare_batches.py` into two realistic landing drops:

- **`day1` (Historical Baseline):**
  - `patients.csv`: **936** rows
  - `observations.csv`: **20,000** rows
  - `fhir/*.json`: **25** FHIR R4 Bundles
- **`day2` (Chaos-Injected Delta):**
  - `patients.csv`: **239** rows — includes updated existing patient (`ZIP 77002`, `Texas`), stale duplicate with older timestamp, **late-arriving row inside the 10-min lookback window**, **`NULL` patient ID**, and an **unexpected schema-drift column (`patient_ssn_notes`)**
  - `observations.csv`: **5,003** rows — includes duplicate row, `NULL` patient ID, and out-of-range Heart Rate (`LOINC 8867-4 = 999 /min`)
  - `fhir/*.json`: **16** FHIR R4 Bundles — includes **1 overlapping bundle from `day1`** to prove idempotent FHIR `MERGE`

---

## 4. Design Evolution: Why We Refactored the CSV Adapter

### Initial Approach (v0 — Hardcoded Per-Entity Readers)
Our first version had **two separate CSV functions**—`read_csv_patients()` and `read_csv_observations()`—with Synthea’s exact source column names hardcoded inside Python (`"Id"`, `"BIRTHDATE"`, `"SSN"`, `"PATIENT"`, `"VALUE"`).

### The Problem We Caught
That worked for Synthea, **but it broke our core platform promise of "add 1 YAML entry, zero new Python."** If Hospital C arrived tomorrow sending `PAT_MRN`, `DOB`, `SEX` (`1`/`2`), no `DEATHDATE`, and 3 extra vendor columns, we would have had to write a brand-new Python reader function and touch multiple files just to onboard one hospital.

### The Refactored Approach (v1 — Single Generic `read_csv_canonical()`)
We replaced both hardcoded functions with **one config-driven `read_csv_canonical()` function**:
- **`column_map` in YAML** maps any hospital's column names onto our canonical Bronze schema.
- **Missing optional columns** (like `deathdate` or `ssn`) safely resolve to typed **`NULL`s** instead of crashing.
- **Expected-but-ignored columns** (`known_source_cols`) are excluded cleanly without triggering false schema-drift alerts, while **truly unexpected extra columns** are automatically captured into **`_rescued_data`** JSON.
- **Simple declarative transforms** (`value_maps` like `{"1": "M", "2": "F"}` and `timestamp_formats` like `"MM/dd/yyyy HH:mm:ss"`) live in YAML too.

Verified in [`tests/test_adapters.py`](tests/test_adapters.py) by onboarding a synthetic **Hospital C** with renamed columns, missing `deathdate`/`ssn`, numeric gender codes, custom timestamp format, and extra drift columns—with **zero Python changes**.

### Honest Real-World Limit (When YAML Alone Isn't Enough)
Config-driven mapping cleanly solves **~85–90%** of new CSV feeds, *except*:
1. **No usable primary key at all** (cannot `MERGE` safely without either a composite key rule or quarantining the feed at onboarding).
2. **Unit / semantic standardization** (e.g., `lbs` vs. `kg`, `°F` vs. `°C`, custom clinical code mappings).
3. **Exotic structural quirks** (multi-row records or nested HL7/XML inside a CSV cell) — handled via small optional per-source plugin hooks instead of polluting the core engine.

---

## 5. Key Engineering Decisions & Trade-Offs

| Decision | Why Instead of the Naive Alternative |
| :--- | :--- |
| **2 thin adapters + 1 shared Silver engine** | Isolates CSV vs. nested FHIR parsing without duplicating HIPAA, dedup, quarantine, or `MERGE` logic across formats. |
| **Allowlist + `_rescued_data` JSON** | Blind `mergeSchema=true` into Gold can silently leak unmasked PHI if an upstream EHR adds a sensitive column overnight. |
| **10-min lookback window + atomic watermark** | Pure `updated_at > last_watermark` loses uncommitted/late-arriving rows. Watermarks move *only* after Silver `MERGE INTO` commits. |
| **Salted `HMAC-SHA256` vs. plain `SHA-256`** | SSNs have only $10^9$ combinations—unsalted hashes fall to lookup tables in seconds. `HMAC` binds join tokens to a secret salt (`PHI_HASH_SALT`). |
| **Safe Harbor (`birth_year`, `90+`, `ZIP3`)** | Removes direct identifiers from Silver while preserving analytics utility and cross-table joinability. |
| **Single `.select()` projections** | Avoids chained `.withColumn()` loops that bloat Catalyst logical plans. |

---

## 6. Repository Structure

```text
mini_clinical_data_pipeline/
├── .github/workflows/ci.yml        # GitHub Actions CI (Java 17 + Python 3.11 + py_compile + pytest)
├── config/sources.yml              # Metadata-driven source registry (column_map, value_maps, CSV + FHIR)
├── scripts/
│   ├── download_data.sh            # Downloads official Synthea CSV + FHIR R4 zips
│   └── prepare_batches.py          # Creates Day 1 baseline + chaos-injected Day 2 delta
├── src/
│   ├── config.py                   # Canonical Bronze schemas (CANONICAL_ENTITY_SCHEMAS) & salt loader
│   ├── spark_session.py            # Delta Lake + AQE + UTC SparkSession factory
│   ├── adapters/
│   │   ├── csv_adapter.py          # Single generic read_csv_canonical() + _rescued_data drift capture
│   │   └── fhir_adapter.py         # FHIR R4 Bundle explode_outer flattener (defensive field lookup)
│   ├── bronze_ingest.py            # Metadata runner + lookback watermark control table
│   ├── silver_transform.py         # Shared dedup, quarantine, HIPAA HMAC, Safe Harbor, MERGE
│   ├── gold_analytics.py           # Gold rollup, DQ audit metrics, Delta OPTIMIZE
│   └── run_pipeline.py             # End-to-end CLI entrypoint (--batch day1|day2)
├── tests/
│   ├── conftest.py                 # Session-scoped local SparkSession (shuffle.partitions=2)
│   ├── test_adapters.py            # Hospital A + Hospital C generic CSV + FHIR Bundle tests
│   ├── test_silver.py              # @parametrize (csv/fhir_r4), dedup, Safe Harbor, HMAC tests
│   └── test_watermark.py           # monkeypatch fault-injection checkpoint safety test
├── sql/unity_catalog_masking.sql   # Unity Catalog dynamic column mask + row filter SQL
├── CHANGELOG.md                    # Release history & v0.1.0 -> v0.2.0 refactor rationale
├── databricks.yml                  # Databricks Asset Bundle (DAB) config (dev/stage/prod targets)
├── pyproject.toml                  # pytest configuration (pythonpath = ["."], testpaths = ["tests"])
└── requirements.txt                # Pinned Python dependencies (PySpark 3.5 + Delta + NumPy < 2)
```

---

## 7. Quickstart (Local)

```bash
# 1. Create virtualenv & install dependencies (requires Java 11 or 17)
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Download official Synthea CSV + FHIR R4 bundles (ignored by git)
./scripts/download_data.sh

# 3. Generate Day 1 baseline + chaos-injected Day 2 delta
python scripts/prepare_batches.py

# 4. Run automated pytest suite (unit + parametrize + fault injection)
pytest -v

# 5. Run Day 1, Day 2, and verify idempotency by re-running Day 2
export PHI_HASH_SALT="replace-with-local-secret"
python -m src.run_pipeline --batch day1
python -m src.run_pipeline --batch day2
python -m src.run_pipeline --batch day2
```

### Databricks Free Edition Deployment
- **Asset Bundle:** [`databricks.yml`](databricks.yml) (`databricks bundle deploy -t dev`)
- **Unity Catalog Governance:** [`sql/unity_catalog_masking.sql`](sql/unity_catalog_masking.sql) (dynamic column masking on `ssn_token` + state row filter)

---

## Dataset Attribution
Generated by **MITRE Synthea™** (`synthetichealth/synthea-sample-data`). Contains **100% synthetic** patient records—no real PHI.
