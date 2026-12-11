#!/usr/bin/env bash
set -euo pipefail

RAW_DIR="$(cd "$(dirname "$0")/.." && pwd)/data/raw"
mkdir -p "$RAW_DIR/csv" "$RAW_DIR/fhir"

echo "Downloading Synthea CSV sample (1K patients)..."
curl -fSL -o "$RAW_DIR/synthea_csv.zip" \
  "https://synthetichealth.github.io/synthea-sample-data/downloads/synthea_sample_data_csv_apr2020.zip"
unzip -q -o "$RAW_DIR/synthea_csv.zip" -d "$RAW_DIR/csv"
if [ -d "$RAW_DIR/csv/csv" ]; then
  mv "$RAW_DIR/csv/csv/"* "$RAW_DIR/csv/"
  rmdir "$RAW_DIR/csv/csv"
fi
rm -f "$RAW_DIR/synthea_csv.zip"

echo "Downloading Synthea FHIR R4 sample (1K+ patient bundles)..."
curl -fSL -o "$RAW_DIR/synthea_fhir_r4.zip" \
  "https://synthetichealth.github.io/synthea-sample-data/downloads/synthea_sample_data_fhir_r4_sep2019.zip"
unzip -q -o "$RAW_DIR/synthea_fhir_r4.zip" -d "$RAW_DIR/fhir"
if [ -d "$RAW_DIR/fhir/fhir" ]; then
  mv "$RAW_DIR/fhir/fhir/"* "$RAW_DIR/fhir/"
  rmdir "$RAW_DIR/fhir/fhir"
fi
rm -f "$RAW_DIR/synthea_fhir_r4.zip"

echo "Done! CSV files in $RAW_DIR/csv and FHIR R4 JSON bundles in $RAW_DIR/fhir."
