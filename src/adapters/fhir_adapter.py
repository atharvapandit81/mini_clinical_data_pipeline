"""Thin Bronze adapter for HL7 FHIR R4 Bundle JSON files.

Flattens nested `Bundle.entry[].resource` structures with `explode_outer` and projects
`Patient` and `Observation` resources into the exact same canonical Bronze contract
used by the CSV adapter.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _explode_bundle_entries(spark: SparkSession, path: str) -> DataFrame:
    raw = spark.read.option("multiLine", "true").json(path)
    return raw.select(F.explode_outer(F.col("entry")).alias("entry")).select(
        F.col("entry.resource").alias("res")
    ).filter(F.col("res").isNotNull())


def read_fhir_patients(
    spark: SparkSession,
    path: str,
    source_id: str,
    batch_id: str,
    batch_ts: str = "2026-12-01T10:00:00Z",
) -> DataFrame:
    entries = _explode_bundle_entries(spark, path).filter(F.col("res.resourceType") == "Patient")

    # Safely extract SSN identifier (if present) using higher-order array filter()
    ssn_expr = F.element_at(
        F.expr(
            "filter(res.identifier, x -> exists(x.type.coding, c -> c.code = 'SS'))"
        ),
        1,
    )["value"]

    first_addr = F.element_at(F.col("res.address"), 1)
    gender_norm = F.when(F.lower(F.col("res.gender")) == "male", F.lit("M")) \
                   .when(F.lower(F.col("res.gender")) == "female", F.lit("F")) \
                   .otherwise(F.upper(F.col("res.gender")))

    return entries.select(
        F.lit(source_id).alias("source_id"),
        F.lit("fhir_r4").alias("source_format"),
        F.col("res.id").cast("string").alias("patient_id"),
        F.col("res.birthDate").cast("string").alias("birthdate"),
        F.col("res.deceasedDateTime").cast("string").substr(1, 10).alias("deathdate"),
        ssn_expr.cast("string").alias("ssn"),
        gender_norm.alias("gender"),
        F.lit(None).cast("string").alias("race"),
        F.lit(None).cast("string").alias("ethnicity"),
        first_addr["state"].cast("string").alias("state"),
        first_addr["postalCode"].cast("string").alias("zip_code"),
        F.coalesce(
            F.to_timestamp(F.col("res.meta.lastUpdated")),
            F.to_timestamp(F.lit(batch_ts)),
        ).alias("updated_at"),
        F.lit(None).cast("string").alias("_rescued_data"),
        F.lit(batch_id).alias("batch_id"),
    )


def read_fhir_observations(
    spark: SparkSession,
    path: str,
    source_id: str,
    batch_id: str,
) -> DataFrame:
    entries = _explode_bundle_entries(spark, path).filter(F.col("res.resourceType") == "Observation")

    first_coding = F.element_at(F.col("res.code.coding"), 1)
    # Strip FHIR reference prefix ("urn:uuid:" or "Patient/") for clean canonical IDs
    patient_ref = F.regexp_replace(F.col("res.subject.reference"), r"^(urn:uuid:|Patient/)", "")
    encounter_ref = F.regexp_replace(F.col("res.encounter.reference"), r"^(urn:uuid:|Encounter/)", "")

    val_num = F.col("res.valueQuantity.value").cast("double")
    val_raw = F.coalesce(
        F.col("res.valueQuantity.value").cast("string"),
        F.col("res.valueCodeableConcept.text").cast("string"),
        F.col("res.valueString").cast("string"),
    )

    return entries.select(
        F.lit(source_id).alias("source_id"),
        F.lit("fhir_r4").alias("source_format"),
        F.col("res.id").cast("string").alias("observation_id"),
        patient_ref.alias("patient_id"),
        encounter_ref.alias("encounter_id"),
        first_coding["code"].cast("string").alias("code"),
        first_coding["display"].cast("string").alias("description"),
        val_raw.alias("value_raw"),
        val_num.alias("value_numeric"),
        F.col("res.valueQuantity.unit").cast("string").alias("units"),
        F.to_timestamp(F.col("res.effectiveDateTime")).alias("event_ts"),
        F.lit(None).cast("string").alias("_rescued_data"),
        F.lit(batch_id).alias("batch_id"),
    )
