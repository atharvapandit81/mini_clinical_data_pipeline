"""Thin Bronze adapter for HL7 FHIR R4 Bundle JSON files.

Flattens nested `Bundle.entry[].resource` structures with `explode_outer` and projects
`Patient` and `Observation` resources into the exact same canonical Bronze contract
used by the CSV adapter.

Uses defensive field lookup so optional FHIR attributes omitted from a batch
(e.g., `deceasedDateTime`, `meta.lastUpdated`, `valueString`) safely become typed NULLs
instead of raising Spark `FIELD_NOT_FOUND` errors.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def _has_nested_field(schema: StructType, path: str) -> bool:
    """Return True if a dotted field path exists inside the given StructType."""
    current = schema
    for part in path.split("."):
        if not isinstance(current, StructType):
            return False
        match = next((f for f in current.fields if f.name == part), None)
        if match is None:
            return False
        current = match.dataType
    return True


def _opt_col(df: DataFrame, path: str, cast_type: str = "string") -> Column:
    """Safely read an optional nested column or return a typed NULL if absent."""
    if _has_nested_field(df.schema, path):
        return F.col(path).cast(cast_type)
    return F.lit(None).cast(cast_type)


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
    if _has_nested_field(entries.schema, "res.identifier"):
        ssn_expr = F.element_at(
            F.expr("filter(res.identifier, x -> exists(x.type.coding, c -> c.code = 'SS'))"),
            1,
        )["value"].cast("string")
    else:
        ssn_expr = F.lit(None).cast("string")

    if _has_nested_field(entries.schema, "res.address"):
        first_addr = F.element_at(F.col("res.address"), 1)
        state_expr = first_addr["state"].cast("string")
        zip_expr = first_addr["postalCode"].cast("string")
    else:
        state_expr = F.lit(None).cast("string")
        zip_expr = F.lit(None).cast("string")

    gender_col = _opt_col(entries, "res.gender", "string")
    gender_norm = (
        F.when(F.lower(gender_col) == "male", F.lit("M"))
        .when(F.lower(gender_col) == "female", F.lit("F"))
        .otherwise(F.upper(gender_col))
    )

    last_updated = _opt_col(entries, "res.meta.lastUpdated", "string")

    return entries.select(
        F.lit(source_id).alias("source_id"),
        F.lit("fhir_r4").alias("source_format"),
        _opt_col(entries, "res.id", "string").alias("patient_id"),
        _opt_col(entries, "res.birthDate", "string").alias("birthdate"),
        _opt_col(entries, "res.deceasedDateTime", "string").substr(1, 10).alias("deathdate"),
        ssn_expr.alias("ssn"),
        gender_norm.alias("gender"),
        F.lit(None).cast("string").alias("race"),
        F.lit(None).cast("string").alias("ethnicity"),
        state_expr.alias("state"),
        zip_expr.alias("zip_code"),
        F.coalesce(
            F.to_timestamp(last_updated),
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
    batch_ts: str = "2026-12-01T10:00:00Z",
) -> DataFrame:
    entries = _explode_bundle_entries(spark, path).filter(F.col("res.resourceType") == "Observation")

    if _has_nested_field(entries.schema, "res.code.coding"):
        first_coding = F.element_at(F.col("res.code.coding"), 1)
        code_expr = first_coding["code"].cast("string")
        desc_expr = first_coding["display"].cast("string")
    else:
        code_expr = F.lit(None).cast("string")
        desc_expr = F.lit(None).cast("string")

    # Strip FHIR reference prefix ("urn:uuid:" or "Patient/") for clean canonical IDs
    patient_ref = F.regexp_replace(_opt_col(entries, "res.subject.reference", "string"), r"^(urn:uuid:|Patient/)", "")
    encounter_ref = F.regexp_replace(_opt_col(entries, "res.encounter.reference", "string"), r"^(urn:uuid:|Encounter/)", "")

    val_num = _opt_col(entries, "res.valueQuantity.value", "double")
    val_raw = F.coalesce(
        _opt_col(entries, "res.valueQuantity.value", "string"),
        _opt_col(entries, "res.valueCodeableConcept.text", "string"),
        _opt_col(entries, "res.valueString", "string"),
    )
    last_updated = _opt_col(entries, "res.meta.lastUpdated", "string")

    return entries.select(
        F.lit(source_id).alias("source_id"),
        F.lit("fhir_r4").alias("source_format"),
        _opt_col(entries, "res.id", "string").alias("observation_id"),
        patient_ref.alias("patient_id"),
        encounter_ref.alias("encounter_id"),
        code_expr.alias("code"),
        desc_expr.alias("description"),
        val_raw.alias("value_raw"),
        val_num.alias("value_numeric"),
        _opt_col(entries, "res.valueQuantity.unit", "string").alias("units"),
        F.to_timestamp(_opt_col(entries, "res.effectiveDateTime", "string")).alias("event_ts"),
        F.coalesce(
            F.to_timestamp(last_updated),
            F.to_timestamp(F.lit(batch_ts)),
        ).alias("updated_at"),
        F.lit(None).cast("string").alias("_rescued_data"),
        F.lit(batch_id).alias("batch_id"),
    )
