"""Shared Gold analytics rollup, data quality audit metrics, and Delta OPTIMIZE."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import DELTA_DIR


def build_gold_and_dq(spark: SparkSession, batch_id: str, delta_root: Path = DELTA_DIR) -> dict[str, int]:
    patients = spark.read.format("delta").load(str(delta_root / "silver" / "patients"))
    observations = spark.read.format("delta").load(str(delta_root / "silver" / "observations"))

    # Gold rollup: de-identified clinical vital summary by source format, state, and LOINC code
    obs_agg = (
        observations.filter(F.col("value_numeric").isNotNull())
        .groupBy("source_id", "patient_id", "code", "description", "units")
        .agg(
            F.count("*").alias("obs_count"),
            F.round(F.avg("value_numeric"), 2).alias("avg_value"),
            F.round(F.min("value_numeric"), 2).alias("min_value"),
            F.round(F.max("value_numeric"), 2).alias("max_value"),
            F.max("event_ts").alias("latest_event_ts"),
        )
    )

    gold_df = (
        obs_agg.join(
            patients.select("source_id", "source_format", "patient_id", "state", "age_band", "gender"),
            on=["source_id", "patient_id"],
            how="left",
        )
        .groupBy("source_format", "state", "age_band", "code", "description", "units")
        .agg(
            F.countDistinct("patient_id").alias("distinct_patients"),
            F.sum("obs_count").alias("total_observations"),
            F.round(F.avg("avg_value"), 2).alias("mean_patient_avg"),
        )
    )

    gold_path = str(delta_root / "gold" / "clinical_vital_summary")
    gold_df.write.format("delta").mode("overwrite").save(gold_path)

    # Compact small Delta files cleanly
    for rel in ("silver/patients", "silver/observations", "gold/clinical_vital_summary"):
        target = str(delta_root / rel)
        if DeltaTable.isDeltaTable(spark, target):
            DeltaTable.forPath(spark, target).optimize().executeCompaction()

    # Lightweight Great Expectations-style DQ audit summary
    p_count = patients.count()
    p_nulls = patients.filter(F.col("patient_id").isNull()).count()
    p_drift = patients.filter(F.col("has_schema_drift")).count()
    o_count = observations.count()
    g_count = gold_df.count()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    dq_rows = [
        (batch_id, "silver.patients", "not_null_patient_id", p_nulls == 0, int(p_nulls), now_utc),
        (batch_id, "silver.patients", "row_count_positive", p_count > 0, int(p_count), now_utc),
        (batch_id, "silver.patients", "schema_drift_flagged", True, int(p_drift), now_utc),
        (batch_id, "silver.observations", "row_count_positive", o_count > 0, int(o_count), now_utc),
    ]
    dq_df = spark.createDataFrame(
        dq_rows,
        ["batch_id", "table_name", "check_name", "passed", "metric_value", "checked_at"],
    )
    dq_df.write.format("delta").mode("append").save(str(delta_root / "gold" / "dq_audit_metrics"))

    return {
        "silver_patients": p_count,
        "silver_observations": o_count,
        "gold_summary_rows": g_count,
        "schema_drift_patients": p_drift,
    }
