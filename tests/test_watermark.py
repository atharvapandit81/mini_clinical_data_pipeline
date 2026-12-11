"""Fault-injection & lookback watermark tests (using monkeypatch)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from src.bronze_ingest import commit_watermark, filter_with_lookback, get_watermark
from src import run_pipeline


def test_lookback_window_catches_late_arriving_rows(spark):
    df = spark.createDataFrame(
        [
            ("too_old", datetime(2026, 12, 1, 9, 45)),
            ("late_ok", datetime(2026, 12, 1, 9, 55)),
            ("new_ok", datetime(2026, 12, 1, 10, 5)),
        ],
        ["id", "updated_at"],
    )
    filtered = filter_with_lookback(df, "updated_at", datetime(2026, 12, 1, 10, 0), lookback_minutes=10)
    ids = {r["id"] for r in filtered.collect()}
    assert ids == {"late_ok", "new_ok"}


def test_watermark_does_not_advance_when_silver_merge_fails(spark, tmp_path: Path, monkeypatch):
    wm_path = str(tmp_path / "control" / "ingestion_watermarks")
    initial_wm = datetime(2026, 12, 1, 10, 0, 0)
    commit_watermark(spark, wm_path, "hospital_a_csv_patients", "patients", initial_wm, "day1", 10)

    def _boom(*args, **kwargs):
        raise RuntimeError("Simulated mid-batch Silver MERGE crash")

    monkeypatch.setattr(run_pipeline, "build_spark_session", lambda *a, **kw: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)
    monkeypatch.setattr(
        run_pipeline,
        "ingest_source_to_bronze",
        lambda sp, src, bid, root: (None, datetime(2026, 12, 2, 12, 0, 0)),
    )
    monkeypatch.setattr(run_pipeline, "run_silver_entity", _boom)

    with pytest.raises(RuntimeError, match="Simulated mid-batch"):
        run_pipeline.run_batch("day2", delta_root=tmp_path)

    # Critical guarantee: watermark stayed pinned at initial_wm!
    assert get_watermark(spark, wm_path, "hospital_a_csv_patients") == initial_wm
