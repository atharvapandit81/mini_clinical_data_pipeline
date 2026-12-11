"""End-to-end CLI entrypoint: Bronze (adapters) -> Silver (shared MERGE) -> Watermark -> Gold."""

from __future__ import annotations

import argparse
from pathlib import Path

from src.bronze_ingest import commit_watermark, ingest_source_to_bronze, load_source_configs
from src.config import DELTA_DIR
from src.gold_analytics import build_gold_and_dq
from src.silver_transform import run_silver_entity
from src.spark_session import build_spark_session


def run_batch(batch_id: str, delta_root: Path = DELTA_DIR) -> dict[str, int]:
    spark = build_spark_session()
    try:
        watermark_path = str(delta_root / "control" / "ingestion_watermarks")
        for src in load_source_configs():
            df_batch, candidate_wm = ingest_source_to_bronze(spark, src, batch_id, delta_root)
            silver_rows, q_rows = run_silver_entity(spark, src.entity, df_batch, delta_root)

            # Atomic watermark commit happens ONLY after Silver MERGE completes cleanly.
            if candidate_wm is not None:
                commit_watermark(
                    spark=spark,
                    watermark_path=watermark_path,
                    source_id=src.source_id,
                    entity=src.entity,
                    new_watermark=candidate_wm,
                    batch_id=batch_id,
                    rows_committed=silver_rows,
                )
            print(
                f"[{batch_id}] {src.source_id} ({src.adapter} -> {src.entity}): "
                f"silver_merged={silver_rows}, quarantined={q_rows}, new_wm={candidate_wm}"
            )

        summary = build_gold_and_dq(spark, batch_id, delta_root)
        print(f"[{batch_id}] GOLD & DQ SUMMARY: {summary}")
        return summary
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run mini-Hart clinical data pipeline batch.")
    parser.add_argument("--batch", required=True, choices=["day1", "day2"], help="Landing batch to process")
    args = parser.parse_args()
    run_batch(args.batch)


if __name__ == "__main__":
    main()
