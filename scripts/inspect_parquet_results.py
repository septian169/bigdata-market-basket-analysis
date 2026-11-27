#!/usr/bin/env python3
"""Inspeksi dan ekspor penuh hasil FP-Growth dari Parquet HDFS.

Script ini harus dijalankan di dalam container Spark, misalnya::

    docker exec bigdata-spark /opt/spark/bin/spark-submit \
        --master local[*] \
        /opt/project/scripts/inspect_parquet_results.py \
        --run-name exp_s0p005_c0p20_r01

Untuk run dengan ``association_rules > 500`` atau ``frequent_itemsets > 500``,
ekspor CSV penuh ke folder yang ter-mount ke host::

    --export-full-rules /opt/project/results/fpgrowth/_summary/full/rules_full_<run>.csv
    --export-full-itemsets /opt/project/results/fpgrowth/_summary/full/itemsets_full_<run>.csv

Ekspor bukan top-N: seluruh baris Parquet ditulis.  Spark menulis part-file
sementara, lalu script menggabungkannya menjadi satu CSV dengan nama target.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


DEFAULT_BASE_PATH = "hdfs://namenode:9000/user/falah/results/fpgrowth"
DEFAULT_LOCAL_RESULTS_DIR = Path("/opt/project/results/fpgrowth")
RULE_COLUMNS = [
    "antecedent_ids",
    "antecedent_readable",
    "consequent_ids",
    "consequent_readable",
    "support",
    "confidence",
    "lift",
]
ITEMSET_COLUMNS = ["items_ids", "items_readable", "freq"]


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Baca dan ekspor penuh Parquet hasil FP-Growth dari HDFS."
    )
    parser.add_argument("--run-name", required=True, help="Nama run yang diperiksa.")
    parser.add_argument(
        "--base-path",
        default=DEFAULT_BASE_PATH,
        help="Basis output HDFS FP-Growth.",
    )
    parser.add_argument(
        "--export-full-rules",
        type=Path,
        default=None,
        help="Path file CSV lokal untuk seluruh rules.",
    )
    parser.add_argument(
        "--export-full-itemsets",
        type=Path,
        default=None,
        help="Path file CSV lokal untuk seluruh itemsets.",
    )
    parser.add_argument(
        "--local-results-dir",
        type=Path,
        default=DEFAULT_LOCAL_RESULTS_DIR,
        help="Folder results host-mounted untuk validasi summary.json.",
    )
    return parser.parse_args(argv)


def _merge_spark_parts(parts_dir: Path, output_path: Path) -> int:
    parts = sorted(parts_dir.glob("part-*.csv"))
    if not parts:
        raise RuntimeError(f"Tidak ada part CSV hasil Spark di {parts_dir}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_output = output_path.with_name(output_path.name + ".tmp")
    with temporary_output.open("wb") as output_handle:
        for index, part in enumerate(parts):
            with part.open("rb") as part_handle:
                if index == 0:
                    shutil.copyfileobj(part_handle, output_handle)
                    continue
                # Header hanya perlu ditulis sekali jika Spark menghasilkan
                # lebih dari satu part.
                first_line = part_handle.readline()
                if not first_line:
                    continue
                shutil.copyfileobj(part_handle, output_handle)
    temporary_output.replace(output_path)
    shutil.rmtree(parts_dir, ignore_errors=True)
    return len(parts)


def export_full_csv(
    frame: DataFrame,
    output_path: Path,
    *,
    label: str,
) -> Dict[str, Any]:
    """Tulis seluruh DataFrame sebagai satu CSV file di filesystem lokal."""

    output_path = output_path.resolve()
    parts_dir = output_path.with_name(f".{output_path.name}.spark_parts")
    shutil.rmtree(parts_dir, ignore_errors=True)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    cached_frame = frame.cache()
    row_count = cached_frame.count()
    (
        cached_frame.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .option("encoding", "UTF-8")
        .csv(parts_dir.as_uri())
    )
    part_count = _merge_spark_parts(parts_dir, output_path)
    cached_frame.unpersist()
    result = {
        "label": label,
        "path": str(output_path),
        "rows": row_count,
        "spark_parts_merged": part_count,
        "bytes": output_path.stat().st_size,
    }
    print("EXPORT=" + json.dumps(result, ensure_ascii=False))
    return result


def validate_required_columns(frame: DataFrame, required: Sequence[str], label: str) -> None:
    missing = [column for column in required if column not in frame.columns]
    if missing:
        raise RuntimeError(f"Kolom {label} tidak ditemukan: {missing}")


def load_expected_counts(local_results_dir: Path, run_name: str) -> Dict[str, Optional[int]]:
    summary_path = local_results_dir / run_name / "summary.json"
    if not summary_path.is_file():
        return {"frequent_itemsets": None, "association_rules": None}
    with summary_path.open("r", encoding="utf-8-sig") as handle:
        summary = json.load(handle)
    data = summary.get("data") or {}
    return {
        "frequent_itemsets": data.get("frequent_itemsets"),
        "association_rules": data.get("association_rules"),
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    spark: Optional[SparkSession] = None
    try:
        spark = (
            SparkSession.builder.appName(f"inspect-fpgrowth-{args.run_name}")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        base = args.base_path.rstrip("/")
        itemsets_path = f"{base}/{args.run_name}/frequent_itemsets"
        rules_path = f"{base}/{args.run_name}/association_rules"

        print(f"RUN_NAME={args.run_name}")
        print(f"ITEMSETS_PATH={itemsets_path}")
        print(f"RULES_PATH={rules_path}")

        itemsets = spark.read.parquet(itemsets_path)
        rules = spark.read.parquet(rules_path)
        itemset_count = itemsets.count()
        rule_count = rules.count()
        print(f"ITEMSET_COUNT_FULL={itemset_count}")
        print(f"RULE_COUNT_FULL={rule_count}")

        print("ITEMSET_LENGTH_DISTRIBUTION:")
        itemsets.groupBy(F.size("items").alias("len")).count().orderBy("len").show(
            truncate=False
        )

        expected = load_expected_counts(args.local_results_dir, args.run_name)
        if (
            expected["frequent_itemsets"] is not None
            and int(expected["frequent_itemsets"]) != itemset_count
        ):
            raise RuntimeError(
                "Count itemset Parquet tidak cocok summary.json: "
                f"{itemset_count} != {expected['frequent_itemsets']}"
            )
        if (
            expected["association_rules"] is not None
            and int(expected["association_rules"]) != rule_count
        ):
            raise RuntimeError(
                "Count rule Parquet tidak cocok summary.json: "
                f"{rule_count} != {expected['association_rules']}"
            )
        print("SUMMARY_COUNT_VALIDATION=OK")

        if args.export_full_itemsets is not None:
            validate_required_columns(itemsets, ITEMSET_COLUMNS, "itemsets")
            export_frame = itemsets.select(*ITEMSET_COLUMNS).orderBy(
                F.col("freq").desc(), F.col("items_ids").asc()
            )
            export_full_csv(
                export_frame,
                args.export_full_itemsets,
                label="full_itemsets",
            )

        if args.export_full_rules is not None:
            validate_required_columns(rules, RULE_COLUMNS, "rules")
            export_frame = rules.select(*RULE_COLUMNS).orderBy(
                F.col("lift").desc(),
                F.col("confidence").desc(),
                F.col("support").desc(),
                F.col("antecedent_ids").asc(),
            )
            export_full_csv(export_frame, args.export_full_rules, label="full_rules")

        return 0
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
