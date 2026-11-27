#!/usr/bin/env python3
"""Agregasi hasil eksperimen FP-Growth pada host tanpa PySpark.

Sumber utama adalah hasil pemindaian folder ``results/fpgrowth/*/``:
``summary.json`` dan ``_meta.json``.  CSV lokal hanya dipakai jika jumlah
baris hasil tidak melebihi ``--top-n``; jikamelebihi batas tersebut, script
wajib menemukan ekspor penuh dari Parquet HDFS yang dihasilkan oleh
``scripts/inspect_parquet_results.py``.

Agregat yang dihasilkan:

* ``experiment_runs.csv``
* ``tabel_utama.csv``
* ``tabel_kualitas_rule.csv``
* ``tabel_waktu.csv``
* ``top_rules.csv``
* ``rare_strong_rules.csv``
* ``environment.json``

Script ini tidak mengubah output run, baseline, atau implementasi FP-Growth.
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import hashlib
import json
import math
import os
import platform
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results" / "fpgrowth"
DEFAULT_SUMMARY_DIR = DEFAULT_RESULTS_DIR / "_summary"
DEFAULT_FULL_DIR = DEFAULT_SUMMARY_DIR / "full"
DEFAULT_MANIFEST = PROJECT_ROOT / "experiments" / "fpgrowth_scenarios.csv"

AUDIT_COMMIT = "2ffaf33621dd1864be2c11434d83a6f49704e748"
EXPECTED_HASHES = {
    "scripts/fpgrowth_analysis.py": (
        "913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60"
    ),
    "scripts/preprocess_data.py": (
        "61EC05BFA0789A9B3D5F41FB2DE3047472A0649D92C011EC53E86CC957342777"
    ),
    "data/raw/transaction_data.csv": (
        "3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476"
    ),
    "data/raw/product.csv": (
        "7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949"
    ),
}

EXPERIMENT_PREFIXES = ("exp_", "sens_")
REFERENCE_RUNS = {"baseline", "confidence_02"}
TEST_TIMEOUT_RUN = "exp_test_timeout"
TIMING_STAGES = (
    "prepare",
    "fit",
    "labeling",
    "collect_rules",
    "write_hdfs",
    "total",
)
RUN_FIELDS = [
    "run_name",
    "status",
    "exit_code",
    "timeout_seconds",
    "wall_clock_seconds",
    "min_support",
    "min_confidence",
    "min_items_per_basket",
    "num_partitions",
    "repetition",
    "timestamp_utc",
    "git_commit",
    "source",
    "baskets_total",
    "baskets_used",
    "frequent_itemsets",
    "association_rules",
    "summary_present",
    "meta_present",
]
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


class AggregationError(RuntimeError):
    """Kegagalan agregasi yang controlled dan mudah dibaca."""


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Agregasi hasil FP-Growth dari summary.json/_meta.json."
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=DEFAULT_RESULTS_DIR,
        help="Folder hasil run FP-Growth.",
    )
    parser.add_argument(
        "--summary-dir",
        type=Path,
        default=DEFAULT_SUMMARY_DIR,
        help="Folder output aggregate.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_MANIFEST,
        help="Manifest skenario untuk repetition dan urutan run.",
    )
    parser.add_argument(
        "--full-dir",
        type=Path,
        default=DEFAULT_FULL_DIR,
        help="Folder ekspor penuh rules/itemsets dari Parquet HDFS.",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=500,
        help="Batas CSV lokal FP-Growth; default 500.",
    )
    return parser.parse_args(argv)


def read_json(path: Path) -> Dict[str, Any]:
    try:
        with path.open("r", encoding="utf-8-sig") as handle:
            value = json.load(handle)
    except (OSError, json.JSONDecodeError) as error:
        raise AggregationError(f"Gagal membaca JSON {path}: {error}") from error
    if not isinstance(value, dict):
        raise AggregationError(f"JSON bukan objek: {path}")
    return value


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def git_output(arguments: Sequence[str]) -> Optional[str]:
    try:
        result = subprocess.run(
            ["git", *arguments],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    return result.stdout.strip()


def read_manifest(path: Path) -> Tuple[Dict[str, Dict[str, str]], List[str]]:
    if not path.is_file():
        raise AggregationError(f"Manifest tidak ditemukan: {path}")
    rows: Dict[str, Dict[str, str]] = {}
    order: List[str] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            run_name = (row.get("run_name") or "").strip()
            if not run_name:
                continue
            rows[run_name] = row
            order.append(run_name)
    return rows, order


def infer_repetition(run_name: str) -> Optional[int]:
    match = re.search(r"_r(\d+)$", run_name)
    return int(match.group(1)) if match else None


def _as_optional_int(value: Any) -> Optional[int]:
    if value is None or value == "":
        return None
    return int(value)


def _as_optional_float(value: Any) -> Optional[float]:
    if value is None or value == "":
        return None
    return float(value)


def discover_run_records(
    results_dir: Path,
    manifest: Mapping[str, Mapping[str, str]],
    manifest_order: Sequence[str],
) -> List[Dict[str, Any]]:
    if not results_dir.is_dir():
        raise AggregationError(f"Folder hasil tidak ditemukan: {results_dir}")

    records: List[Dict[str, Any]] = []
    for run_dir in sorted(results_dir.iterdir()):
        if not run_dir.is_dir() or run_dir.name == "_summary":
            continue
        if not run_dir.name.startswith(EXPERIMENT_PREFIXES):
            continue
        if run_dir.name == TEST_TIMEOUT_RUN:
            continue

        summary_path = run_dir / "summary.json"
        meta_path = run_dir / "_meta.json"
        summary = read_json(summary_path) if summary_path.is_file() else None
        meta = read_json(meta_path) if meta_path.is_file() else None
        if summary is None and meta is None:
            continue

        run_name = run_dir.name
        if summary and summary.get("run_name") not in (None, run_name):
            raise AggregationError(
                f"run_name summary.json tidak cocok: {summary_path}"
            )
        if meta and meta.get("run_name") not in (None, run_name):
            raise AggregationError(f"run_name _meta.json tidak cocok: {meta_path}")

        parameter_source: Mapping[str, Any] = {}
        if summary is not None:
            parameter_source = summary.get("parameters") or {}
        if meta is not None:
            parameter_source = meta.get("parameters") or parameter_source
        if not parameter_source:
            raise AggregationError(f"Parameter run tidak ditemukan: {run_name}")

        manifest_row = manifest.get(run_name, {})
        repetition = None
        if meta is not None:
            repetition = (meta.get("parameters") or {}).get("repetition")
        if repetition is None:
            repetition = manifest_row.get("repetition")
        if repetition in (None, ""):
            repetition = infer_repetition(run_name)

        if meta is not None:
            status = meta.get("status") or ("success" if summary else "failed")
            source = "experiment_runner"
            exit_code = meta.get("exit_code")
            timeout_seconds = meta.get("timeout_seconds")
            wall_clock_seconds = meta.get("wall_clock_seconds")
            timestamp_utc = meta.get("timestamp_utc")
            git_commit = meta.get("git_commit")
        else:
            if summary is None:
                raise AggregationError(
                    f"Run tanpa summary.json harus memiliki _meta.json: {run_name}"
                )
            status = "success"
            source = "fase1_pre_runner"
            exit_code = None
            timeout_seconds = None
            wall_clock_seconds = None
            timestamp_utc = None
            git_commit = None

        data = (summary or {}).get("data") or {}
        record = {
            "run_name": run_name,
            "run_dir": run_dir,
            "summary": summary,
            "meta": meta,
            "status": status,
            "source": source,
            "exit_code": _as_optional_int(exit_code),
            "timeout_seconds": _as_optional_int(timeout_seconds),
            "wall_clock_seconds": _as_optional_float(wall_clock_seconds),
            "min_support": float(parameter_source["min_support"]),
            "min_confidence": float(parameter_source["min_confidence"]),
            "min_items_per_basket": int(parameter_source["min_items_per_basket"]),
            "num_partitions": int(parameter_source["num_partitions"]),
            "repetition": _as_optional_int(repetition),
            "timestamp_utc": timestamp_utc,
            "git_commit": git_commit,
            "baskets_total": _as_optional_int(data.get("baskets_total")),
            "baskets_used": _as_optional_int(data.get("baskets_used")),
            "frequent_itemsets": _as_optional_int(data.get("frequent_itemsets")),
            "association_rules": _as_optional_int(data.get("association_rules")),
            "summary_present": summary is not None,
            "meta_present": meta is not None,
        }
        if status == "success" and summary is None:
            raise AggregationError(f"Run sukses tanpa summary.json: {run_name}")
        records.append(record)

    order_index = {name: index for index, name in enumerate(manifest_order)}
    records.sort(
        key=lambda row: (order_index.get(row["run_name"], 10_000), row["run_name"])
    )
    return records


def validate_against_housekeeping_csv(
    records: Sequence[Mapping[str, Any]], runs_csv: Path
) -> None:
    """Pastikan folder scan dan housekeeping CSVmereferensikan run yang sama."""

    if not runs_csv.is_file():
        return
    with runs_csv.open("r", encoding="utf-8-sig", newline="") as handle:
        csv_rows = list(csv.DictReader(handle))
    csv_names = {row.get("run_name", "") for row in csv_rows}
    scanned_names = {row["run_name"] for row in records}
    if csv_names != scanned_names:
        missing = sorted(scanned_names - csv_names)
        extra = sorted(csv_names - scanned_names)
        raise AggregationError(
            "experiment_runs.csv tidak konsisten dengan folder scan; "
            f"missing={missing}, extra={extra}"
        )
    if TEST_TIMEOUT_RUN in csv_names:
        raise AggregationError(
            f"{TEST_TIMEOUT_RUN} harus berada di _test_evidence.csv, bukan aggregate"
        )
    for row in records:
        if row["run_name"] == "exp_s0p001_c0p20_r01" and row["status"] != "failed":
            raise AggregationError("Baris dokumentasi P3 harus tetap berstatus failed")


def cast_nullable_integer_columns(
    frame: pd.DataFrame, columns: Sequence[str]
) -> pd.DataFrame:
    """Tulis integer nullable agar CSV tidak tampil sebagai ``50.0``."""

    result = frame.copy()
    for column in columns:
        if column not in result.columns:
            continue
        result[column] = pd.to_numeric(result[column], errors="coerce").astype("Int64")
    return result


def write_experiment_runs(
    records: Sequence[Mapping[str, Any]], output_path: Path
) -> pd.DataFrame:
    rows = [{field: record.get(field) for field in RUN_FIELDS} for record in records]
    frame = pd.DataFrame(rows, columns=RUN_FIELDS)
    frame = cast_nullable_integer_columns(
        frame,
        [
            "exit_code",
            "timeout_seconds",
            "min_items_per_basket",
            "num_partitions",
            "repetition",
            "baskets_total",
            "baskets_used",
            "frequent_itemsets",
            "association_rules",
        ],
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output_path, index=False, lineterminator="\n", encoding="utf-8")
    return frame


def _read_csv_parts(path: Path) -> pd.DataFrame:
    if path.is_file():
        return pd.read_csv(path, dtype=str, keep_default_na=False)
    if path.is_dir():
        parts = sorted(path.glob("part-*.csv"))
        if not parts:
            raise AggregationError(f"Tidak ada part CSV di {path}")
        frames = [
            pd.read_csv(part, dtype=str, keep_default_na=False) for part in parts
        ]
        return pd.concat(frames, ignore_index=True)
    raise AggregationError(f"File CSV penuh tidak ditemukan: {path}")


def _full_export_path(full_dir: Path, kind: str, run_name: str) -> Path:
    prefix = "rules_full_" if kind == "rules" else "itemsets_full_"
    return full_dir / f"{prefix}{run_name}.csv"


def load_complete_result(
    record: Mapping[str, Any],
    *,
    kind: str,
    full_dir: Path,
    top_n: int,
) -> Tuple[pd.DataFrame, str]:
    """Baca hasil lengkap dan verifikasi jumlah baris terhadap summary.json."""

    if kind == "rules":
        expected = int(record["association_rules"])
        local_path = Path(record["run_dir"]) / "association_rules.csv"
        columns = RULE_COLUMNS
    elif kind == "itemsets":
        expected = int(record["frequent_itemsets"])
        local_path = Path(record["run_dir"]) / "frequent_itemsets.csv"
        columns = ITEMSET_COLUMNS
    else:
        raise ValueError(f"Jenis hasil tidak dikenal: {kind}")

    full_path = _full_export_path(full_dir, kind, record["run_name"])
    source = ""

    if expected <= top_n and local_path.is_file():
        frame = _read_csv_parts(local_path)
        source = "local_csv_complete"
        if len(frame) != expected:
            full_path = _full_export_path(full_dir, kind, record["run_name"])
            if not full_path.exists():
                raise AggregationError(
                    f"Jumlah baris {local_path.name} ({len(frame)}) != summary "
                    f"({expected}) dan ekspor penuh tidak ditemukan: {full_path}"
                )
            frame = _read_csv_parts(full_path)
            source = "parquet_full_export"
    else:
        if not full_path.exists():
            raise AggregationError(
                f"{record['run_name']} memiliki {kind}={expected} (> top_n={top_n}). "
                "Ekspor penuh Parquet wajib dibuat terlebih dahulu; "
                f"file yang diharapkan: {full_path}"
            )
        frame = _read_csv_parts(full_path)
        source = "parquet_full_export"

    if len(frame) != expected:
        raise AggregationError(
            f"Jumlah baris {kind} {record['run_name']}={len(frame)} != "
            f"summary.json={expected}; sumber={source}"
        )
    missing_columns = [column for column in columns if column not in frame.columns]
    if missing_columns:
        raise AggregationError(
            f"Kolom {kind} {record['run_name']} hilang: {missing_columns}"
        )
    return frame[columns].copy(), source


def effective_support_count(min_support: float, baskets_used: int) -> int:
    return int(math.ceil(min_support * baskets_used))


def build_main_table(
    records: Sequence[Mapping[str, Any]],
    *,
    full_dir: Path,
    top_n: int,
) -> pd.DataFrame:
    rows: List[Dict[str, Any]] = []
    for record in records:
        row: Dict[str, Any] = {
            "run_name": record["run_name"],
            "status": record["status"],
            "min_support": record["min_support"],
            "support_count": None,
            "min_confidence": record["min_confidence"],
            "min_items_per_basket": record["min_items_per_basket"],
            "baskets_total": record["baskets_total"],
            "baskets_used": record["baskets_used"],
            "num_partitions": record["num_partitions"],
            "repetition": record["repetition"],
            "frequent_itemsets": record["frequent_itemsets"],
            "association_rules": record["association_rules"],
            "len_1": None,
            "len_2": None,
            "len_ge3": None,
            "itemsets_source": None,
            "notes": "",
        }
        if record["status"] == "success":
            baskets_used = int(record["baskets_used"])
            row["support_count"] = effective_support_count(
                float(record["min_support"]), baskets_used
            )
            itemsets, source = load_complete_result(
                record,
                kind="itemsets",
                full_dir=full_dir,
                top_n=top_n,
            )
            lengths = itemsets["items_ids"].map(
                lambda value: len([part for part in re.split(r"\s*,\s*", value) if part])
            )
            row["len_1"] = int((lengths == 1).sum())
            row["len_2"] = int((lengths == 2).sum())
            row["len_ge3"] = int((lengths >= 3).sum())
            row["itemsets_source"] = source
        else:
            row["notes"] = "Run gagal dipertahankan; tidak ada summary.json"
        rows.append(row)
    return cast_nullable_integer_columns(
        pd.DataFrame(rows),
        [
            "support_count",
            "min_items_per_basket",
            "baskets_total",
            "baskets_used",
            "num_partitions",
            "repetition",
            "frequent_itemsets",
            "association_rules",
            "len_1",
            "len_2",
            "len_ge3",
        ],
    )


def build_quality_table(
    records: Sequence[Mapping[str, Any]],
    *,
    full_dir: Path,
    top_n: int,
) -> pd.DataFrame:
    rows: List[Dict[str, Any]] = []
    for record in records:
        if record["status"] != "success":
            continue
        rules, source = load_complete_result(
            record, kind="rules", full_dir=full_dir, top_n=top_n
        )
        for column in ("support", "confidence", "lift"):
            rules[column] = pd.to_numeric(rules[column], errors="coerce")
        if rules["lift"].isna().any() or rules["confidence"].isna().any():
            raise AggregationError(
                f"Nilai lift/confidence tidak valid: {record['run_name']}"
            )
        rows.append(
            {
                "run_name": record["run_name"],
                "status": record["status"],
                "min_support": record["min_support"],
                "min_confidence": record["min_confidence"],
                "min_items_per_basket": record["min_items_per_basket"],
                "association_rules": len(rules),
                "lift_min": rules["lift"].min() if len(rules) else None,
                "lift_median": rules["lift"].median() if len(rules) else None,
                "lift_max": rules["lift"].max() if len(rules) else None,
                "confidence_median": (
                    rules["confidence"].median() if len(rules) else None
                ),
                "lift_gt_1_count": int((rules["lift"] > 1).sum()),
                "lift_ge_2_count": int((rules["lift"] >= 2).sum()),
                "rules_source": source,
            }
        )
    return cast_nullable_integer_columns(
        pd.DataFrame(rows),
        [
            "min_items_per_basket",
            "association_rules",
            "lift_gt_1_count",
            "lift_ge_2_count",
        ],
    )


def _median(values: Iterable[Any]) -> Optional[float]:
    series = pd.Series(
        [value for value in values if value is not None and not pd.isna(value)],
        dtype="float64",
    )
    if series.empty:
        return None
    return float(series.median())


def _minimum(values: Iterable[Any]) -> Optional[float]:
    series = pd.Series(
        [value for value in values if value is not None and not pd.isna(value)],
        dtype="float64",
    )
    if series.empty:
        return None
    return float(series.min())


def _maximum(values: Iterable[Any]) -> Optional[float]:
    series = pd.Series(
        [value for value in values if value is not None and not pd.isna(value)],
        dtype="float64",
    )
    if series.empty:
        return None
    return float(series.max())


def build_time_table(records: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    grouped: Dict[Tuple[Any, ...], List[Mapping[str, Any]]] = {}
    for record in records:
        key = (
            record["min_support"],
            record["min_confidence"],
            record["min_items_per_basket"],
            record["num_partitions"],
        )
        grouped.setdefault(key, []).append(record)

    rows: List[Dict[str, Any]] = []
    for key in sorted(
        grouped,
        key=lambda item: (
            -float(item[0]),
            -float(item[1]),
            int(item[2]),
            int(item[3]),
        ),
    ):
        group = grouped[key]
        successful = [record for record in group if record["status"] == "success"]
        failed = [record for record in group if record["status"] != "success"]
        row: Dict[str, Any] = {
            "min_support": key[0],
            "min_confidence": key[1],
            "min_items_per_basket": key[2],
            "num_partitions": key[3],
            "status": (
                "success"
                if successful and not failed
                else "partial"
                if successful and failed
                else "failed"
            ),
            "n_runs_total": len(group),
            "n_runs_success": len(successful),
            "n_runs_failed": len(failed),
            "n_internal_timing": len(successful),
            "n_wall_clock": sum(
                record["wall_clock_seconds"] is not None for record in successful
            ),
            "run_names": "|".join(record["run_name"] for record in group),
        }
        for stage in TIMING_STAGES:
            values = [
                ((record["summary"] or {}).get("timing_seconds") or {}).get(stage)
                for record in successful
            ]
            row[f"{stage}_median_seconds"] = _median(values)
            row[f"{stage}_min_seconds"] = _minimum(values)
            row[f"{stage}_max_seconds"] = _maximum(values)
        wall_values = [record["wall_clock_seconds"] for record in successful]
        row["wall_clock_median_seconds"] = _median(wall_values)
        row["wall_clock_min_seconds"] = _minimum(wall_values)
        row["wall_clock_max_seconds"] = _maximum(wall_values)
        rows.append(row)
    return cast_nullable_integer_columns(
        pd.DataFrame(rows),
        [
            "min_items_per_basket",
            "num_partitions",
            "n_runs_total",
            "n_runs_success",
            "n_runs_failed",
            "n_internal_timing",
            "n_wall_clock",
        ],
    )


def build_top_rules(
    records: Sequence[Mapping[str, Any]],
    *,
    full_dir: Path,
    top_n: int,
    limit: int = 20,
) -> pd.DataFrame:
    all_rules: List[pd.DataFrame] = []
    for record in records:
        if record["status"] != "success":
            continue
        rules, _ = load_complete_result(
            record, kind="rules", full_dir=full_dir, top_n=top_n
        )
        for column in ("support", "confidence", "lift"):
            rules[column] = pd.to_numeric(rules[column], errors="coerce")
        rules.insert(0, "run_name", record["run_name"])
        all_rules.append(rules)

    if not all_rules:
        return pd.DataFrame(
            columns=[
                "run_name",
                "antecedent_ids",
                "consequent_ids",
                "antecedent_readable",
                "consequent_readable",
                "support",
                "confidence",
                "lift",
            ]
        )
    combined = pd.concat(all_rules, ignore_index=True)
    combined = combined.sort_values(
        ["lift", "confidence", "support", "run_name"],
        ascending=[False, False, False, True],
        kind="mergesort",
    )
    # Repisisi menghasilkan rule identik. Untuk tabel global, pertahankan satu
    # observasi semantic rule agar 20 baris berarti 20 asosiasi berbeda.
    combined = combined.drop_duplicates(
        subset=["antecedent_ids", "consequent_ids"], keep="first"
    )
    columns = [
        "run_name",
        "antecedent_ids",
        "consequent_ids",
        "antecedent_readable",
        "consequent_readable",
        "support",
        "confidence",
        "lift",
    ]
    return combined[columns].head(limit).reset_index(drop=True)


def build_rare_strong_rules(
    records: Sequence[Mapping[str, Any]],
    *,
    full_dir: Path,
    top_n: int,
) -> pd.DataFrame:
    selected: Dict[float, Mapping[str, Any]] = {}
    for record in records:
        if record["status"] != "success":
            continue
        if int(record["min_items_per_basket"]) != 1:
            continue
        if not math.isclose(float(record["min_confidence"]), 0.40, abs_tol=1e-12):
            continue
        support = float(record["min_support"])
        if not math.isclose(support, 0.005, abs_tol=1e-12) and not math.isclose(
            support, 0.0025, abs_tol=1e-12
        ):
            continue
        previous = selected.get(support)
        if previous is None or (
            record["repetition"] is not None
            and (previous["repetition"] is None or record["repetition"] < previous["repetition"])
        ):
            selected[support] = record

    expected_counts = {0.005: 3, 0.0025: 8}
    if set(selected) != set(expected_counts):
        raise AggregationError(
            f"Run 0.005/0.40 dan 0.0025/0.40 tidak lengkap: {sorted(selected)}"
        )

    output_rows: List[Dict[str, Any]] = []
    for support in (0.005, 0.0025):
        record = selected[support]
        rules, _ = load_complete_result(
            record, kind="rules", full_dir=full_dir, top_n=top_n
        )
        for column in ("support", "confidence", "lift"):
            rules[column] = pd.to_numeric(rules[column], errors="coerce")
        if len(rules) != expected_counts[support]:
            raise AggregationError(
                f"Jumlah rule {support}/0.40={len(rules)}, "
                f"harus {expected_counts[support]}"
            )
        baskets_used = int(record["baskets_used"])
        for row in rules.to_dict(orient="records"):
            confidence = float(row["confidence"])
            if not confidence > 0.40:
                raise AggregationError(
                    f"Rule rare-strong pada {record['run_name']} "
                    f"memiliki confidence={confidence}, bukan > 0.40"
                )
            support_count = int(round(float(row["support"]) * baskets_used))
            output_rows.append(
                {
                    "run_name": record["run_name"],
                    "min_support": record["min_support"],
                    "min_confidence": record["min_confidence"],
                    "antecedent_ids": row["antecedent_ids"],
                    "antecedent_readable": row["antecedent_readable"],
                    "consequent_ids": row["consequent_ids"],
                    "consequent_readable": row["consequent_readable"],
                    "support": float(row["support"]),
                    "confidence": confidence,
                    "lift": float(row["lift"]),
                    "support_count": support_count,
                }
            )
    frame = pd.DataFrame(output_rows)
    return frame.sort_values(
        ["min_support", "lift", "confidence"],
        ascending=[False, False, False],
        kind="mergesort",
    ).reset_index(drop=True)


def _host_ram_bytes() -> Optional[int]:
    if os.name == "nt":
        class MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatusEx()
        status.dwLength = ctypes.sizeof(status)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return int(status.ullTotalPhys)
        return None
    return None


def _host_cpu_name() -> str:
    if os.name == "nt":
        try:
            import winreg

            key_path = r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path) as key:
                value, _ = winreg.QueryValueEx(key, "ProcessorNameString")
                return str(value)
        except (OSError, ImportError):
            pass
    return platform.processor() or platform.machine()


def _docker_image_repo_digest(image_ref: str) -> Optional[str]:
    try:
        result = subprocess.run(
            [
                "docker",
                "image",
                "inspect",
                image_ref,
                "--format",
                "{{json .RepoDigests}}",
            ],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    try:
        values = json.loads(result.stdout.strip() or "null")
    except json.JSONDecodeError:
        return None
    if isinstance(values, list) and values:
        return str(values[0])
    return None


def _docker_container_python_version() -> Optional[str]:
    try:
        result = subprocess.run(
            ["docker", "exec", "bigdata-spark", "python3", "--version"],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    output = (result.stdout + result.stderr).strip()
    match = re.search(r"Python\s+([0-9]+\.[0-9]+\.[0-9]+)", output)
    return match.group(1) if match else (output or None)


def _spark_version_from_metadata(records: Sequence[Mapping[str, Any]]) -> Optional[str]:
    for record in records:
        meta = record.get("meta") or {}
        output = "\n".join(
            [meta.get("stdout_tail") or "", meta.get("stderr_tail") or ""]
        )
        match = re.search(r"Running Spark version\s+([0-9]+\.]+)", output)
        if match:
            return match.group(1)
    return None


def _container_runtime_versions() -> Dict[str, Optional[str]]:
    """Ambil versi Spark/Scala/Java langsung dari container bila tersedia."""

    result: Dict[str, Optional[str]] = {
        "spark_version": None,
        "scala_version": None,
        "java_version": None,
    }
    try:
        command = subprocess.run(
            [
                "docker",
                "exec",
                "bigdata-spark",
                "/opt/spark/bin/spark-submit",
                "--version",
            ],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError:
        return result
    if command.returncode != 0:
        return result
    output = command.stdout + command.stderr
    spark_match = re.search(r"version\s+([0-9]+\.[0-9]+\.[0-9]+)", output)
    scala_match = re.search(r"Scala version\s+([0-9]+\.[0-9]+\.[0-9]+)", output)
    java_match = re.search(r"OpenJDK[^,]*,\s*([0-9]+\.[0-9]+\.[0-9]+)", output)
    if spark_match:
        result["spark_version"] = spark_match.group(1)
    if scala_match:
        result["scala_version"] = scala_match.group(1)
    if java_match:
        result["java_version"] = java_match.group(1)
    return result


def build_environment(
    records: Sequence[Mapping[str, Any]],
    *,
    full_dir: Path,
    top_n: int,
) -> Dict[str, Any]:
    actual_hashes: Dict[str, str] = {}
    for relative_path, expected in EXPECTED_HASHES.items():
        path = PROJECT_ROOT / relative_path
        if not path.is_file():
            raise AggregationError(f"File hash lingkungan tidak ditemukan: {path}")
        actual = sha256_file(path)
        if actual != expected:
            raise AggregationError(
                f"VERSION MISMATCH: {relative_path} expected {expected}, actual {actual}"
            )
        actual_hashes[relative_path] = actual

    first_meta = next(
        (record["meta"] for record in records if record.get("meta") is not None), {}
    )
    spark_image_ref = first_meta.get("spark_image_ref") or "apache/spark:3.5.6"
    hadoop_image_ref = first_meta.get("hadoop_image_ref") or "apache/hadoop:3.4.3"
    spark_image_id = first_meta.get("spark_image")
    hadoop_image_id = first_meta.get("hadoop_image")
    spark_repo_digest = _docker_image_repo_digest(spark_image_ref)
    hadoop_repo_digest = _docker_image_repo_digest(hadoop_image_ref)
    runtime_versions = _container_runtime_versions()

    baskets_by_items: Dict[str, int] = {}
    for record in records:
        if record["status"] != "success" or record["baskets_used"] is None:
            continue
        baskets_by_items[str(record["min_items_per_basket"])] = int(
            record["baskets_used"]
        )
    partitions = sorted({int(record["num_partitions"]) for record in records})
    primary_baskets = baskets_by_items.get("1")

    aggregate_script = Path(__file__).resolve()
    inspect_script = PROJECT_ROOT / "scripts" / "inspect_parquet_results.py"
    environment: Dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "audit_commit": AUDIT_COMMIT,
        "experiment_branch": git_output(["branch", "--show-current"]),
        "experiment_git_commit": git_output(["rev-parse", "HEAD"]),
        "script_sha256": actual_hashes["scripts/fpgrowth_analysis.py"],
        "preprocess_script_sha256": actual_hashes["scripts/preprocess_data.py"],
        "aggregate_script_sha256": sha256_file(aggregate_script),
        "inspect_parquet_script_sha256": (
            sha256_file(inspect_script) if inspect_script.is_file() else None
        ),
        "dataset_transaction_sha256": actual_hashes[
            "data/raw/transaction_data.csv"
        ],
        "dataset_product_sha256": actual_hashes["data/raw/product.csv"],
        "docker_compose_sha256": sha256_file(PROJECT_ROOT / "docker-compose.yml"),
        "spark_image": spark_image_ref,
        "spark_image_id": spark_image_id,
        "spark_image_digest": (
            spark_repo_digest.split("@", 1)[-1]
            if spark_repo_digest and "@" in spark_repo_digest
            else spark_image_id
        ),
        "spark_image_repo_digest": spark_repo_digest,
        "hadoop_image": hadoop_image_ref,
        "hadoop_image_id": hadoop_image_id,
        "hadoop_image_digest": (
            hadoop_repo_digest.split("@", 1)[-1]
            if hadoop_repo_digest and "@" in hadoop_repo_digest
            else hadoop_image_id
        ),
        "hadoop_image_repo_digest": hadoop_repo_digest,
        "hadoop_version": "3.4.3",
        "spark_version": (
            runtime_versions["spark_version"]
            or _spark_version_from_metadata(records)
        ),
        "scala_version": runtime_versions["scala_version"],
        "java_version_container": runtime_versions["java_version"],
        "python_version_container": _docker_container_python_version(),
        "python_version_host": platform.python_version(),
        "host_os": platform.platform(),
        "host_cpu": _host_cpu_name(),
        "host_cpu_logical": os.cpu_count(),
        "host_ram_bytes": _host_ram_bytes(),
        "container_cpu_count": first_meta.get("container_cpu_count"),
        "container_ram_bytes": first_meta.get("container_ram_bytes"),
        "spark_master": "local[*]",
        "hadoop_default_fs": "hdfs://namenode:9000",
        "hadoop_replication": 1,
        "hdfs_baskets_path": "hdfs://namenode:9000/user/falah/processed/baskets",
        "hdfs_cleaned_transactions_path": (
            "hdfs://namenode:9000/user/falah/processed/cleaned_transactions"
        ),
        "num_partitions_used": partitions[0] if len(partitions) == 1 else partitions,
        "num_partitions_observed": partitions,
        "n_baskets": primary_baskets,
        "n_baskets_by_min_items": baskets_by_items,
        "local_csv_top_n": top_n,
        "n_runs_discovered": len(records),
        "n_runs_success": sum(record["status"] == "success" for record in records),
        "n_runs_failed": sum(record["status"] != "success" for record in records),
        "parquet_full_export_required": [
            record["run_name"]
            for record in records
            if record["status"] == "success"
            and (
                int(record["frequent_itemsets"] or 0) > top_n
                or int(record["association_rules"] or 0) > top_n
            )
        ],
        "full_export_dir": str(full_dir),
        "wall_clock_source": "_meta.json (runner monotonic time.monotonic)",
        "internal_total_source": (
            "summary.json (time.time; stage dapat negatif dan hanya dipertahankan "
            "sebagai bukti anomali)"
        ),
        "aggregation_source_priority": [
            "results/fpgrowth/*/summary.json + _meta.json (folder scan)",
            "complete local CSV only when total <= top_n",
            "full Parquet export when total > top_n",
        ],
    }
    return environment


def write_json(data: Mapping[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(data, handle, indent=2, ensure_ascii=False)
        handle.write("\n")


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        args = parse_args(argv)
        if args.top_n <= 0:
            raise AggregationError("--top-n harus lebih besar dari 0.")

        results_dir = args.results_dir.resolve()
        summary_dir = args.summary_dir.resolve()
        full_dir = args.full_dir.resolve()
        manifest_path = args.manifest.resolve()
        manifest, manifest_order = read_manifest(manifest_path)
        records = discover_run_records(results_dir, manifest, manifest_order)

        runs_csv = summary_dir / "experiment_runs.csv"
        validate_against_housekeeping_csv(records, runs_csv)

        runs_frame = write_experiment_runs(records, runs_csv)
        main_frame = build_main_table(
            records, full_dir=full_dir, top_n=args.top_n
        )
        quality_frame = build_quality_table(
            records, full_dir=full_dir, top_n=args.top_n
        )
        time_frame = build_time_table(records)
        top_frame = build_top_rules(
            records, full_dir=full_dir, top_n=args.top_n, limit=20
        )
        rare_frame = build_rare_strong_rules(
            records, full_dir=full_dir, top_n=args.top_n
        )
        environment = build_environment(
            records, full_dir=full_dir, top_n=args.top_n
        )

        summary_dir.mkdir(parents=True, exist_ok=True)
        main_frame.to_csv(
            summary_dir / "tabel_utama.csv",
            index=False,
            lineterminator="\n",
            encoding="utf-8",
        )
        quality_frame.to_csv(
            summary_dir / "tabel_kualitas_rule.csv",
            index=False,
            lineterminator="\n",
            encoding="utf-8",
        )
        time_frame.to_csv(
            summary_dir / "tabel_waktu.csv",
            index=False,
            lineterminator="\n",
            encoding="utf-8",
        )
        top_frame.to_csv(
            summary_dir / "top_rules.csv",
            index=False,
            lineterminator="\n",
            encoding="utf-8",
        )
        rare_frame.to_csv(
            summary_dir / "rare_strong_rules.csv",
            index=False,
            lineterminator="\n",
            encoding="utf-8",
        )
        write_json(environment, summary_dir / "environment.json")

        print(f"experiment_runs.csv: {len(runs_frame)} baris")
        print(f"tabel_utama.csv: {len(main_frame)} baris")
        print(f"tabel_kualitas_rule.csv: {len(quality_frame)} baris")
        print(f"tabel_waktu.csv: {len(time_frame)} skenario")
        print(f"top_rules.csv: {len(top_frame)} rules")
        print(f"rare_strong_rules.csv: {len(rare_frame)} rules")
        print(
            "full Parquet export required: "
            f"{environment['parquet_full_export_required'] or 'none'}"
        )
        return 0
    except AggregationError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
