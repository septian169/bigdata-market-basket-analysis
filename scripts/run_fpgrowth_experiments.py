#!/usr/bin/env python3
"""Orkestrator eksperimen FP-Growth berbasis manifest CSV.

Runner ini tidak mengubah ``scripts/fpgrowth_analysis.py``. Ia menjalankan
skenario melalui ``docker exec``, menangkap stdout/stderr, mengukur wall-clock,
dan menulis metadata status (``success``, ``timeout``, atau ``failed``).

Contoh:

    python scripts/run_fpgrowth_experiments.py \
        --run exp_repro_s0p010_c0p40_r02

    python scripts/run_fpgrowth_experiments.py \
        --run exp_test_timeout --timeout-seconds 5
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import hashlib
import json
import os
import platform
import shlex
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SCENARIOS = PROJECT_ROOT / "experiments" / "fpgrowth_scenarios.csv"
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results" / "fpgrowth"
DEFAULT_SUMMARY_DIR = DEFAULT_RESULTS_DIR / "_summary"
DEFAULT_AGGREGATE_CSV = DEFAULT_SUMMARY_DIR / "experiment_runs.csv"

SPARK_CONTAINER = "bigdata-spark"
NAMENODE_CONTAINER = "hadoop-namenode"
DATANODE_CONTAINER = "hadoop-datanode"
REQUIRED_CONTAINERS = {
    NAMENODE_CONTAINER,
    DATANODE_CONTAINER,
    SPARK_CONTAINER,
}
REQUIRED_SERVICES = {"namenode", "datanode", "spark"}
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
CONTAINER_PROJECT_DIR = "/opt/project"
FPGROWTH_SCRIPT = f"{CONTAINER_PROJECT_DIR}/scripts/fpgrowth_analysis.py"
CONTAINER_RESULTS_DIR = f"{CONTAINER_PROJECT_DIR}/results/fpgrowth"
BASKETS_HDFS = "/user/falah/processed/baskets"
CLEANED_HDFS = "/user/falah/processed/cleaned_transactions"
FORBIDDEN_RUN_NAMES = {"baseline", "confidence_02"}
TEST_TIMEOUT_RUN_NAME = "exp_test_timeout"

DATASET_TRANSACTION_PATH = PROJECT_ROOT / "data" / "raw" / "transaction_data.csv"
DATASET_PRODUCT_PATH = PROJECT_ROOT / "data" / "raw" / "product.csv"
FPGROWTH_SCRIPT_PATH = PROJECT_ROOT / "scripts" / "fpgrowth_analysis.py"
PREPROCESS_SCRIPT_PATH = PROJECT_ROOT / "scripts" / "preprocess_data.py"
RUNNER_SCRIPT_PATH = Path(__file__).resolve()

EXPECTED_TRANSACTION_SHA256 = (
    "3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476"
)
EXPECTED_PRODUCT_SHA256 = (
    "7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949"
)
EXPECTED_FPGROWTH_SCRIPT_SHA256 = (
    "913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60"
)
EXPECTED_PREPROCESS_SHA256 = (
    "61EC05BFA0789A9B3D5F41FB2DE3047472A0649D92C011EC53E86CC957342777"
)

KILL_SPARK_COMMANDS = (
    "pkill -9 -f spark-submit || true",
    "pkill -9 -f org.apache.spark.deploy.SparkSubmit || true",
)
SPARK_PROCESS_CHECK = "pgrep -af '[s]park-submit|[S]parkSubmit' || true"

AGGREGATE_FIELDS = [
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
]


class RunnerError(RuntimeError):
    """Kegagalan yang controlled dan dapat ditampilkan tanpa traceback."""


@dataclass(frozen=True)
class Scenario:
    run_name: str
    min_support: float
    min_confidence: float
    min_items_per_basket: int
    num_partitions: int
    repetition: int
    note: str


@dataclass(frozen=True)
class RunResult:
    status: str
    exit_code: Optional[int]
    wall_clock_seconds: float
    stdout: str
    stderr: str
    timed_out: bool = False
    cleanup_commands: Tuple[str, ...] = ()
    remaining_spark_processes: str = ""


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Jalankan skenario FP-Growth dari manifest CSV."
    )
    parser.add_argument(
        "--scenarios",
        type=Path,
        default=DEFAULT_SCENARIOS,
        help="Path manifest skenario CSV.",
    )
    parser.add_argument(
        "--run",
        dest="run_names",
        action="append",
        default=[],
        help=(
            "Nama run dari manifest. Boleh diulang untuk beberapa run. "
            "Opsi ini tidak menyediakan mode batch."
        ),
    )
    parser.add_argument(
        "--batch",
        action="store_true",
        help=(
            "Jalankan seluruh skenario manifest. Gunakan --skip-existing "
            "untuk melewati run yang folder output-nya sudah ada."
        ),
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Saat --batch, lewati run yang folder output-nya sudah ada.",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=1800,
        help="Batas wall-clock tiap run; default 1800 detik.",
    )
    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Lanjutkan run berikutnya ketika status timeout/failed.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Tampilkan perintah tanpa menjalankan Spark.",
    )
    return parser.parse_args(argv)


def run_command(
    command: Sequence[str],
    *,
    timeout: Optional[float] = None,
    cwd: Optional[Path] = None,
    env: Optional[Dict[str, str]] = None,
) -> subprocess.CompletedProcess[str]:
    """Jalankan command dengan timeout dan error yang mudah dibaca."""

    try:
        return subprocess.run(
            list(command),
            cwd=str(cwd) if cwd else None,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        stdout = _decode_timeout_value(error.stdout)
        stderr = _decode_timeout_value(error.stderr)
        raise subprocess.TimeoutExpired(
            cmd=list(command),
            timeout=timeout or 0,
            output=stdout,
            stderr=stderr,
        ) from error
    except OSError as error:
        raise RunnerError(
            f"Gagal menjalankan command: {command[0]}: {error}"
        ) from error


def _decode_timeout_value(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def command_text(command: Sequence[str]) -> str:
    if os.name == "nt":
        return subprocess.list2cmdline(list(command))
    return shlex.join(list(command))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest().upper()


def verify_critical_file_hashes(manifest_path: Path) -> Dict[str, str]:
    required_hashes = {
        "dataset_transaction_sha256": (
            DATASET_TRANSACTION_PATH,
            EXPECTED_TRANSACTION_SHA256,
        ),
        "dataset_product_sha256": (
            DATASET_PRODUCT_PATH,
            EXPECTED_PRODUCT_SHA256,
        ),
        "script_sha256": (FPGROWTH_SCRIPT_PATH, EXPECTED_FPGROWTH_SCRIPT_SHA256),
        "preprocess_script_sha256": (
            PREPROCESS_SCRIPT_PATH,
            EXPECTED_PREPROCESS_SHA256,
        ),
    }
    hashes: Dict[str, str] = {}
    for key, (path, expected) in required_hashes.items():
        if not path.is_file():
            raise RunnerError(f"File tidak ditemukan: {path}")
        actual = sha256_file(path)
        hashes[key] = actual
        if actual != expected:
            raise RunnerError(
                "VERSION MISMATCH: "
                f"{path.relative_to(PROJECT_ROOT)} expected {expected}, "
                f"actual {actual}. Jangan lanjutkan eksekusi."
            )

    hashes["runner_sha256"] = sha256_file(RUNNER_SCRIPT_PATH)
    hashes["manifest_sha256"] = sha256_file(manifest_path)
    return hashes


def _git_output(arguments: Sequence[str]) -> str:
    result = run_command(["git", *arguments], cwd=PROJECT_ROOT)
    if result.returncode != 0:
        raise RunnerError(
            "Tidak dapat menjalankan Git: "
            + " ".join(arguments)
            + ": "
            + result.stderr.strip()
        )
    return result.stdout.strip()


def git_branch() -> str:
    return _git_output(["branch", "--show-current"]) or "HEAD"


def git_commit() -> str:
    return _git_output(["rev-parse", "HEAD"])


def read_scenarios(path: Path) -> Dict[str, Scenario]:
    if not path.is_file():
        raise RunnerError(f"Manifest skenario tidak ditemukan: {path}")

    scenarios: Dict[str, Scenario] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        required = {
            "run_name",
            "min_support",
            "min_confidence",
            "min_items_per_basket",
            "num_partitions",
            "repetition",
            "note",
        }
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            missing = sorted(required.difference(reader.fieldnames or []))
            raise RunnerError(
                "Manifest tidak memiliki kolom wajib: " + ", ".join(missing)
            )

        for line_number, row in enumerate(reader, start=2):
            run_name = (row.get("run_name") or "").strip()
            if not run_name:
                raise RunnerError(
                    f"Manifest baris {line_number} memiliki run_name kosong."
                )
            if run_name in scenarios:
                raise RunnerError(
                    f"run_name duplikat di manifest: {run_name}"
                )
            if run_name in FORBIDDEN_RUN_NAMES:
                raise RunnerError(
                    f"Nama run terlarang di manifest: {run_name}"
                )
            try:
                scenario = Scenario(
                    run_name=run_name,
                    min_support=float(row["min_support"]),
                    min_confidence=float(row["min_confidence"]),
                    min_items_per_basket=int(row["min_items_per_basket"]),
                    num_partitions=int(row["num_partitions"]),
                    repetition=int(row["repetition"]),
                    note=(row.get("note") or "").strip(),
                )
            except (TypeError, ValueError) as error:
                raise RunnerError(
                    f"Nilai manifest tidak valid pada baris {line_number}: "
                    f"{error}"
                ) from error
            scenarios[run_name] = scenario
    return scenarios


def validate_scenario(scenario: Scenario) -> None:
    if scenario.run_name in FORBIDDEN_RUN_NAMES:
        raise RunnerError(
            f"nama run terlarang: {scenario.run_name}. "
            "Gunakan nama run eksperimen yang diawali exp_ atau sens_."
        )
    if not scenario.run_name.startswith(("exp_", "sens_")):
        raise RunnerError(
            f"Nama run harus diawali exp_ atau sens_: {scenario.run_name}"
        )
    if not 0 < scenario.min_support <= 1:
        raise RunnerError(
            f"min_support harus berada dalam (0, 1]: {scenario.run_name}"
        )
    if not 0 <= scenario.min_confidence <= 1:
        raise RunnerError(
            f"min_confidence harus berada dalam [0, 1]: {scenario.run_name}"
        )
    if scenario.min_items_per_basket < 1:
        raise RunnerError(
            f"min_items_per_basket minimal 1: {scenario.run_name}"
        )
    if scenario.num_partitions < 1:
        raise RunnerError(
            f"num_partitions minimal 1: {scenario.run_name}"
        )
    if scenario.repetition < 1:
        raise RunnerError(
            f"repetition minimal 1: {scenario.run_name}"
        )


def preflight_check() -> None:
    """Periksa Docker, container Compose, DNS Spark, HDFS, dan dependencies."""

    docker_info = run_command(["docker", "info", "--format", "{{.ServerVersion}}"])
    if docker_info.returncode != 0:
        raise RunnerError(
            "Docker daemon tidak aktif: " + docker_info.stderr.strip()
        )

    services_result = run_command(
        ["docker", "compose", "ps", "--status", "running", "--services"]
    )
    if services_result.returncode != 0:
        raise RunnerError(
            "Gagal memeriksa status Compose: " + services_result.stderr.strip()
        )
    running_services = {
        line.strip()
        for line in services_result.stdout.splitlines()
        if line.strip()
    }
    missing_services = sorted(REQUIRED_SERVICES.difference(running_services))
    if missing_services:
        raise RunnerError(
            "Container Compose belum Up: " + ", ".join(missing_services)
        )

    for container in sorted(REQUIRED_CONTAINERS):
        inspect_result = run_command(
            [
                "docker",
                "inspect",
                "--format",
                "{{.State.Running}}",
                container,
            ]
        )
        if (
            inspect_result.returncode != 0
            or inspect_result.stdout.strip().lower() != "true"
        ):
            raise RunnerError(
                f"Container wajib tidak berjalan: {container}"
            )

    dns_result = run_command(
        ["docker", "exec", SPARK_CONTAINER, "getent", "hosts", "namenode"]
    )
    if dns_result.returncode != 0 or not dns_result.stdout.strip():
        raise RunnerError(
            "Nama host namenode tidak resolve dari container Spark."
        )

    for hdfs_path in (BASKETS_HDFS, CLEANED_HDFS):
        hdfs_result = run_command(
            [
                "docker",
                "exec",
                NAMENODE_CONTAINER,
                "hdfs",
                "dfs",
                "-test",
                "-e",
                hdfs_path,
            ]
        )
        if hdfs_result.returncode != 0:
            raise RunnerError(
                f"Input HDFS tidak tersedia: {hdfs_path}"
            )

    deps_result = run_command(
        [
            "docker",
            "exec",
            "-e",
            "PYTHONPATH=/tmp/python-packages",
            SPARK_CONTAINER,
            "python3",
            "-c",
            "import pandas, numpy; print('deps OK')",
        ]
    )
    if deps_result.returncode != 0 or "deps OK" not in deps_result.stdout:
        raise RunnerError(
            "Dependensi Python Spark tidak siap. Jalankan setup container deps."
        )


def kill_spark_processes() -> Tuple[str, ...]:
    """Hentikan proses spark-submit/Java Spark setelah timeout."""

    executed = []
    for command in KILL_SPARK_COMMANDS:
        run_command(
            ["docker", "exec", SPARK_CONTAINER, "bash", "-c", command]
        )
        executed.append(command)
    return tuple(executed)


def spark_processes_after_timeout() -> str:
    result = run_command(
        [
            "docker",
            "exec",
            SPARK_CONTAINER,
            "bash",
            "-c",
            SPARK_PROCESS_CHECK,
        ]
    )
    output = (result.stdout + result.stderr).strip()
    return output or "none"


def spark_command(scenario: Scenario) -> List[str]:
    return [
        "docker",
        "exec",
        "-w",
        CONTAINER_PROJECT_DIR,
        "-e",
        "PYTHONPATH=/tmp/python-packages",
        SPARK_CONTAINER,
        SPARK_SUBMIT,
        "--master",
        "local[*]",
        FPGROWTH_SCRIPT,
        "--results-dir",
        CONTAINER_RESULTS_DIR,
        "--min-support",
        str(scenario.min_support),
        "--min-confidence",
        str(scenario.min_confidence),
        "--min-items-per-basket",
        str(scenario.min_items_per_basket),
        "--num-partitions",
        str(scenario.num_partitions),
        "--run-name",
        scenario.run_name,
    ]


def output_directory(run_name: str, results_dir: Path) -> Path:
    return results_dir / run_name


def execute_scenario(
    scenario: Scenario,
    *,
    timeout_seconds: int,
) -> Tuple[RunResult, List[str]]:
    command = spark_command(scenario)
    started = time.monotonic()
    try:
        completed = run_command(command, timeout=timeout_seconds)
        result = RunResult(
            status="success" if completed.returncode == 0 else "failed",
            exit_code=completed.returncode,
            wall_clock_seconds=time.monotonic() - started,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )
    except subprocess.TimeoutExpired as error:
        cleanup_commands = kill_spark_processes()
        time.sleep(1)
        remaining = spark_processes_after_timeout()
        result = RunResult(
            status="timeout",
            exit_code=None,
            wall_clock_seconds=time.monotonic() - started,
            stdout=_decode_timeout_value(error.output),
            stderr=_decode_timeout_value(error.stderr),
            timed_out=True,
            cleanup_commands=cleanup_commands,
            remaining_spark_processes=remaining,
        )
    return result, command


def tail_text(text: str, max_chars: int = 12000) -> str:
    if len(text) <= max_chars:
        return text
    return "[...dipotong...]\n" + text[-max_chars:]


def environment_metadata() -> Dict[str, object]:
    host = socket.gethostname()
    cpu_count = os.cpu_count()
    ram_bytes = _host_ram_bytes()
    spark_image = _image_id("apache/spark:3.5.6")
    hadoop_image = _image_id("apache/hadoop:3.4.3")
    container_cpu_count = _container_cpu_count()
    container_ram_bytes = _container_ram_bytes()
    return {
        "spark_image": spark_image,
        "spark_image_ref": "apache/spark:3.5.6",
        "hadoop_image": hadoop_image,
        "hadoop_image_ref": "apache/hadoop:3.4.3",
        "hostname": host,
        "host_platform": platform.platform(),
        "host_python_version": platform.python_version(),
        "cpu_count": cpu_count,
        "ram_bytes": ram_bytes,
        "container_cpu_count": container_cpu_count,
        "container_ram_bytes": container_ram_bytes,
    }


def _image_id(image: str) -> str:
    result = run_command(["docker", "inspect", image, "--format", "{{.Id}}"])
    return result.stdout.strip() if result.returncode == 0 else "unknown"


def _container_cpu_count() -> Optional[int]:
    result = run_command(
        ["docker", "exec", SPARK_CONTAINER, "nproc"]
    )
    if result.returncode != 0:
        return None
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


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
        status.dwLength = ctypes.sizeof(MemoryStatusEx)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return int(status.ullTotalPhys)
        return None

    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        page_count = os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, ValueError, OSError):
        return None
    if page_size <= 0 or page_count <= 0:
        return None
    return int(page_size * page_count)


def _container_ram_bytes() -> Optional[int]:
    result = run_command(
        [
            "docker",
            "exec",
            SPARK_CONTAINER,
            "python3",
            "-c",
            (
                "text=open('/proc/meminfo').readline(); "
                "print(int(text.split()[1]) * 1024)"
            ),
        ]
    )
    if result.returncode != 0:
        return None
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


def write_metadata(
    scenario: Scenario,
    result: RunResult,
    command: Sequence[str],
    *,
    results_dir: Path,
    requested_timeout_seconds: int,
    file_hashes: Dict[str, str],
    run_started_utc: str,
) -> Path:
    """Tulis _meta.json tanpa mengubah output CSV/JSON dari Spark."""
    metadata_dir = output_directory(scenario.run_name, results_dir)
    metadata_dir.mkdir(parents=True, exist_ok=True)
    metadata_path = metadata_dir / "_meta.json"

    metadata = {
        "run_name": scenario.run_name,
        "command": command_text(command),
        "timestamp_utc": run_started_utc,
        "git_branch": git_branch(),
        "git_commit": git_commit(),
        "script_sha256": file_hashes["script_sha256"],
        "dataset_transaction_sha256": file_hashes[
            "dataset_transaction_sha256"
        ],
        "dataset_product_sha256": file_hashes["dataset_product_sha256"],
        "preprocess_script_sha256": file_hashes["preprocess_script_sha256"],
        "runner_sha256": file_hashes["runner_sha256"],
        "manifest_sha256": file_hashes["manifest_sha256"],
        **environment_metadata(),
        "status": result.status,
        "exit_code": result.exit_code,
        "timeout_seconds": requested_timeout_seconds,
        "wall_clock_seconds": round(result.wall_clock_seconds, 3),
        "stdout_tail": tail_text(result.stdout),
        "stderr_tail": tail_text(result.stderr),
        "timeout_cleanup_commands": list(result.cleanup_commands),
        "spark_processes_after_timeout": (
            result.remaining_spark_processes
            if result.timed_out
            else "not applicable"
        ),
        "parameters": {
            "min_support": scenario.min_support,
            "min_confidence": scenario.min_confidence,
            "min_items_per_basket": scenario.min_items_per_basket,
            "num_partitions": scenario.num_partitions,
            "repetition": scenario.repetition,
        },
    }
    metadata_path.write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return metadata_path


def append_aggregate_row(
    scenario: Scenario,
    result: RunResult,
    *,
    aggregate_csv: Path,
    requested_timeout_seconds: int,
    run_started_utc: str,
) -> None:
    aggregate_csv.parent.mkdir(parents=True, exist_ok=True)
    exists = aggregate_csv.is_file()
    with aggregate_csv.open("a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=AGGREGATE_FIELDS)
        if not exists:
            writer.writeheader()
        writer.writerow(
            {
                "run_name": scenario.run_name,
                "status": result.status,
                "exit_code": (
                    "" if result.exit_code is None else result.exit_code
                ),
                "timeout_seconds": requested_timeout_seconds,
                "wall_clock_seconds": f"{result.wall_clock_seconds:.3f}",
                "min_support": scenario.min_support,
                "min_confidence": scenario.min_confidence,
                "min_items_per_basket": scenario.min_items_per_basket,
                "num_partitions": scenario.num_partitions,
                "repetition": scenario.repetition,
                "timestamp_utc": run_started_utc,
                "git_commit": git_commit(),
            }
        )


def select_scenarios(
    scenarios: Dict[str, Scenario],
    args: argparse.Namespace,
    results_dir: Path,
) -> List[Scenario]:
    if args.batch and args.run_names:
        raise RunnerError("Gunakan --batch atau --run, jangan keduanya.")
    if not args.batch and not args.run_names:
        raise RunnerError("Pilih run dengan --run atau gunakan --batch.")

    if args.batch:
        selected = []
        for scenario in scenarios.values():
            output_exists = output_directory(
                scenario.run_name, results_dir
            ).exists()
            if args.skip_existing and output_exists:
                continue
            selected.append(scenario)
        return selected

    selected = []
    for run_name in args.run_names:
        if run_name in FORBIDDEN_RUN_NAMES:
            raise RunnerError(
                f"nama run terlarang: {run_name}. "
                "Gunakan nama run eksperimen yang diawali exp_ atau sens_."
            )
        if run_name == TEST_TIMEOUT_RUN_NAME:
            selected.append(
                Scenario(
                    run_name=TEST_TIMEOUT_RUN_NAME,
                    min_support=0.010,
                    min_confidence=0.40,
                    min_items_per_basket=1,
                    num_partitions=8,
                    repetition=1,
                    note="uji timeout runner",
                )
            )
            continue
        if run_name not in scenarios:
            raise RunnerError(
                f"Run tidak ada di manifest: {run_name}"
            )
        selected.append(scenarios[run_name])
    return selected


def assert_output_absent(scenario: Scenario, results_dir: Path) -> None:
    output_path = output_directory(scenario.run_name, results_dir)
    if output_path.exists():
        raise RunnerError(
            f"Folder output sudah ada, run ditolak: {output_path}"
        )


def print_dry_run(scenario: Scenario, timeout_seconds: int) -> None:
    print("[DRY RUN]")
    print("run_name:", scenario.run_name)
    print("command:", command_text(spark_command(scenario)))
    print("timeout_seconds:", timeout_seconds)


def execute_selected(
    selected: Iterable[Scenario],
    args: argparse.Namespace,
    results_dir: Path,
    aggregate_csv: Path,
    file_hashes: Dict[str, str],
) -> int:
    for scenario in selected:
        validate_scenario(scenario)
        assert_output_absent(scenario, results_dir)

        if args.dry_run:
            print_dry_run(scenario, args.timeout_seconds)
            continue

        output_directory(scenario.run_name, results_dir).mkdir(
            parents=True, exist_ok=True
        )
        run_started_utc = datetime.now(timezone.utc).isoformat()
        result, command = execute_scenario(
            scenario,
            timeout_seconds=args.timeout_seconds,
        )
        metadata_path = write_metadata(
            scenario,
            result,
            command,
            requested_timeout_seconds=args.timeout_seconds,
            results_dir=results_dir,
            file_hashes=file_hashes,
            run_started_utc=run_started_utc,
        )
        append_aggregate_row(
            scenario,
            result,
            aggregate_csv=aggregate_csv,
            requested_timeout_seconds=args.timeout_seconds,
            run_started_utc=run_started_utc,
        )
        print(
            f"[{result.status.upper()}] {scenario.run_name}: "
            f"exit_code={result.exit_code}, "
            f"wall_clock={result.wall_clock_seconds:.3f}s, "
            f"metadata={metadata_path}"
        )

        if result.status != "success" and not args.continue_on_error:
            print(
                "Loop dihentikan karena run tidak sukses. "
                "Gunakan --continue-on-error bila ingin melanjutkan.",
                file=sys.stderr,
            )
            return 1
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        args = parse_args(argv)
        if args.timeout_seconds <= 0:
            raise RunnerError("--timeout-seconds harus lebih besar dari 0.")
        if args.skip_existing and not args.batch:
            raise RunnerError("--skip-existing hanya berlaku dengan --batch.")

        scenarios_path = args.scenarios.resolve()
        scenarios = read_scenarios(scenarios_path)
        selected = select_scenarios(scenarios, args, DEFAULT_RESULTS_DIR)

        if args.dry_run:
            for scenario in selected:
                validate_scenario(scenario)
                assert_output_absent(scenario, DEFAULT_RESULTS_DIR)
                print_dry_run(scenario, args.timeout_seconds)
            return 0

        file_hashes = verify_critical_file_hashes(scenarios_path)
        preflight_check()
        return execute_selected(
            selected,
            args,
            DEFAULT_RESULTS_DIR,
            DEFAULT_AGGREGATE_CSV,
            file_hashes,
        )
    except RunnerError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("ERROR: eksekusi dibatalkan pengguna.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
