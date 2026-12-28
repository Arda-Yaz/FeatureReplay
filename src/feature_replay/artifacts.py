"""Verify a completed demo run using its manifest."""

import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

from .verification import FEATURES

ARTIFACT_FILES = (
    "report.json",
    "benchmark.json",
    "manifest.json",
    "leakage_examples.csv",
    "leakage_orders.csv",
    "parity_mismatches.csv",
    "predictions.csv.gz",
)
INVENTORY_VERSION = 1
OFFLINE_ARTIFACT_FILES = tuple(
    name for name in ARTIFACT_FILES if name not in {"benchmark.json", "parity_mismatches.csv"}
)


def _digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def inventory(run: Path, prediction_rows: int, *, offline: bool = False) -> dict[str, Any]:
    files = OFFLINE_ARTIFACT_FILES if offline else ARTIFACT_FILES
    return {
        "schema_version": INVENTORY_VERSION,
        "prediction_rows": prediction_rows,
        "sha256": {name: _digest(run / name) for name in files if name != "manifest.json"},
    }


def read_object(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"{path}: {error}") from error
    if not isinstance(value, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return value


def verify(run: Path) -> None:
    manifest = run / "manifest.json"
    metadata = read_object(manifest)
    record = metadata.get("artifacts")
    if not isinstance(record, dict) or record.get("schema_version") != INVENTORY_VERSION:
        raise ValueError(f"{manifest}: missing or unsupported artifact inventory")
    checksums = record.get("sha256")
    if not isinstance(checksums, dict):
        raise ValueError(f"{manifest}: missing artifact checksums")
    files = OFFLINE_ARTIFACT_FILES if metadata.get("run_mode") == "offline" else ARTIFACT_FILES
    for name in files:
        if name == "manifest.json":
            continue
        path = run / name
        try:
            digest = _digest(path)
        except OSError as error:
            raise ValueError(f"{path}: {error}") from error
        if digest != checksums.get(name):
            raise ValueError(f"{path}: checksum mismatch")

    prediction_path = run / "predictions.csv.gz"
    expected = ["customer_id", "as_of", "dataset_version", "feature_contract_version"] + [
        f"{mode}_{name}" for mode in ("correct", "naive") for name in FEATURES
    ]
    try:
        with gzip.open(prediction_path, "rt", encoding="utf-8", newline="") as file:
            rows = csv.reader(file, strict=True)
            if next(rows, None) != expected:
                raise ValueError("invalid prediction columns")
            count = 0
            for row in rows:
                if len(row) != len(expected):
                    raise ValueError(f"invalid prediction row {rows.line_num}")
                count += 1
            if count != record.get("prediction_rows"):
                raise ValueError("prediction row count does not match the manifest")
    except (OSError, EOFError, ValueError, csv.Error) as error:
        raise ValueError(f"{prediction_path}: {error}") from error


def compare(before: Path, after: Path) -> dict[str, Any]:
    manifests = [read_object(run / "manifest.json") for run in (before, after)]
    reports = [read_object(run / "report.json") for run in (before, after)]
    benchmarks = [
        {} if manifest.get("run_mode") == "offline" else read_object(run / "benchmark.json")
        for run, manifest in zip((before, after), manifests, strict=True)
    ]
    warnings = []
    if any(
        manifests[0].get(field) != manifests[1].get(field)
        for field in ("dataset_version", "delay_profile", "delay_seed", "cohort")
    ):
        warnings.append("Dataset or cohort settings differ. Prediction populations may differ.")
    contract_matches = manifests[0].get("feature_contract_version") is not None and manifests[
        0
    ].get("feature_contract_version") == manifests[1].get("feature_contract_version")
    if not contract_matches:
        warnings.append("Feature contracts differ or are unknown. Leakage deltas are unavailable.")
    workload_keys = (
        "connection_mode",
        "concurrency",
        "warmup_requests",
        "requests",
        "customer_sample_size",
    )
    workload_matches = all(
        benchmarks[0].get(key) is not None and benchmarks[0].get(key) == benchmarks[1].get(key)
        for key in workload_keys
    )
    if not workload_matches:
        warnings.append(
            "Benchmark workloads differ or are unknown. Benchmark deltas are unavailable."
        )
    if benchmarks[0].get("environment") != benchmarks[1].get("environment"):
        warnings.append("Benchmark environments differ.")

    def metric(left: Any, right: Any, comparable: bool = True, scale: int = 1) -> dict[str, Any]:
        delta = None
        if comparable and type(left) in (int, float) and type(right) in (int, float):
            delta = (right - left) * scale
        return {"before": left, "after": right, "delta": delta}

    left_leakage, right_leakage = (report.get("leakage", {}) for report in reports)
    left_parity, right_parity = (report.get("parity", {}) for report in reports)
    return {
        "warnings": warnings,
        "prediction_rows": metric(
            left_leakage.get("prediction_rows"), right_leakage.get("prediction_rows")
        ),
        "affected_rows": metric(
            left_leakage.get("affected_rows"), right_leakage.get("affected_rows"), contract_matches
        ),
        "leakage_rate_percentage_points": metric(
            left_leakage.get("leakage_rate"),
            right_leakage.get("leakage_rate"),
            contract_matches,
            100,
        ),
        "parity": {
            key: metric(left_parity.get(key), right_parity.get(key))
            for key in (
                "redis_rows_checked",
                "redis_mismatches",
                "http_rows_checked",
                "http_mismatches",
            )
        },
        "benchmark": {
            key: metric(benchmarks[0].get(key), benchmarks[1].get(key), workload_matches)
            for key in ("errors", "p95_ms")
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("verify", help="Verify one completed run").add_argument("run", type=Path)
    comparison = commands.add_parser("compare", help="Compare two completed runs")
    comparison.add_argument("before", type=Path)
    comparison.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "verify":
            verify(args.run)
            print(f"Verified {args.run}")
        else:
            print(json.dumps(compare(args.before, args.after), indent=2))
    except ValueError as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
