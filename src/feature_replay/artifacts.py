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


def _digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def inventory(run: Path, prediction_rows: int) -> dict[str, Any]:
    return {
        "schema_version": INVENTORY_VERSION,
        "prediction_rows": prediction_rows,
        "sha256": {name: _digest(run / name) for name in ARTIFACT_FILES if name != "manifest.json"},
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
    record = read_object(manifest).get("artifacts")
    if not isinstance(record, dict) or record.get("schema_version") != INVENTORY_VERSION:
        raise ValueError(f"{manifest}: missing or unsupported artifact inventory")
    checksums = record.get("sha256")
    if not isinstance(checksums, dict):
        raise ValueError(f"{manifest}: missing artifact checksums")
    for name in ARTIFACT_FILES:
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("verify", help="Verify one completed run").add_argument("run", type=Path)
    args = parser.parse_args()
    try:
        verify(args.run)
    except ValueError as error:
        parser.exit(1, f"{error}\n")
    print(f"Verified {args.run}")


if __name__ == "__main__":
    main()
