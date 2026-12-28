"""Retrieve a customer's historical feature snapshot from an order Parquet file."""

import argparse
import csv
import json
import sys
from collections.abc import Iterable
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TextIO

import duckdb

from .cli import parse_timestamp
from .contracts import Snapshot
from .offline import historical
from .verification import iso


def _requests(path: Path) -> list[tuple[str, int]]:
    requests = []
    with path.open(encoding="utf-8-sig", newline="") as file:
        rows = csv.reader(file, strict=True)
        try:
            if next(rows, None) != ["customer_id", "as_of"]:
                raise ValueError("expected header customer_id,as_of")
            for row in rows:
                if len(row) != 2 or not row[0].strip():
                    raise ValueError("expected a nonempty customer ID and timestamp")
                requests.append((row[0], parse_timestamp(row[1])))
        except (csv.Error, ValueError, argparse.ArgumentTypeError) as error:
            raise ValueError(f"{path}, line {max(1, rows.line_num)}: {error}") from error
    return requests


def _write_snapshots(output: TextIO, snapshots: Iterable[Snapshot]) -> None:
    for snapshot in snapshots:
        print(
            json.dumps(
                {
                    "customer_id": snapshot.customer_id,
                    "as_of": iso(snapshot.as_of),
                    "features": asdict(snapshot.features),
                }
            ),
            file=output,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("orders", type=Path)
    parser.add_argument("--customer-id")
    parser.add_argument("--as-of", type=parse_timestamp)
    parser.add_argument("--requests", type=Path, help="CSV with customer_id and as_of columns")
    parser.add_argument(
        "--output", type=Path, help="Write JSON Lines to this file instead of stdout"
    )
    args = parser.parse_args()
    if args.requests is not None:
        if args.customer_id is not None or args.as_of is not None:
            parser.error("--requests cannot be combined with --customer-id or --as-of")
    try:
        if args.requests is not None:
            requests = _requests(args.requests)
        else:
            if args.customer_id is None or args.as_of is None:
                parser.error("supply --requests or both --customer-id and --as-of")
            requests = [(args.customer_id, args.as_of)]
        snapshots = historical(args.orders, requests)
        if args.output is None:
            _write_snapshots(sys.stdout, snapshots)
        else:
            with TemporaryDirectory(dir=args.output.parent) as temporary:
                staged = Path(temporary) / "snapshots.jsonl"
                with staged.open("w", encoding="utf-8", newline="\n") as output:
                    _write_snapshots(output, snapshots)
                staged.replace(args.output)
    except (duckdb.Error, OSError, ValueError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
