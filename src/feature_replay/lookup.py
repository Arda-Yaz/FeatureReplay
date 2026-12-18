"""Retrieve a customer's historical feature snapshot from an order Parquet file."""

import argparse
import json
from dataclasses import asdict
from pathlib import Path

import duckdb

from .cli import parse_timestamp
from .offline import historical
from .verification import iso


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("orders", type=Path)
    parser.add_argument("--customer-id", required=True)
    parser.add_argument("--as-of", type=parse_timestamp, required=True)
    args = parser.parse_args()

    try:
        (snapshot,) = historical(args.orders, [(args.customer_id, args.as_of)])
    except (duckdb.Error, ValueError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")
    print(
        json.dumps(
            {
                "customer_id": snapshot.customer_id,
                "as_of": iso(snapshot.as_of),
                "features": asdict(snapshot.features),
            }
        )
    )


if __name__ == "__main__":
    main()
