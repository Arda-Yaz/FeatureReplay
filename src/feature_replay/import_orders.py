"""Validate a CSV order history and write arrival-sorted Parquet."""

import argparse
import csv
from pathlib import Path

from .cli import parse_timestamp
from .contracts import Order
from .data import write_orders

FIELDS = ("order_id", "customer_id", "event_time", "available_at", "amount_pence")


def import_orders(source: Path, output: Path) -> int:
    orders: dict[str, Order] = {}
    with source.open(encoding="utf-8-sig", newline="") as file:
        rows = csv.reader(file, strict=True)
        try:
            if next(rows, None) != list(FIELDS):
                raise ValueError(f"expected header {','.join(FIELDS)}")
            for row in rows:
                if len(row) != len(FIELDS):
                    raise ValueError("expected five order fields")
                order_id, customer_id, event, available, amount = row
                if not order_id.strip() or not customer_id.strip():
                    raise ValueError("order_id and customer_id must be nonempty")
                order = Order(
                    order_id,
                    customer_id,
                    parse_timestamp(event),
                    parse_timestamp(available),
                    int(amount),
                )
                if orders.setdefault(order_id, order) != order:
                    raise ValueError(f"conflicting duplicate order {order_id}")
        except (csv.Error, ValueError, argparse.ArgumentTypeError) as error:
            raise ValueError(f"{source}, line {max(1, rows.line_num)}: {error}") from error
    write_orders(output, orders.values())
    return len(orders)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("parquet", type=Path)
    args = parser.parse_args()
    try:
        count = import_orders(args.csv, args.parquet)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(f"Wrote {count:,} orders to {args.parquet}")


if __name__ == "__main__":
    main()
