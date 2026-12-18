"""Independent DuckDB feature calculations over the immutable order history."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import duckdb

from .contracts import DAY, Features, Snapshot


@dataclass(frozen=True, slots=True)
class Comparison:
    customer_id: str
    as_of: int
    correct: Features
    naive: Features


def _load_orders(db: duckdb.DuckDBPyConnection, path: Path) -> None:
    db.execute(
        """
        CREATE TEMP TABLE orders AS
        SELECT DISTINCT order_id, customer_id, epoch(event_time)::BIGINT AS event_time,
               epoch(available_at)::BIGINT AS available_at, amount_pence
        FROM read_parquet(?)
        """,
        [str(path)],
    )
    negative = db.execute("SELECT order_id FROM orders WHERE amount_pence < 0 LIMIT 1").fetchone()
    if negative is not None:
        raise ValueError(f"negative purchase amount for order {negative[0]}")
    conflict = db.execute(
        "SELECT order_id FROM orders GROUP BY order_id HAVING count(*) > 1 LIMIT 1"
    ).fetchone()
    if conflict is not None:
        raise ValueError(f"conflicting duplicate order {conflict[0]}")


def _feature_columns(visibility: str) -> str:
    # Both calculations have the same feature contract. Only eligibility differs.
    return f"""
        count(o.event_time) FILTER (WHERE o.event_time > r.as_of - {7 * DAY} {visibility}),
        coalesce(sum(o.amount_pence)
            FILTER (WHERE o.event_time > r.as_of - {30 * DAY} {visibility}), 0),
        r.as_of - max(o.event_time) FILTER (WHERE true {visibility})
    """


_KNOWN = "AND o.available_at <= r.as_of"


def historical(path: Path, requests: Sequence[tuple[str, int]]) -> list[Snapshot]:
    """Retrieve point-in-time features for each request, in input order."""
    if not requests:
        return []
    with duckdb.connect() as db:
        _load_orders(db, path)
        db.execute(
            "CREATE TEMP TABLE requests (request_id BIGINT, customer_id VARCHAR, as_of BIGINT)"
        )
        db.executemany(
            "INSERT INTO requests VALUES (?, ?, ?)",
            [(index, customer, as_of) for index, (customer, as_of) in enumerate(requests)],
        )
        rows = db.execute(
            f"""
            SELECT r.customer_id, r.as_of, {_feature_columns(_KNOWN)}
            FROM requests r
            LEFT JOIN orders o ON r.customer_id = o.customer_id AND o.event_time <= r.as_of
            GROUP BY r.request_id, r.customer_id, r.as_of
            ORDER BY r.request_id
            """
        ).fetchall()
    return [
        Snapshot(customer, as_of, Features(count, spend, age))
        for customer, as_of, count, spend, age in rows
    ]


def evaluate(path: Path) -> list[Comparison]:
    """Compare both retrieval strategies over the same daily active-customer cohort."""
    with duckdb.connect() as db:
        _load_orders(db, path)
        rows = db.execute(
            f"""
            WITH bounds AS (
                SELECT timezone('Europe/London', to_timestamp(min(event_time)))::DATE AS first_day,
                       timezone('Europe/London', to_timestamp(max(event_time)))::DATE AS last_day
                FROM orders
            ), daily_times AS (
                SELECT epoch(timezone('Europe/London', day + INTERVAL '11 hours'))::BIGINT AS as_of
                FROM bounds,
                LATERAL generate_series(first_day + 30, last_day, INTERVAL '1 day') AS days(day)
            ), requests AS (
                SELECT DISTINCT o.customer_id, d.as_of
                FROM daily_times d JOIN orders o
                  ON o.event_time > d.as_of - {30 * DAY}
                 AND o.event_time <= d.as_of AND o.available_at <= d.as_of
            )
            SELECT r.customer_id, r.as_of, {_feature_columns(_KNOWN)}, {_feature_columns("")}
            FROM requests r
            -- Each request already has a known order in the 30-day window, so an older order
            -- cannot alter the most recent known order in either calculation.
            JOIN orders o ON r.customer_id = o.customer_id
                         AND o.event_time > r.as_of - {30 * DAY} AND o.event_time <= r.as_of
            GROUP BY r.customer_id, r.as_of
            ORDER BY r.as_of, r.customer_id
            """
        ).fetchall()
    return [
        Comparison(customer, as_of, Features(*values[:3]), Features(*values[3:]))
        for customer, as_of, *values in rows
    ]
