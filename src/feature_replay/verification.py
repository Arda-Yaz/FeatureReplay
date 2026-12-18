"""Independent checks exercised by the demo and integration tests."""

import csv
import gzip
import os
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import astuple
from datetime import UTC, datetime
from io import TextIOWrapper
from pathlib import Path
from typing import Any

from .contracts import DAY, Features, Order, Snapshot
from .data import read_orders, write_orders
from .offline import Comparison, historical
from .online import Replay, Store

FEATURES = (
    "orders_7d",
    "spend_30d_pence",
    "seconds_since_last_order",
)
CRASH_EXIT = 77


def iso(as_of: int) -> str:
    return datetime.fromtimestamp(as_of, UTC).isoformat().replace("+00:00", "Z")


def cohort_overlap(profile: Sequence[Comparison], control: Sequence[Comparison]) -> dict[str, int]:
    """Compare the unique customer and prediction-time pairs emitted by evaluate()."""
    profile_keys = {(row.customer_id, row.as_of) for row in profile}
    shared = sum((row.customer_id, row.as_of) in profile_keys for row in control)
    return {
        "shared": shared,
        "profile_only": len(profile) - shared,
        "control_only": len(control) - shared,
    }


def leakage(rows: Sequence[Comparison]) -> tuple[dict[str, Any], list[Comparison]]:
    counts = dict.fromkeys(FEATURES, 0)
    differences = dict.fromkeys(FEATURES[:2], 0)
    affected = 0
    examples: list[Comparison] = []
    for row in rows:
        correct, naive = astuple(row.correct), astuple(row.naive)
        if correct != naive:
            affected += 1
            examples.append(row)
        for index, feature in enumerate(FEATURES):
            counts[feature] += correct[index] != naive[index]
            if index < 2:
                differences[feature] += abs(correct[index] - naive[index])
    total = len(rows)
    divisor = total or 1
    examples.sort(
        key=lambda row: (
            -abs(row.naive.orders_7d - row.correct.orders_7d),
            -abs(row.naive.spend_30d_pence - row.correct.spend_30d_pence),
            row.as_of,
            row.customer_id,
        )
    )
    return {
        "prediction_rows": total,
        "affected_rows": affected,
        "leakage_rate": affected / divisor,
        "features": {
            name: {"affected_rows": count, "rate": count / divisor}
            for name, count in counts.items()
        },
        "mean_absolute_difference": {name: value / divisor for name, value in differences.items()},
    }, examples[:5]


def export_predictions(
    path: Path, rows: Sequence[Comparison], *, dataset_version: str, contract_version: str
) -> None:
    with (
        path.open("wb") as raw,
        gzip.GzipFile(filename="", fileobj=raw, mode="wb", compresslevel=1, mtime=0) as compressed,
        TextIOWrapper(compressed, encoding="utf-8", newline="") as output,
    ):
        writer = csv.writer(output)
        writer.writerow(
            ["customer_id", "as_of", "dataset_version", "feature_contract_version"]
            + [f"{mode}_{name}" for mode in ("correct", "naive") for name in FEATURES]
        )
        for row in rows:
            writer.writerow(
                (row.customer_id, iso(row.as_of), dataset_version, contract_version)
                + astuple(row.correct)
                + astuple(row.naive)
            )


def export_leakage_orders(
    path: Path, examples: Sequence[Comparison], orders: Sequence[Order]
) -> None:
    """Explain the event-time-only values for the selected predictions."""
    orders_by_customer: dict[str, dict[str, Order]] = {row.customer_id: {} for row in examples}
    for order in orders:
        if (customer_orders := orders_by_customer.get(order.customer_id)) is not None:
            customer_orders[order.order_id] = order  # Exact redeliveries count once.

    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.writer(output)
        writer.writerow(
            [
                "customer_id",
                "as_of",
                "order_id",
                "event_time",
                "available_at",
                "orders_7d_contribution",
                "spend_30d_pence_contribution",
                "sets_naive_recency",
            ]
        )
        for row in examples:
            for order in orders_by_customer[row.customer_id].values():
                if not order.event_time <= row.as_of < order.available_at:
                    continue
                age = row.as_of - order.event_time
                count = int(age < 7 * DAY)
                spend = order.amount_pence if age < 30 * DAY else 0
                sets_recency = (
                    age == row.naive.seconds_since_last_order
                    and age != row.correct.seconds_since_last_order
                )
                if count or spend or sets_recency:
                    writer.writerow(
                        [
                            row.customer_id,
                            iso(row.as_of),
                            order.order_id,
                            iso(order.event_time),
                            iso(order.available_at),
                            count,
                            spend,
                            int(sets_recency),
                        ]
                    )


def crash_worker(path: Path, store: Store, target: int, phase: str, offset: int) -> None:
    def stop(when: str, index: int) -> None:
        if when == phase and index == offset:
            os._exit(CRASH_EXIT)

    Replay(store, read_orders(path)).advance(target, on_order=stop)
    raise RuntimeError(f"Worker did not reach crash point {phase} order offset {offset}")


def recovery(
    path: Path, orders: Sequence[Order], store: Store, final_at: int, redis_url: str, namespace: str
) -> dict[str, Any]:
    sorted_orders = sorted(orders, key=lambda order: (order.available_at, order.order_id))
    if not sorted_orders:
        raise ValueError("Recovery requires at least one order")
    offset = len(sorted_orders) // 2
    target = sorted_orders[offset].available_at
    prior = Store(store.client, f"{namespace}-restart")
    for phase in ("before", "after"):
        process = subprocess.run(
            [
                sys.executable,
                "-m",
                "feature_replay.demo",
                "--worker-crash",
                str(path),
                redis_url,
                f"{namespace}-restart",
                str(target),
                phase,
                str(offset),
            ],
            check=False,
            timeout=180,
        )
        if process.returncode != CRASH_EXIT:
            raise RuntimeError(f"Worker exited with code {process.returncode} at {phase} commit")
        expected_offset = offset + (phase == "after")
        if prior.checkpoint() != expected_offset or prior.read(sorted_orders[0].customer_id):
            raise RuntimeError(f"Worker exposed partial state or saved wrong offset at {phase}")

    Replay(prior, orders).advance(final_at)
    duplicate = Store(store.client, f"{namespace}-duplicate")
    Replay(duplicate, [*orders, *sorted_orders[::10]]).advance(final_at)
    clean_digest = store.digest()
    restart_digest, duplicate_digest = prior.digest(), duplicate.digest()
    return {
        "clean_digest": clean_digest,
        "restart_digest": restart_digest,
        "duplicate_digest": duplicate_digest,
        "restart_equal": restart_digest == clean_digest and prior.checkpoint() == len(orders),
        "duplicates_equal": (
            duplicate_digest == clean_digest
            and duplicate.checkpoint() == len(orders) + len(sorted_orders[::10])
        ),
        "crashed_at_order_offset": offset,
        "injected_duplicates": len(sorted_orders[::10]),
    }


def verify_late_arrival(cache: Path, store: Store) -> bool:
    day = 1_296_000_000
    event, t11, t12 = (day + hour * 3600 for hour in (10, 11, 12))
    late = Order("late", "demo-customer", event, t12, 500)
    original, received = cache / "late-original.parquet", cache / "late-received.parquet"
    write_orders(original, [])
    write_orders(received, [late])
    expected_11 = Snapshot(late.customer_id, t11, Features())
    expected_12 = Snapshot(late.customer_id, t12, Features(1, 500, 7200))
    prior = historical(original, [(late.customer_id, t11)])
    replay = Replay(store, [late])
    replay.advance(t11)
    actual_11 = store.read(late.customer_id)
    replay.advance(t12)
    actual_12 = store.read(late.customer_id)
    after = historical(received, [(late.customer_id, t11), (late.customer_id, t12)])
    return (
        prior == [expected_11]
        and after == [expected_11, expected_12]
        and actual_11 == expected_11
        and actual_12 == expected_12
    )
