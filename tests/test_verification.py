import os
from pathlib import Path
from uuid import uuid4

import pytest
from redis import Redis

from feature_replay.contracts import Features, Order
from feature_replay.data import write_orders
from feature_replay.offline import Comparison
from feature_replay.online import Replay, Store
from feature_replay.verification import cohort_overlap, leakage, recovery, verify_late_arrival


def test_cohort_overlap_matches_customer_and_time_independently_of_features() -> None:
    empty = Features()
    known = Features(1, 25, 50)
    profile = [Comparison("a", 100, known, known), Comparison("a", 200, known, known)]
    control = [
        Comparison("b", 100, empty, empty),
        Comparison("a", 300, known, known),
        Comparison("a", 100, empty, known),
    ]
    assert cohort_overlap(profile, control) == {"shared": 1, "profile_only": 1, "control_only": 2}
    assert cohort_overlap(control, control) == {"shared": 3, "profile_only": 0, "control_only": 0}
    assert cohort_overlap([], control) == {"shared": 0, "profile_only": 0, "control_only": 3}


def test_leakage_counts_rows_once_and_tracks_each_feature() -> None:
    rows = [
        Comparison("a", 100, Features(1, 25, 50), Features(2, 200, 1)),
        Comparison("b", 100, Features(1, 25, 50), Features(1, 25, 50)),
    ]
    result, examples = leakage(rows)
    assert result["affected_rows"] == 1
    assert result["leakage_rate"] == 0.5
    assert result["mean_absolute_difference"]["spend_30d_pence"] == 87.5
    assert all(value["affected_rows"] == 1 for value in result["features"].values())
    assert examples == rows[:1]


def test_resume_after_worker_process_exits(tmp_path: Path) -> None:
    url = os.getenv("FEATURE_REPLAY_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set FEATURE_REPLAY_TEST_REDIS_URL to run the real Redis test")
    with Redis.from_url(url) as client:
        namespace = f"test-{uuid4().hex}"
        orders = [
            Order("new", "a", 500, 500, 20),
            Order("older", "a", 400, 550, 15),
            Order("other", "b", 500, 550, 10),
        ]
        path = tmp_path / "orders.parquet"
        try:
            write_orders(path, orders)
            store = Store(client, namespace)
            Replay(store, orders).advance(625)
            result = recovery(path, orders, store, 625, url, namespace)
            assert result["restart_equal"] and result["duplicates_equal"]
            assert verify_late_arrival(tmp_path, Store(client, f"{namespace}-late"))
        finally:
            keys = list(client.scan_iter(match=f"feature-replay:{namespace}*"))
            if keys:
                client.delete(*keys)
