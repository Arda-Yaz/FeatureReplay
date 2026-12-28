import argparse
import asyncio
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis import Redis
from redis.exceptions import ConnectionError, ResponseError

from feature_replay import api, artifacts, demo, online, prune
from feature_replay.api import create_app
from feature_replay.contracts import DAY, Features, Order, Snapshot
from feature_replay.data import read_orders, write_orders
from feature_replay.offline import historical
from feature_replay.online import PublicationConflict, Replay, ReplayUnavailable, Store


@pytest.fixture
def redis_client() -> Iterator[Redis]:
    url = os.environ.get("FEATURE_REPLAY_TEST_REDIS_URL")
    if not url:
        pytest.skip("set FEATURE_REPLAY_TEST_REDIS_URL to run Redis tests")
    client = Redis.from_url(url)
    client.ping()
    yield client
    client.close()


@pytest.fixture
def namespace(redis_client: Redis) -> Iterator[str]:
    namespace = f"test-{uuid4().hex}"
    yield namespace
    keys = list(redis_client.scan_iter(match=f"feature-replay:{namespace}*:*"))
    if keys:
        redis_client.delete(*keys)


def test_arrivals_and_idle_expiration(redis_client: Redis, namespace: str) -> None:
    store = Store(redis_client, namespace)
    orders = [
        Order("late", "alice", 10 * 3600, 12 * 3600, 500),
        Order("newer", "alice", 11 * 3600, 11 * 3600, 125),
    ]
    replay = Replay(store, orders)
    replay.advance(11 * 3600)
    assert store.read("alice") == Snapshot("alice", 11 * 3600, Features(1, 125, 0))
    replay.advance(12 * 3600)
    assert store.read("alice") == Snapshot("alice", 12 * 3600, Features(2, 625, 3600))
    replay.advance(7 * DAY + 10 * 3600)
    assert store.read("alice") == Snapshot(
        "alice", 7 * DAY + 10 * 3600, Features(1, 625, 7 * DAY - 3600)
    )
    replay.advance(30 * DAY + 11 * 3600)
    assert store.read("alice") == Snapshot("alice", 30 * DAY + 11 * 3600, Features(0, 0, 30 * DAY))


def test_very_late_orders(redis_client: Redis, namespace: str) -> None:
    store = Store(redis_client, namespace)
    replay = Replay(
        store, [Order("week", "alice", 0, 8 * DAY, 70), Order("month", "bob", 0, 31 * DAY, 400)]
    )
    replay.advance(8 * DAY)
    assert store.read("alice") == Snapshot("alice", 8 * DAY, Features(0, 70, 8 * DAY))
    replay.advance(31 * DAY)
    assert store.read("bob") == Snapshot("bob", 31 * DAY, Features(0, 0, 31 * DAY))


def test_zero_pence_purchase_expires(redis_client: Redis, namespace: str) -> None:
    store = Store(redis_client, namespace)
    replay = Replay(store, [Order("zero", "alice", 0, 0, 0), Order("paid", "alice", 0, 0, 500)])
    replay.advance(30 * DAY - 1)
    assert store.read("alice") == Snapshot("alice", 30 * DAY - 1, Features(0, 500, 30 * DAY - 1))
    replay.advance(30 * DAY)
    assert store.read("alice") == Snapshot("alice", 30 * DAY, Features(0, 0, 30 * DAY))


def test_spend_overflow_leaves_order_unapplied(redis_client: Redis, namespace: str) -> None:
    maximum = 2**63 - 1
    store = Store(redis_client, namespace)
    orders = [
        Order("first", "alice", 10, 10, maximum - 1),
        Order("limit", "alice", 11, 11, 1),
        Order("overflow", "alice", 12, 12, 1),
    ]
    replay = Replay(store, orders)
    replay.advance(11)
    assert store.read("alice") == Snapshot("alice", 11, Features(2, maximum, 0))

    prefix = f"feature-replay:{namespace}:"
    meta_key = f"{prefix}meta"
    previous_meta = redis_client.hgetall(meta_key)

    def feature_state() -> dict[bytes, bytes | None]:
        return {
            key: redis_client.dump(key)
            for key in redis_client.scan_iter(match=f"{prefix}*")
            if key != meta_key.encode()
        }

    before = feature_state()
    for _ in range(3):
        with pytest.raises(ResponseError, match="overflow"):
            Replay(store, orders).advance(12)
        assert store.checkpoint() == 2
        assert redis_client.hgetall(meta_key) == {**previous_meta, b"pending": b"12"}
        assert feature_state() == before
        assert store.read("alice") is None


@pytest.mark.parametrize(("phase", "expected_offset"), [("before", 1), ("after", 2)])
def test_unpublished_advance_resumes(
    redis_client: Redis, namespace: str, phase: str, expected_offset: int
) -> None:
    store = Store(redis_client, namespace)
    reference = Store(redis_client, f"{namespace}-ref")
    orders = [Order("1", "alice", 0, 0, 1), Order("2", "alice", 0, 0, 2)]
    replay = Replay(store, orders)
    replay.advance(-1)

    def interrupt(current_phase: str, offset: int) -> None:
        if current_phase == phase and offset == 1:
            raise RuntimeError("worker stopped")

    with pytest.raises(RuntimeError, match="worker stopped"):
        replay.advance(0, on_order=interrupt)
    assert store.checkpoint() == expected_offset
    status = store.status()
    assert status is not None
    assert (status.as_of, status.pending, status.next_offset) == (-1, 0, expected_offset)
    assert store.read("alice") is None
    with pytest.raises(ReplayUnavailable):
        store.read_many(["alice"])
    Replay(store, orders).advance(42)
    Replay(reference, orders).advance(42)
    assert store.read("alice") == Snapshot("alice", 42, Features(2, 3, 42))
    assert store.digest() == reference.digest()


def test_resume_after_first_expiration_batch(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Store(redis_client, namespace)
    clean = Store(redis_client, f"{namespace}-clean")
    orders = [Order(str(index), "alice", 0, 0, 5) for index in range(300)]
    replay = Replay(store, orders)
    reference = Replay(clean, orders)
    replay.advance(0)
    reference.advance(0)
    expire = store._expire

    for target in (7 * DAY, 30 * DAY):

        def interrupt(**kwargs: object) -> None:
            assert expire(**kwargs) == 256
            raise RuntimeError("paused during expiry")

        with monkeypatch.context() as patch:
            patch.setattr(store, "_expire", interrupt)
            with pytest.raises(RuntimeError, match="paused during expiry"):
                replay.advance(target)
        assert store.checkpoint() == 300
        assert store.read("alice") is None
        Replay(store, orders).advance(target)
        reference.advance(target)
        assert store.digest() == clean.digest()


def test_status_does_not_bind_unknown_namespace(redis_client: Redis, namespace: str) -> None:
    assert Store(redis_client, namespace).status() is None
    assert not list(redis_client.scan_iter(match=f"feature-replay:{namespace}:*"))


def test_preview_reports_idle_expirations_without_writes(
    redis_client: Redis, namespace: str
) -> None:
    store = Store(redis_client, namespace)
    order = Order("one", "alice", 0, 0, 100)
    orders = [order, order]
    assert store.preview(orders, 0)["deliveries"] == 2
    assert store.preview(orders, 0)["new_orders"] == 1
    assert store.status() is None
    replay = Replay(store, orders)
    replay.advance(0)
    before = store.digest()
    assert store.preview(orders, 30 * DAY) == {
        "as_of": 30 * DAY,
        "deliveries": 0,
        "new_orders": 0,
        "count_expirations": 1,
        "spend_expirations": 1,
    }
    assert store.digest() == before
    replay.advance(30 * DAY)
    assert store.read("alice") == Snapshot("alice", 30 * DAY, Features(0, 0, 30 * DAY))


def test_duplicates_and_namespace_binding(
    redis_client: Redis, namespace: str, tmp_path: Path
) -> None:
    clean, duplicates, conflict = (
        Store(redis_client, f"{namespace}-{suffix}") for suffix in ("clean", "dupe", "conflict")
    )
    order = Order("1", "alice", 1, 1, 20)
    Replay(clean, [order]).advance(10)
    path = tmp_path / "duplicates.parquet"
    write_orders(path, [order, order])
    Replay(duplicates, read_orders(path)).advance(10)
    assert clean.digest() == duplicates.digest()
    assert duplicates.checkpoint() == 2
    assert duplicates.read("alice") == historical(path, [("alice", 10)])[0]
    with pytest.raises(ValueError, match="different stream"):
        Replay(clean, [order, order])
    with pytest.raises(ValueError, match="conflicting duplicate order 1"):
        Replay(conflict, [order, Order("1", "alice", 1, 5, 20)])
    assert not list(redis_client.scan_iter(match=f"feature-replay:{namespace}-conflict:*"))
    Replay(conflict, [order]).advance(10)
    assert conflict.digest() == clean.digest()


def test_http_snapshot(redis_client: Redis, namespace: str) -> None:
    store = Store(redis_client, namespace)
    app = create_app(store)
    assert _get_customer(app, "alice").status_code == 503
    Replay(store, [Order("1", "alice", 0, 1, 20)]).advance(1)
    response = _get_customer(app, "alice")
    assert response.status_code == 200
    assert response.json() == {
        "customer_id": "alice",
        "as_of": "1970-01-01T00:00:01Z",
        "features": {"orders_7d": 1, "spend_30d_pence": 20, "seconds_since_last_order": 1},
    }
    assert _get_customer(app, "missing").json()["features"] == {
        "orders_7d": 0,
        "spend_30d_pence": 0,
        "seconds_since_last_order": None,
    }


def test_http_reports_redis_connection_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store(Redis(), "offline-test")

    def unavailable(customer_id: str) -> Snapshot | None:
        raise ConnectionError("Redis offline")

    monkeypatch.setattr(store, "read", unavailable)
    assert _get_customer(create_app(store), "alice").status_code == 503


def test_async_api_reads_current_active_namespace(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    active_key = f"feature-replay:{namespace}:active"
    monkeypatch.setenv("FEATURE_REPLAY_REDIS_URL", os.environ["FEATURE_REPLAY_TEST_REDIS_URL"])
    monkeypatch.delenv("FEATURE_REPLAY_NAMESPACE", raising=False)
    monkeypatch.setattr(api, "ACTIVE_NAMESPACE_KEY", active_key)
    first = Replay(
        Store(redis_client, f"{namespace}-first"),
        [Order("1", "alice", 0, 1, 20), Order("2", "alice", 2, 2, 30)],
    )
    next_namespace = f"{namespace}-next"
    next_replay = Replay(Store(redis_client, next_namespace), [Order("3", "alice", 3, 3, 75)])
    app = create_app()

    def interrupt(phase: str, offset: int) -> None:
        if phase == "before":
            raise RuntimeError("worker stopped")

    async def exercise_api() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client,
        ):
            endpoint = "/v1/customers/alice/features"
            assert (await client.get("/healthz")).json() == {"status": "ok"}
            assert (await client.get("/readyz")).status_code == 503
            assert (await client.get(endpoint)).status_code == 503

            first.advance(1)
            redis_client.set(active_key, f"{namespace}-first")
            ready = await client.get("/readyz")
            assert ready.status_code == 200
            assert ready.json() == {"status": "ready"}
            response = await client.get(endpoint)
            assert response.status_code == 200
            assert response.json() == {
                "customer_id": "alice",
                "as_of": "1970-01-01T00:00:01Z",
                "features": {"orders_7d": 1, "spend_30d_pence": 20, "seconds_since_last_order": 1},
            }

            with pytest.raises(RuntimeError, match="worker stopped"):
                first.advance(2, on_order=interrupt)
            assert (await client.get(endpoint)).status_code == 503
            assert (await client.get("/readyz")).status_code == 503
            assert (await client.get("/healthz")).status_code == 200

            next_replay.advance(3)
            redis_client.set(active_key, next_namespace)
            assert (await client.get("/readyz")).status_code == 200
            response = await client.get(endpoint)
            assert response.status_code == 200
            assert response.json() == {
                "customer_id": "alice",
                "as_of": "1970-01-01T00:00:03Z",
                "features": {"orders_7d": 1, "spend_30d_pence": 75, "seconds_since_last_order": 0},
            }

    asyncio.run(exercise_api())


def test_health_and_readiness_when_redis_is_unreachable(monkeypatch: pytest.MonkeyPatch) -> None:
    async def unavailable(self: object, *args: object, **kwargs: object) -> None:
        raise ConnectionError("Redis offline")

    monkeypatch.setattr(api.Redis, "execute_command", unavailable)
    app = create_app()

    async def request() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client,
        ):
            assert (await client.get("/healthz")).status_code == 200
            ready = await client.get("/readyz")
            assert ready.status_code == 503
            assert ready.json() == {"detail": "Feature store unavailable"}

    asyncio.run(request())


def test_readiness_uses_configured_namespace(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FEATURE_REPLAY_REDIS_URL", os.environ["FEATURE_REPLAY_TEST_REDIS_URL"])
    monkeypatch.setenv("FEATURE_REPLAY_NAMESPACE", namespace)
    monkeypatch.setattr(api, "ACTIVE_NAMESPACE_KEY", f"feature-replay:{namespace}:unused")
    replay = Replay(Store(redis_client, namespace), [])
    app = create_app()

    async def request() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client,
        ):
            assert (await client.get("/readyz")).status_code == 503
            replay.advance(0)
            assert (await client.get("/readyz")).status_code == 200

    asyncio.run(request())


def test_demo_keeps_previous_api_snapshot_until_success(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    active_key = f"feature-replay:{namespace}:active"
    monkeypatch.setattr(api, "ACTIVE_NAMESPACE_KEY", active_key)
    monkeypatch.setattr(online, "ACTIVE_NAMESPACE_KEY", active_key)
    monkeypatch.setattr(online, "DEMO_GENERATIONS_KEY", f"feature-replay:{namespace}:generations")
    Replay(Store(redis_client, namespace), [Order("old", "alice", 0, 0, 9)]).advance(0)
    redis_client.set(active_key, namespace)
    at = int(datetime(2011, 1, 31, 11, tzinfo=UTC).timestamp())
    orders = [
        Order("start", "bob", at - 30 * DAY, at - 30 * DAY, 1),
        Order("known", "alice", at - 2, at - 2, 20),
        Order("late", "alice", at - 1, at + 1, 30),
    ]
    delayed, control = tmp_path / "delayed.parquet", tmp_path / "control.parquet"
    write_orders(delayed, orders)
    write_orders(
        control,
        [
            Order(o.order_id, o.customer_id, o.event_time, o.event_time, o.amount_pence)
            for o in orders
        ],
    )
    monkeypatch.setattr(
        demo,
        "prepare",
        lambda p, profile, seed: ((control if profile == "no-delay" else delayed), {}),
    )
    monkeypatch.setattr(
        demo, "recovery", lambda *args: {"restart_equal": True, "duplicates_equal": True}
    )
    redis_url = os.environ["FEATURE_REPLAY_TEST_REDIS_URL"]
    path = "/v1/customers/alice/features"
    with demo.candidate_api(redis_url, "") as public:

        async def benchmark(candidate: str, customers: list[str], **kwargs: object) -> dict:
            async with httpx.AsyncClient() as client:
                assert (await client.get(public + path)).json()["features"]["spend_30d_pence"] == 9
                assert (await client.get(candidate + path)).json()["features"][
                    "spend_30d_pence"
                ] == 50
            return {
                "connection_mode": "shared-pool",
                "p50_ms": 1,
                "p95_ms": 1,
                "p99_ms": 1,
                "successful_requests_per_second": 10,
                "warmup_errors": 0,
                "errors": 0,
            }

        monkeypatch.setattr(demo, "benchmark", benchmark)
        args = argparse.Namespace(
            artifacts=tmp_path / "artifacts",
            data=tmp_path,
            profile="default",
            seed=42,
            api_url=public,
            redis_url=redis_url,
            benchmark_connection_mode="shared-pool",
        )
        monkeypatch.setattr(demo, "verify_late_arrival", lambda *args: False)
        assert demo.run(args) == 1
        assert httpx.get(public + path).json()["features"]["spend_30d_pence"] == 9
        monkeypatch.setattr(demo, "verify_late_arrival", lambda *args: True)
        try:
            assert demo.run(args) == 0
            assert httpx.get(public + path).json()["features"]["spend_30d_pence"] == 50
            full = artifacts.read_object(args.artifacts / "report.json")
            marker = (args.artifacts / "latest-success.txt").read_text(encoding="utf-8")
            args.offline_only = True
            args.redis_url = "invalid redis URL"
            args.api_url = "invalid HTTP URL"
            assert demo.run(args) == 0
            assert (args.artifacts / "latest-success.txt").read_text(encoding="utf-8") == marker
            (offline_run,) = [
                path
                for path in (args.artifacts / "runs").iterdir()
                if artifacts.read_object(path / "manifest.json")["run_mode"] == "offline"
            ]
            artifacts.verify(offline_run)
            offline = artifacts.read_object(offline_run / "report.json")
            assert offline["leakage"] == full["leakage"]
            assert offline["skipped_checks"] == ["redis", "http", "recovery", "benchmark"]
        finally:
            active = redis_client.get(active_key)
            if isinstance(active, bytes) and active.decode() != namespace:
                demo._clear_namespace(redis_client, active.decode())


def test_stale_activation_keeps_winner(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(online, "ACTIVE_NAMESPACE_KEY", f"feature-replay:{namespace}:active")
    first = Store(redis_client, namespace)
    second = Store(redis_client, f"{namespace}-second")
    expected = first.active_namespace()
    assert expected is None
    with pytest.raises(ReplayUnavailable):
        first.activate(expected)
    Replay(first, []).advance(0)
    Replay(second, []).advance(1)
    first.activate(expected)
    with pytest.raises(PublicationConflict, match="Active namespace changed"):
        second.activate(expected)
    assert second.active_namespace() == namespace.encode()
    second.activate(second.active_namespace())
    assert first.active_namespace() == second.namespace.encode()


def test_prune_only_retires_old_managed_inactive_generations(
    redis_client: Redis, namespace: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, suffix in (
        ("ACTIVE_NAMESPACE_KEY", "active"),
        ("DEMO_GENERATIONS_KEY", "generations"),
        ("RETIRED_GENERATIONS_KEY", "retired"),
    ):
        monkeypatch.setattr(online, name, f"feature-replay:{namespace}:{suffix}")

    def publish(suffix: str, completed: int | None) -> Replay:
        store = Store(redis_client, f"{namespace}-{suffix}")
        replay = Replay(store, [Order("one", "alice", 1, 1, 100)])
        replay.advance(0)
        store.activate(store.active_namespace(), demo_completed_at=completed)
        return replay

    stale = publish("stale", 1)
    old = publish("old", 2)
    pending = publish("pending", 3)
    newest = publish("newest", 4)
    unmanaged = publish("unmanaged", None)

    def interrupt(phase: str, offset: int) -> None:
        raise RuntimeError("paused")

    with pytest.raises(RuntimeError, match="paused"):
        pending.advance(1, on_order=interrupt)

    assert prune.prune(redis_client, keep=1) == [old.store.namespace, stale.store.namespace]
    assert old.store.read("alice") is not None
    old.store.activate(old.store.active_namespace())
    assert prune.prune(redis_client, keep=1, apply=True) == [stale.store.namespace]
    assert old.store.read("alice") is not None
    assert newest.store.read("alice") is not None
    assert unmanaged.store.read("alice") is not None
    pending.advance(1)
    assert pending.store.read("alice") is not None
    assert stale.store.read("alice") is None
    with pytest.raises(ValueError, match="retired"):
        Replay(stale.store, stale.orders)
    with pytest.raises(ResponseError, match="no longer bound"):
        stale.advance(2)
    with pytest.raises(ReplayUnavailable):
        stale.store.activate(stale.store.active_namespace())


def _get_customer(app: FastAPI, customer_id: str) -> httpx.Response:
    async def request() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            return await client.get(f"/v1/customers/{customer_id}/features")

    return asyncio.run(request())


def _reference(orders: list[Order], customer_id: str, as_of: int) -> Snapshot:
    known = [
        order
        for order in orders
        if order.customer_id == customer_id and order.available_at <= as_of
    ]
    latest = max((order.event_time for order in known), default=None)
    features = Features(
        orders_7d=sum(as_of - order.event_time < 7 * DAY for order in known),
        spend_30d_pence=sum(
            order.amount_pence for order in known if as_of - order.event_time < 30 * DAY
        ),
        seconds_since_last_order=None if latest is None else as_of - latest,
    )
    return Snapshot(customer_id, as_of, features)


@settings(
    max_examples=20, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(
    events=st.lists(
        st.tuples(
            st.sampled_from(["alice", "bob"]),
            st.integers(0, 40),
            st.integers(0, 35),
            st.integers(1, 200_000),
        ),
        max_size=40,
    )
)
def test_generated_histories_match_sql_and_reference(
    redis_client: Redis, namespace: str, tmp_path: Path, events: list[tuple[str, int, int, int]]
) -> None:
    # Each generated history has its own keys and file inside the reusable test resources.
    example = uuid4().hex
    path = tmp_path / f"{example}.parquet"
    orders = [
        Order(str(i), customer_id, event_day * DAY, (event_day + delay) * DAY, amount)
        for i, (customer_id, event_day, delay, amount) in enumerate(events)
    ]
    write_orders(path, orders)
    times = [0, 7 * DAY, 30 * DAY, 40 * DAY, 80 * DAY]
    customers = ["alice", "bob", "unknown"]
    requests = [(customer_id, at) for at in times for customer_id in customers]
    expected = [_reference(orders, customer_id, at) for customer_id, at in requests]
    assert historical(path, requests) == expected
    store = Store(redis_client, f"{namespace}-{example}")
    replay = Replay(store, [*orders, *orders[::3]])
    served = []
    for as_of in times:
        replay.advance(as_of)
        served.extend(store.read_many(customers))
    assert served == expected
