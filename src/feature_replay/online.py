"""Replay immutable orders into a single-writer Redis feature store."""

import hashlib
import json
import re
from bisect import bisect_right
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import cast

from redis import Redis
from redis.exceptions import ResponseError

from .contracts import DAY, FEATURE_VERSION, Features, Order, Snapshot

ACTIVE_NAMESPACE_KEY = "feature-replay:active-namespace"
DEMO_GENERATIONS_KEY = "feature-replay:demo-generations"
RETIRED_GENERATIONS_KEY = "feature-replay:retired-generations"

_BIND = """
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then
    return redis.error_reply('namespace has been retired')
end
local previous = redis.call('HGET', KEYS[1], 'stream')
if previous and previous ~= ARGV[1] then
    return redis.error_reply('namespace already belongs to a different stream')
end
redis.call('HSET', KEYS[1], 'stream', ARGV[1])
"""

_BEGIN = """
if redis.call('HEXISTS', KEYS[1], 'stream') == 0 then
    return redis.error_reply('namespace is no longer bound to a stream')
end
local published = redis.call('HGET', KEYS[1], 'as_of')
if published and tonumber(published) > tonumber(ARGV[1]) then
    return redis.error_reply('replay clock cannot move backwards')
end
local pending = redis.call('HGET', KEYS[1], 'pending')
if pending then
    if tonumber(pending) > tonumber(ARGV[1]) then
        return redis.error_reply('replay must finish its pending advance first')
    end
    return pending
end
if published and tonumber(published) == tonumber(ARGV[1]) then
    return false
end
redis.call('HSET', KEYS[1], 'pending', ARGV[1])
return ARGV[1]
"""

_APPLY_ORDER = """
local target, offset = ARGV[1], tonumber(ARGV[2])
if redis.call('HGET', KEYS[1], 'pending') ~= target
    or tonumber(redis.call('HGET', KEYS[1], 'next_offset') or '0') ~= offset then
    return redis.error_reply('replay advanced concurrently')
end
local id, customer, event, amount, payload = ARGV[3], ARGV[4], ARGV[5], ARGV[6], ARGV[7]
local seen = redis.call('HGET', KEYS[5], id)
if seen then
    if seen ~= payload then
        return redis.error_reply('conflicting duplicate order ' .. id)
    end
else
    local in_spend_window = tonumber(ARGV[9]) > tonumber(target)
    -- Redis does not roll back Lua writes. Check the spend by incrementing it first.
    -- HINCRBY handles the exact integer amount and leaves the hash unchanged on overflow.
    if in_spend_window then
        redis.call('HINCRBY', KEYS[3], customer, amount)
    end
    local last = redis.call('HGET', KEYS[4], customer)
    if not last or tonumber(event) > tonumber(last) then
        redis.call('HSET', KEYS[4], customer, event)
    end
    if tonumber(ARGV[8]) > tonumber(target) then
        redis.call('HINCRBY', KEYS[2], customer, 1)
        redis.call('ZADD', KEYS[6], ARGV[8], id)
    end
    if in_spend_window then
        redis.call('ZADD', KEYS[7], ARGV[9], id)
    end
    redis.call('HSET', KEYS[5], id, payload)
end
redis.call('HSET', KEYS[1], 'next_offset', offset + 1)
"""

_EXPIRE = """
if redis.call('HGET', KEYS[1], 'pending') ~= ARGV[1] then
    return redis.error_reply('replay advanced concurrently')
end
local function expire(windows, features, count_only)
    local ids = redis.call('ZRANGEBYSCORE', windows, '-inf', ARGV[1], 'LIMIT', 0, 256)
    for _, id in ipairs(ids) do
        local order = cjson.decode(redis.call('HGET', KEYS[5], id))
        local customer = order[1]
        local decrement = count_only and '-1' or (order[4] == '0' and '0' or '-' .. order[4])
        if redis.call('HINCRBY', features, customer, decrement) == 0 then
            redis.call('HDEL', features, customer)
        end
        redis.call('ZREM', windows, id)
    end
    return #ids
end
return expire(KEYS[6], KEYS[2], true) + expire(KEYS[7], KEYS[3], false)
"""

_PUBLISH = """
if redis.call('HGET', KEYS[1], 'pending') ~= ARGV[1]
    or tonumber(redis.call('HGET', KEYS[1], 'next_offset') or '0') ~= tonumber(ARGV[2])
    or redis.call('ZCOUNT', KEYS[6], '-inf', ARGV[1]) ~= 0
    or redis.call('ZCOUNT', KEYS[7], '-inf', ARGV[1]) ~= 0 then
    return redis.error_reply('replay advance is incomplete')
end
redis.call('HSET', KEYS[1], 'as_of', ARGV[1])
redis.call('HDEL', KEYS[1], 'pending')
"""

_ACTIVATE = """
if (redis.call('GET', KEYS[1]) or '') ~= ARGV[2] then
    return -1
end
if redis.call('HEXISTS', KEYS[2], 'as_of') == 0
    or redis.call('HEXISTS', KEYS[2], 'pending') == 1 then
    return 0
end
if ARGV[3] ~= '' then
    redis.call('ZADD', KEYS[3], 'NX', ARGV[3], ARGV[1])
end
redis.call('SET', KEYS[1], ARGV[1])
return 1
"""

_RETIRE_DEMO = """
local namespace, keep = ARGV[1], tonumber(ARGV[2])
local rank = redis.call('ZREVRANK', KEYS[2], namespace)
if not rank or rank < keep or redis.call('GET', KEYS[1]) == namespace
    or redis.call('HEXISTS', KEYS[4], 'pending') == 1 then
    return 0
end
if ARGV[3] == 'apply' then
    redis.call('SADD', KEYS[3], namespace)
    redis.call('ZREM', KEYS[2], namespace)
    redis.call('UNLINK', unpack(KEYS, 4))
end
return 1
"""

_READ = """
local as_of = redis.call('HGET', KEYS[1], 'as_of')
if not as_of or redis.call('HEXISTS', KEYS[1], 'pending') == 1 then
    return false
end
local values = {}
for index, customer in ipairs(ARGV) do
    values[index] = {
        redis.call('HGET', KEYS[2], customer) or '0',
        redis.call('HGET', KEYS[3], customer) or '0',
        redis.call('HGET', KEYS[4], customer)
    }
end
return {as_of, values}
"""

READ_ACTIVE_SNAPSHOT = (
    """
local namespace = table.remove(ARGV, 1)
if namespace == '' then
    namespace = redis.call('GET', KEYS[1])
end
if not namespace or not string.match(namespace, '^[A-Za-z0-9_.%-]+$') then
    return false
end
local prefix = 'feature-replay:' .. namespace .. ':'
local KEYS = {prefix .. 'meta', prefix .. 'count', prefix .. 'spend', prefix .. 'last'}
"""
    + _READ
)


def snapshot_from_redis(customer_id: str, as_of: int, values: list[bytes | str | None]) -> Snapshot:
    count, spend, last = values
    if count is None or spend is None:
        raise ValueError("incomplete Redis read result")
    return Snapshot(
        customer_id,
        as_of,
        Features(int(count), int(spend), None if last is None else as_of - int(last)),
    )


class ReplayUnavailable(RuntimeError):
    """The store does not currently have a fully published snapshot."""


class PublicationConflict(RuntimeError):
    """Another publisher changed the active namespace."""


@dataclass(frozen=True, slots=True)
class ReplayStatus:
    stream: str
    as_of: int | None
    pending: int | None
    next_offset: int


def _replay_status(fields: Sequence[bytes | str | None]) -> ReplayStatus | None:
    stream, as_of, pending, offset = fields
    if stream is None:
        return None
    return ReplayStatus(
        _as_text(stream),
        None if as_of is None else int(as_of),
        None if pending is None else int(pending),
        int(offset or 0),
    )


class Store:
    def __init__(self, client: Redis, namespace: str) -> None:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", namespace):
            raise ValueError("namespace must contain letters, digits, dots, underscores or dashes")
        self.client = client
        self.namespace = namespace
        prefix = f"feature-replay:{namespace}:"
        self._keys = [
            prefix + suffix
            for suffix in ("meta", "count", "spend", "last", "orders", "expiry7", "expiry30")
        ]
        self._bind = client.register_script(_BIND)
        self._begin = client.register_script(_BEGIN)
        self._apply_order = client.register_script(_APPLY_ORDER)
        self._expire = client.register_script(_EXPIRE)
        self._publish = client.register_script(_PUBLISH)
        self._read = client.register_script(_READ)
        self._activate = client.register_script(_ACTIVATE)

    def active_namespace(self) -> bytes | str | None:
        return cast("bytes | str | None", self.client.get(ACTIVE_NAMESPACE_KEY))

    def activate(
        self, expected: bytes | str | None, *, demo_completed_at: int | None = None
    ) -> None:
        result = self._activate(
            keys=[ACTIVE_NAMESPACE_KEY, self._keys[0], DEMO_GENERATIONS_KEY],
            args=[
                self.namespace,
                expected or "",
                "" if demo_completed_at is None else demo_completed_at,
            ],
        )
        if result == -1:
            raise PublicationConflict("Active namespace changed during replay")
        if result != 1:
            raise ReplayUnavailable("Cannot activate a namespace without a published snapshot")

    def retire_demo(self, keep: int, *, apply: bool = False) -> bool:
        if keep < 0:
            raise ValueError("keep must be nonnegative")
        retire = self.client.register_script(_RETIRE_DEMO)
        return (
            retire(
                keys=[
                    ACTIVE_NAMESPACE_KEY,
                    DEMO_GENERATIONS_KEY,
                    RETIRED_GENERATIONS_KEY,
                    *self._keys,
                ],
                args=[self.namespace, keep, "apply" if apply else "preview"],
            )
            == 1
        )

    def checkpoint(self) -> int:
        """Return the offset of the next order in this namespace's input stream."""
        value = cast("bytes | str | None", self.client.hget(self._keys[0], "next_offset"))
        return int(value or 0)

    def status(self) -> ReplayStatus | None:
        fields = cast(
            "list[bytes | str | None]",
            self.client.hmget(self._keys[0], ["stream", "as_of", "pending", "next_offset"]),
        )
        return _replay_status(fields)

    def preview(self, orders: Sequence[Order], as_of: int) -> dict[str, int]:
        ordered = sorted(orders, key=lambda order: (order.available_at, order.order_id))
        identity = _stream_identity(ordered, [_payload(order) for order in ordered])
        with self.client.pipeline() as pipe:
            pipe.hmget(self._keys[0], ["stream", "as_of", "pending", "next_offset"])
            pipe.zcount(self._keys[5], "-inf", as_of)
            pipe.zcount(self._keys[6], "-inf", as_of)
            pipe.sismember(RETIRED_GENERATIONS_KEY, self.namespace)
            fields, count_expirations, spend_expirations, retired = pipe.execute()
        if retired:
            raise ValueError("namespace has been retired")
        status = _replay_status(fields)
        offset = 0
        if status is not None:
            if status.stream != identity:
                raise ValueError("namespace already belongs to a different stream")
            if status.as_of is not None and status.as_of > as_of:
                raise ValueError("replay clock cannot move backwards")
            if status.pending is not None and status.pending != as_of:
                raise ValueError("preview the pending target before a subsequent advance")
            offset = status.next_offset
        end = bisect_right(ordered, as_of, key=lambda order: order.available_at)
        seen = {order.order_id for order in ordered[:offset]}
        new = {order.order_id for order in ordered[offset:end]} - seen
        return {
            "as_of": as_of,
            "deliveries": end - offset,
            "new_orders": len(new),
            "count_expirations": count_expirations,
            "spend_expirations": spend_expirations,
        }

    def read(self, customer_id: str) -> Snapshot | None:
        result = self._read(keys=self._keys[:4], args=[customer_id])
        if result is None:
            return None
        clock, values = result
        return snapshot_from_redis(customer_id, int(clock), values[0])

    def read_many(self, customer_ids: Sequence[str]) -> list[Snapshot]:
        result = self._read(keys=self._keys[:4], args=list(customer_ids))
        if result is None:
            raise ReplayUnavailable("a single published replay time is unavailable")
        clock, values = result
        as_of = int(clock)
        return [
            snapshot_from_redis(customer_id, as_of, value)
            for customer_id, value in zip(customer_ids, values, strict=True)
        ]

    def digest(self) -> str:
        """Hash sorted logical state after replay, independent of duplicate input offsets."""
        with self.client.pipeline() as pipeline:
            for key in self._keys[:5]:
                pipeline.hgetall(key)
            for key in self._keys[5:]:
                pipeline.zrange(key, 0, -1, withscores=True)
            meta, *state = pipeline.execute()
        meta = {_as_text(key): _as_text(value) for key, value in meta.items()}
        if "as_of" not in meta or "pending" in meta:
            raise ReplayUnavailable("a published replay time is unavailable")
        logical: list[object] = [meta["as_of"]]
        for table in state[:4]:
            logical.append(sorted((_as_text(key), _as_text(value)) for key, value in table.items()))
        for window in state[4:]:
            logical.append(sorted((_as_text(order_id), int(expiry)) for order_id, expiry in window))
        return hashlib.sha256(json.dumps(logical).encode("utf-8")).hexdigest()


def _as_text(value: bytes | str) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else value


def _payload(order: Order) -> str:
    return json.dumps(
        [order.customer_id, order.event_time, order.available_at, str(order.amount_pence)],
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _stream_identity(orders: Sequence[Order], payloads: Sequence[str]) -> str:
    stream = hashlib.sha256(str(FEATURE_VERSION).encode("utf-8"))
    seen: dict[str, str] = {}
    for order, payload in zip(orders, payloads, strict=True):
        if seen.setdefault(order.order_id, payload) != payload:
            raise ValueError(f"conflicting duplicate order {order.order_id}")
        stream.update(b"\n")
        stream.update(json.dumps([order.order_id, payload]).encode("utf-8"))
    return stream.hexdigest()


class Replay:
    def __init__(self, store: Store, orders: Sequence[Order]) -> None:
        self.store = store
        self.orders = sorted(orders, key=lambda order: (order.available_at, order.order_id))
        self._arrivals = [order.available_at for order in self.orders]
        self._payloads = [_payload(order) for order in self.orders]
        stream = _stream_identity(self.orders, self._payloads)
        try:
            store._bind(
                keys=[store._keys[0], RETIRED_GENERATIONS_KEY],
                args=[stream, store.namespace],
            )
        except ResponseError as error:
            raise ValueError(str(error)) from error

    def advance(self, as_of: int, *, on_order: Callable[[str, int], None] | None = None) -> None:
        """Process all arrivals through as_of and publish the finished state atomically."""
        store = self.store
        while True:
            target = store._begin(keys=store._keys[:1], args=[as_of])
            if target is None:
                return
            target = int(target)
            while store._expire(keys=store._keys, args=[target]):
                pass
            stop = bisect_right(self._arrivals, target)
            for offset in range(store.checkpoint(), stop):
                order = self.orders[offset]
                if on_order is not None:
                    on_order("before", offset)
                store._apply_order(
                    keys=store._keys,
                    args=[
                        target,
                        offset,
                        order.order_id,
                        order.customer_id,
                        order.event_time,
                        order.amount_pence,
                        self._payloads[offset],
                        order.event_time + 7 * DAY,
                        order.event_time + 30 * DAY,
                    ],
                )
                if on_order is not None:
                    on_order("after", offset)
            store._publish(keys=store._keys, args=[target, stop])
            if target == as_of:
                return
