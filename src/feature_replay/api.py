"""FastAPI interface over the currently published Redis state."""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastapi import FastAPI, HTTPException
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .online import (
    ACTIVE_NAMESPACE_KEY,
    READ_ACTIVE_SNAPSHOT,
    ReplayUnavailable,
    Store,
    snapshot_from_redis,
)


class FeatureValues(BaseModel):
    orders_7d: int
    spend_30d_pence: int
    seconds_since_last_order: int | None


class CustomerFeatures(BaseModel):
    customer_id: str
    as_of: datetime
    features: FeatureValues


def create_app(
    store: Store | None = None, *, redis_url: str | None = None, namespace: str | None = None
) -> FastAPI:
    client = Redis.from_url(
        redis_url or os.environ.get("FEATURE_REPLAY_REDIS_URL", "redis://localhost:6379/0"),
        socket_connect_timeout=2,
        socket_timeout=2,
    )
    if namespace is None:
        namespace = os.environ.get("FEATURE_REPLAY_NAMESPACE", "")
    read_active = client.register_script(READ_ACTIVE_SNAPSHOT)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await client.aclose()

    app = FastAPI(title="FeatureReplay", lifespan=lifespan)

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readiness() -> dict[str, str]:
        try:
            if store is None:
                # No customer IDs are needed to check the clock and pending flag.
                if await read_active(keys=[ACTIVE_NAMESPACE_KEY], args=[namespace]) is None:
                    raise ReplayUnavailable("Replay snapshot unavailable")
            else:
                await run_in_threadpool(store.read_many, ())
        except ReplayUnavailable as error:
            raise HTTPException(status_code=503, detail="Replay snapshot unavailable") from error
        except RedisError as error:
            raise HTTPException(status_code=503, detail="Feature store unavailable") from error
        return {"status": "ready"}

    @app.get("/v1/customers/{customer_id}/features")
    async def get_features(customer_id: str) -> CustomerFeatures:
        try:
            if store is None:
                result = await read_active(
                    keys=[ACTIVE_NAMESPACE_KEY], args=[namespace, customer_id]
                )
                if result is None:
                    snapshot = None
                else:
                    clock, values = result
                    snapshot = snapshot_from_redis(customer_id, int(clock), values[0])
            else:
                snapshot = await run_in_threadpool(store.read, customer_id)
        except RedisError as error:
            raise HTTPException(status_code=503, detail="Feature store unavailable") from error
        if snapshot is None:
            raise HTTPException(status_code=503, detail="Replay snapshot unavailable")
        return CustomerFeatures(
            customer_id=snapshot.customer_id,
            as_of=datetime.fromtimestamp(snapshot.as_of, UTC),
            features=FeatureValues(
                orders_7d=snapshot.features.orders_7d,
                spend_30d_pence=snapshot.features.spend_30d_pence,
                seconds_since_last_order=snapshot.features.seconds_since_last_order,
            ),
        )

    return app
