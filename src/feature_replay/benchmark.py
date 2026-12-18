"""Measure the HTTP serving path with persistent client connections."""

import asyncio
import math
import time
from contextlib import AsyncExitStack
from typing import Any

import httpx

CONNECTION_MODES = ("shared-pool", "per-worker")


async def benchmark(
    base_url: str,
    customers: list[str],
    *,
    warmup: int = 500,
    requests: int = 10_000,
    concurrency: int = 10,
    connection_mode: str = "shared-pool",
) -> dict[str, Any]:
    if connection_mode not in CONNECTION_MODES:
        raise ValueError(f"Unknown benchmark connection mode: {connection_mode}")
    client_count = concurrency if connection_mode == "per-worker" else 1
    connections_per_client = 1 if connection_mode == "per-worker" else concurrency
    async with AsyncExitStack() as stack:
        clients = [
            await stack.enter_async_context(
                httpx.AsyncClient(
                    base_url=base_url,
                    timeout=5.0,
                    limits=httpx.Limits(
                        max_connections=connections_per_client,
                        max_keepalive_connections=connections_per_client,
                    ),
                )
            )
            for _ in range(client_count)
        ]

        async def run(count: int) -> tuple[list[float], int, float]:
            async def worker(offset: int) -> tuple[list[float], int]:
                client = clients[offset % client_count]
                latencies = []
                errors = 0
                for index in range(offset, count, concurrency):
                    customer = customers[index % len(customers)]
                    started = time.perf_counter()
                    try:
                        response = await client.get(f"/v1/customers/{customer}/features")
                        response.raise_for_status()
                    except httpx.HTTPError:
                        errors += 1
                    else:
                        latencies.append((time.perf_counter() - started) * 1000)
                return latencies, errors

            started = time.perf_counter()
            results = await asyncio.gather(*(worker(offset) for offset in range(concurrency)))
            elapsed = time.perf_counter() - started
            return (
                sorted(latency for group, _ in results for latency in group),
                sum(errors for _, errors in results),
                elapsed,
            )

        _, warmup_errors, _ = await run(warmup)
        measured, errors, elapsed = await run(requests)

    def percentile(fraction: float) -> float | None:
        return round(measured[math.ceil(fraction * len(measured)) - 1], 3) if measured else None

    return {
        "connection_mode": connection_mode,
        "warmup_requests": warmup,
        "warmup_errors": warmup_errors,
        "requests": requests,
        "concurrency": concurrency,
        "customer_sample_size": len(customers),
        "p50_ms": percentile(0.50),
        "p95_ms": percentile(0.95),
        "p99_ms": percentile(0.99),
        "successful_requests_per_second": round(len(measured) / elapsed, 2),
        "errors": errors,
        "error_rate": errors / requests,
    }
