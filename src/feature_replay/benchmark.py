"""Measure the HTTP serving path with persistent client connections."""

import asyncio
import math
import time
from typing import Any

import httpx


async def benchmark(
    base_url: str,
    customers: list[str],
    *,
    warmup: int = 500,
    requests: int = 10_000,
    concurrency: int = 10,
) -> dict[str, Any]:
    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=5.0,
        limits=httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency),
    ) as client:

        async def run(count: int) -> tuple[list[float], int, float]:
            async def worker(offset: int) -> tuple[list[float], int]:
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
