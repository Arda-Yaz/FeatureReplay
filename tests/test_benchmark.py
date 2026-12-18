import asyncio
from collections import Counter

import httpx
import pytest

from feature_replay import benchmark


@pytest.mark.parametrize(
    ("options", "expected_mode", "pool_size", "expected_requests"),
    [
        ({}, "shared-pool", 2, ["abcaabcabc"]),
        ({"connection_mode": "per-worker"}, "per-worker", 1, ["acacb", "babac"]),
    ],
)
def test_benchmark_connection_mode(
    monkeypatch: pytest.MonkeyPatch,
    options: dict[str, str],
    expected_mode: str,
    pool_size: int,
    expected_requests: list[str],
) -> None:
    client_type = httpx.AsyncClient
    clients: list[httpx.AsyncClient] = []
    requested: list[list[str]] = []

    def make_client(*, base_url: str, timeout: float, limits: httpx.Limits) -> httpx.AsyncClient:
        assert limits.max_connections == limits.max_keepalive_connections == pool_size
        customer_ids: list[str] = []
        requested.append(customer_ids)

        def respond(request: httpx.Request) -> httpx.Response:
            customer = request.url.path.split("/")[-2]
            customer_ids.append(customer)
            return httpx.Response(503 if customer == "c" else 200)

        client = client_type(
            base_url=base_url,
            timeout=timeout,
            limits=limits,
            transport=httpx.MockTransport(respond),
        )
        clients.append(client)
        return client

    monkeypatch.setattr(benchmark.httpx, "AsyncClient", make_client)
    result = asyncio.run(
        benchmark.benchmark(
            "http://test", ["a", "b", "c"], warmup=4, requests=6, concurrency=2, **options
        )
    )

    assert result["connection_mode"] == expected_mode
    assert result["concurrency"] == 2
    assert result["warmup_requests"] == 4
    assert result["requests"] == 6
    assert result["warmup_errors"] == 1
    assert result["errors"] == 2
    assert result["p95_ms"] is not None
    assert len(clients) == len(expected_requests)
    assert all(client.is_closed for client in clients)
    if expected_mode == "shared-pool":
        assert Counter(requested[0]) == Counter(expected_requests[0])
    else:
        assert requested == [list(customers) for customers in expected_requests]
