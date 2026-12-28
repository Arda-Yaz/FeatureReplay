# FeatureReplay

An order is placed at 10:00 and arrives in the feature store at 12:00. At 11:00, an event-time-only training query counts one order in the customer's last seven days. A query that also checks when the order became available counts zero. At 12:00, both count one.

FeatureReplay measures this kind of training leakage on real invoices with simulated arrival delays. DuckDB reproduces what could have been known at a prediction time. An independent Redis worker materializes the same three features and FastAPI serves them.

## Run the demo

With Docker Compose and port 8000 available, run from the repository root.

```sh
docker compose run --build --rm demo
```

The first run downloads the UCI archive and checks its SHA-256. Later runs reuse the archive and prepared Parquet files in `data/`. During replay the demo checks every prediction against Redis and checks one customer per prediction time through HTTP. It then interrupts the worker, injects duplicate orders, checks that late arrivals leave earlier predictions intact, and benchmarks the live endpoint. Any failed correctness check or HTTP errors cause a nonzero exit. A p95 above 20 ms is a performance warning.

Pass `--profile heavy-tail` after `demo` to increase the frequency of long delays, or `--seed 123` to reproduce a different delay assignment. Use one demo process per Compose project because it publishes to the project's shared API.

The demo checks parity and measures latency against a private API bound to the candidate replay on localhost inside the demo process. The public API keeps serving its previous snapshot until the checks pass and the report is written. After a successful run, the new snapshot is available at [localhost:8000/docs](http://localhost:8000/docs).

```sh
curl http://localhost:8000/v1/customers/17850/features
docker compose down
```

## Measured leakage

Run `uv run --locked python -m feature_replay.demo --offline-only` for DuckDB leakage analysis without Redis or HTTP. The printed run directory contains the prediction export, leakage examples and report. The report identifies which checks were skipped. The live snapshot and latest full-run artifacts stay available.

The default profile with seed 42 retained 397,884 of 541,909 invoice lines, producing 18,532 orders from 4,338 customers.

| Experiment | Predictions | Affected | Rate |
|---|---:|---:|---:|
| Default delays | 344,654 | 1,035 | 0.3003% |
| Zero-delay control | 345,786 | 0 | 0% |

The full local run had zero mismatches across all 344,654 Redis comparisons and 344 HTTP comparisons. The worker exited immediately before and immediately after an atomic order commit. It resumed to the same state as the clean replay. A separate replay with 1,854 extra duplicate deliveries reached that same state.

### Docker Compose verification

Both full runs passed every correctness check with `redis:7.4-alpine` (Redis **7.4.12**). Each run matched all 344,654 Redis comparisons and 344 HTTP comparisons. The no-delay control produced zero affected rows. Worker recovery, duplicate replay, and historical stability passed. All 17 tests also passed against the Redis container.

The API benchmark ran over the Compose network on an Ubuntu 24.04.5 VM with four vCPUs, Docker Engine 29.1.3, Docker Compose 2.40.3, and Python 3.12.16. Each run sent 500 warm-up requests and 10,000 measured requests at concurrency 10.

| Compose run | p50 | p95 | p99 | HTTP errors | 20 ms p95 target |
|---|---:|---:|---:|---:|---|
| First run with an empty data cache | 5.417 ms | **26.350 ms** | 31.218 ms | 0 | Missed |
| Repeat with prepared data cached | 7.295 ms | **12.227 ms** | 40.041 ms | 0 | Met |

The data cache was prepared before timing HTTP requests in both runs. The earlier Windows localhost run with Redis 5.0.14.1 measured 17.824 ms p95.

#### Repeatability

The p95 exceeded 20 ms in 6 of 14 additional runs on the same four-vCPU VM. Each run used the original benchmark with 500 warm-up requests and 10,000 timed requests at concurrency 10. Each complete replay used a fresh Redis container. Fresh data preparation rebuilt Parquet from the verified source archive, while cached runs reused the prepared Parquet.

| Repeated workload | p95 range | Runs over 20 ms |
|---|---:|---:|
| Full demo, rebuilt Parquet | 7.838–30.517 ms | 1 of 3 |
| Full demo, cached Parquet | 7.818–20.394 ms | 1 of 3 |
| Benchmark only, replay idle | 7.857–33.729 ms | 4 of 8 |

All six full demos passed the correctness checks, and all 14 runs had zero HTTP errors. Four misses occurred with replay idle. One of the full runs that missed the target logged a Redis background snapshot. The other logged none. Redis reported zero AOF rewrites and zero delayed AOF fsyncs across the six full runs.

Request traces placed the largest delay before FastAPI began handling the request in 1,497 of 1,502 requests above 20 ms. Finer tracing placed most of that pre-handler delay before HTTPX began writing request headers in 1,173 of 1,177 slow requests. The API's Redis round trip was at or below 0.936 ms at p95 in those traces. Slow pre-send requests persisted with benchmark-client garbage collection disabled.

In a separate test, HTTPX 0.29.0 and httpcore 1.0.9 retried connection assignment in 1,530 of the 1,551 slow requests that used the shared pool. Giving each worker its own persistent connection kept concurrency at 10. None of the slow requests in that configuration retried connection assignment.

| Diagnostic client setup | p95 across three runs | Runs over 20 ms |
|---|---:|---:|
| One shared pool | 7.787, 29.766, 30.199 ms | 2 of 3 |
| One persistent connection per worker | 8.466, 7.823, 8.986 ms | 0 of 3 |

The first Compose run recorded aggregate percentiles. Shared-client connection reassignment is the best-supported explanation for its 26.350 ms p95 based on the reproduced misses and the client comparison.

The demo defaults to `shared-pool`. To give each worker a persistent connection across warm-up and measurement, run the same demo with `per-worker`.

```sh
docker compose run --build --rm demo python -m feature_replay.demo --benchmark-connection-mode per-worker
```

Both modes use the same request counts, concurrency, and customer selection. The mode is recorded as `connection_mode` in `benchmark.json` and in the benchmark section of `report.json`. Compare repeated runs with the same data and environment.

### Prediction cohort

Predictions are evaluated daily at 11:00 Europe/London, after a 30-calendar-day warm-up. A customer enters the day's cohort when at least one order from the preceding rolling 30 days was already available. Both queries use the same cohort within each delay profile. Changing the profile can change cohort membership. A prediction counts as affected when one or more reported features differ.

The demo prints the cohort overlap and saves it under `leakage.cohort_overlap` in `report.json`. Each prediction is identified by customer ID and prediction time. For the default profile with seed 42, 344,654 predictions appear in both cohorts (`shared`), 0 appear only in the selected profile (`profile_only`), and 1,132 appear only in the no-delay control (`control_only`). Each leakage rate uses its own cohort total.

## Architecture

```mermaid
flowchart LR
    UCI[UCI invoices] --> Prepare[Normalize and assign arrival times]
    Prepare --> Parquet[(Order history in Parquet)]
    Parquet --> DuckDB[DuckDB historical queries]
    Parquet --> Worker[Replay worker]
    Worker --> Redis[(Redis)]
    Redis --> API[FastAPI]
    DuckDB --> Verify[Compare predictions]
    API --> Verify
    Redis --> Verify
```

## Time and serving contract

The source workbook contains lines, which are grouped by invoice after filtering lines with missing customer IDs, cancellations, nonpositive quantities, and nonpositive prices. For the 30 retained invoices with differing line timestamps, the final line determines the order time. The purchase total is rounded once to integer GBP pence. Order histories can contain zero-pence purchases. Negative amounts are rejected before historical evaluation or replay. Timestamps are interpreted in Europe/London and stored in UTC.

If an invoice time falls in the skipped spring hour or the repeated autumn hour, normalization reports the invoice and workbook row. Those local times need correction or disambiguation at the source before the workbook can be normalized.

The default arrival simulation uses four delay bands with probabilities of 70%, 20%, 8%, and 2%. The bands start at 0, 5 minutes, 2 hours, and 24 hours and end at 5 minutes, 2 hours, 24 hours, and 7 days, respectively. The first three bands exclude their upper boundary. A hash of the invoice ID and seed makes the delay independent of input line order. The delay distribution is simulated.

An order must satisfy both `event_time <= as_of` and `available_at <= as_of`. A day in a feature window is 86,400 seconds.

| Response field | Definition | Empty history |
|---|---|---:|
| `orders_7d` | Order count in `(as_of - 7d, as_of]` | 0 |
| `spend_30d_pence` | Gross purchase total in `(as_of - 30d, as_of]` | 0 |
| `seconds_since_last_order` | Seconds since the latest eligible order's event time | `null` |

`GET /v1/customers/{customer_id}/features` returns the customer ID, the published replay clock as `as_of`, and the three fields in `features`. A customer without history receives HTTP 200 with the empty values. The API returns 503 while replay is initializing, applying a clock advance, or unable to reach Redis.

`GET /healthz` returns 200 once the API process accepts requests. Compose uses this check so the first demo can start and publish a snapshot. `GET /readyz` returns 200 when the active replay has a published clock and no pending advance. It returns 503 during initialization, during an advance, or when it cannot reach Redis. If the API is pinned with `FEATURE_REPLAY_NAMESPACE`, readiness checks that namespace.

### Look up historical features

Import your own order history with `uv run --locked python -m feature_replay.import_orders orders.csv orders.parquet`. Use the following header and supply whole-second timestamps with explicit offsets. IDs stay as text, and the arrival times you supply are preserved.

```csv
order_id,customer_id,event_time,available_at,amount_pence
0001,0042,2010-12-01T10:00:00Z,2010-12-01T12:00:00Z,500
```

Query a prepared order history at any prediction time, without starting Redis. Supply a whole-second timestamp with a UTC offset or `Z`. The command writes one JSON object with the customer ID, prediction time in UTC, and feature values.

```sh
uv run --locked python -m feature_replay.lookup data/<history>.parquet \
  --customer-id 17850 --as-of 2010-12-01T11:00:00Z
```

## Replay and recovery

For a batch of historical lookups, use `uv run --locked python -m feature_replay.lookup orders.parquet --requests requests.csv --output results.jsonl`. The request CSV starts with `customer_id,as_of`. The output contains one JSON object per request, in the original order, including repeated requests.

Use `uv run --locked python -m feature_replay.worker --namespace my-replay --status` to read progress. The JSON includes the stream identity, published clock, pending target, and next delivery offset. An unknown namespace returns `"replay": null`.

Add `--preview` to an advance command to count eligible deliveries, distinct new orders, and existing rolling-window contributions that would expire. The preview does not write to Redis. If an advance is pending, preview that target first.

The worker sorts the immutable Parquet history by arrival time and order ID. It expires rolling-window contributions by event time, including when there are no new orders. Each Redis Lua update records the event, deduplicates by order ID, and advances the input checkpoint atomically. The worker publishes the clock after processing all eligible arrivals and expirations. A worker restart resumes a pending clock advance at the recorded offset. A different input history requires a fresh namespace. Redis uses an append-only file in a named volume, and an empty store can be rebuilt from Parquet.

With Redis available, you can advance an existing Parquet history independently of the demo. Use the same file and namespace for subsequent forward advances or retries. Add `--publish` to route the live API to that namespace after the advance completes.

```sh
uv run --locked python -m feature_replay.worker data/<history>.parquet \
  --namespace my-replay --as-of 2011-12-10T11:00:00Z --publish
```

To preview cleanup of old demo snapshots, run `uv run --locked python -m feature_replay.prune --keep 3`. Add `--apply` to retire the listed Redis snapshots. The command protects the live namespace, pending replays, and namespaces that the demo never registered. Retired names cannot be reused. Files under `artifacts/runs/` stay available.

Each demo prints its output directory under `artifacts/runs/<id>/`. A failed check leaves its report and diagnostics there. An exception leaves any completed files and an `error.json` with the reason. After a successful run, `artifacts/latest-success.txt` contains the relative path to that run. Read the marker once and use that directory when you need several files from the same run.

Verify the checksums and prediction rows of a completed run with `uv run --locked python -m feature_replay.artifacts verify artifacts/runs/<id>`. Runs created before the artifact inventory was introduced have no checksums to verify.

Compare two completed runs with `uv run --locked python -m feature_replay.artifacts compare <before> <after>`. The output gives both values and their change. Leakage rate changes are in percentage points. Check the warnings before comparing runs with different datasets, cohorts, or benchmark workloads.

The latest successful files are also available at their original paths. The demo saves the data hash and settings in `artifacts/manifest.json`, measurements in `report.json` and `benchmark.json`, the five largest leakage examples in `leakage_examples.csv`, and mismatch diagnostics in `parity_mismatches.csv`. The versioned correct and event-time-only values for every prediction are in `predictions.csv.gz`. The latency run sends 500 warm-up requests and 10,000 measured requests through 10 concurrent workers.

For those five examples, `leakage_orders.csv` lists the contributing late orders and their event and arrival times. Join on `customer_id` and `as_of`. The count and spend columns show each order's contribution to the event-time-only features. `sets_naive_recency` is 1 for any late order tied at the event time that caused the recency difference.

## Development

Use Python 3.12 and uv. The integration suite requires a local Redis server. It uses isolated keys and does not flush the database.

```sh
uv sync --locked --python 3.12
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy src
FEATURE_REPLAY_TEST_REDIS_URL=redis://127.0.0.1:6379/0 uv run --locked pytest
```

The code is MIT-licensed. The data is from Daqing Chen's *Online Retail* (2015), DOI `10.24432/C5BW33`, licensed CC BY 4.0. The use of event and availability timestamps follows the point-in-time retrieval model described by Feast. [UCI Online Retail](https://archive.ics.uci.edu/dataset/352/online%2Bretail), [Feast point-in-time joins](https://docs.feast.dev/getting-started/concepts/point-in-time-joins).
