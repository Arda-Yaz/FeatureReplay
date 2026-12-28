"""Run the full experiment and leave the verified snapshot available over HTTP."""

import argparse
import asyncio
import csv
import hashlib
import json
import os
import platform
import shutil
import socket
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import astuple
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from typing import Any, cast
from uuid import uuid4

import httpx
import uvicorn
from redis import Redis

from .api import create_app
from .artifacts import ARTIFACT_FILES, inventory
from .benchmark import CONNECTION_MODES, benchmark
from .contracts import FEATURE_VERSION
from .data import prepare, read_orders
from .offline import Comparison, evaluate, historical
from .online import Replay, Store
from .verification import (
    FEATURES,
    cohort_overlap,
    crash_worker,
    export_leakage_orders,
    export_predictions,
    iso,
    leakage,
    recovery,
    verify_late_arrival,
)

REDIS_URL = "redis://127.0.0.1:6379/0"
API_URL = "http://127.0.0.1:8000"
P95_TARGET_MS = 20


def git_sha() -> str | None:
    if revision := os.getenv("FEATURE_REPLAY_GIT_SHA"):
        return revision
    git = Path(".git")
    if not (git / "HEAD").is_file():
        return None
    head = (git / "HEAD").read_text().strip()
    if not head.startswith("ref: "):
        return head
    ref = head.removeprefix("ref: ")
    if (git / ref).is_file():
        return (git / ref).read_text().strip()
    if (git / "packed-refs").is_file():
        for line in (git / "packed-refs").read_text().splitlines():
            if line.endswith(f" {ref}"):
                return line.split()[0]
    return None


def build_fingerprints(package: Path, lockfile: Path) -> dict[str, str | None]:
    source = hashlib.sha256()
    for path in sorted(package.rglob("*.py")):
        with path.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        source.update(f"{path.relative_to(package).as_posix()}\0{digest}\n".encode())
    lock_digest = None
    if lockfile.is_file():
        with lockfile.open("rb") as file:
            lock_digest = hashlib.file_digest(file, "sha256").hexdigest()
    return {"source_sha256": source.hexdigest(), "lockfile_sha256": lock_digest}


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _verify_http(client: httpx.Client, row: Comparison) -> dict[str, Any]:
    expected = {
        "customer_id": row.customer_id,
        "as_of": iso(row.as_of),
        "features": dict(zip(FEATURES, astuple(row.correct), strict=True)),
    }
    try:
        response = client.get(f"/v1/customers/{row.customer_id}/features")
        response.raise_for_status()
        actual = response.json()
    except (httpx.HTTPError, ValueError) as error:
        actual = {"error": str(error)}
    return {} if actual == expected else {"expected": expected, "actual": actual}


def parity(
    replay: Replay, rows: Sequence[Comparison], api_url: str, mismatch_path: Path
) -> dict[str, Any]:
    store = replay.store
    checked = mismatches = http_checked = http_mismatches = 0
    with (
        mismatch_path.open("w", encoding="utf-8", newline="") as output,
        httpx.Client(base_url=api_url, timeout=5.0) as client,
    ):
        writer = csv.writer(output)
        writer.writerow(["source", "customer_id", "as_of", "expected", "actual"])
        for as_of, grouped in groupby(rows, key=lambda row: row.as_of):
            group = sorted(grouped, key=lambda row: row.customer_id)
            replay.advance(as_of)
            for row, snapshot in zip(
                group, store.read_many([row.customer_id for row in group]), strict=True
            ):
                checked += 1
                if snapshot.as_of != as_of or snapshot.features != row.correct:
                    mismatches += 1
                    if mismatches <= 100:
                        writer.writerow(
                            ["redis", row.customer_id, iso(as_of), row.correct, snapshot]
                        )
            selected = group[(as_of // 86_400) % len(group)]
            http_checked += 1
            if mismatch := _verify_http(client, selected):
                http_mismatches += 1
                if http_mismatches <= 100:
                    writer.writerow(
                        [
                            "http",
                            selected.customer_id,
                            iso(as_of),
                            json.dumps(mismatch["expected"]),
                            json.dumps(mismatch["actual"]),
                        ]
                    )
    return {
        "redis_rows_checked": checked,
        "redis_mismatches": mismatches,
        "http_rows_checked": http_checked,
        "http_mismatches": http_mismatches,
        "match_rate": (checked - mismatches) / checked if checked else 0.0,
    }


def _clear_namespace(client: Redis, namespace: str) -> None:
    keys = list(client.scan_iter(match=f"feature-replay:{namespace}:*"))
    if keys:
        client.delete(*keys)


@contextmanager
def candidate_api(redis_url: str, namespace: str) -> Iterator[str]:
    """Serve only this candidate on an ephemeral loopback port during verification."""
    app = create_app(redis_url=redis_url, namespace=namespace)
    config = uvicorn.Config(app, access_log=False, log_config=None, timeout_graceful_shutdown=5)
    server = uvicorn.Server(config)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 5
            while not server.started:
                if not thread.is_alive() or time.monotonic() >= deadline:
                    raise RuntimeError("Candidate API did not start")
                time.sleep(0.01)
            yield url
        finally:
            server.should_exit = True
            thread.join(timeout=10)


def _publish_artifacts(root: Path, output: Path) -> None:
    # Stage all copies before replacing any of the existing top-level files.
    with TemporaryDirectory(dir=root) as temporary:
        stage = Path(temporary)
        previous = stage / "previous"
        previous.mkdir()
        for name in ARTIFACT_FILES:
            shutil.copyfile(output / name, stage / name)
            if (root / name).exists():
                shutil.copyfile(root / name, previous / name)
        marker = stage / "latest-success.txt"
        marker.write_text(output.relative_to(root).as_posix() + "\n", encoding="utf-8")
        replaced = []
        try:
            for name in ARTIFACT_FILES:
                (stage / name).replace(root / name)
                replaced.append(name)
            marker.replace(root / marker.name)
        except (OSError, KeyboardInterrupt):
            for name in reversed(replaced):
                if (previous / name).exists():
                    (previous / name).replace(root / name)
                else:
                    (root / name).unlink()
            raise


def run(args: argparse.Namespace) -> int:
    root: Path = args.artifacts
    output = root / "runs" / uuid4().hex
    output.mkdir(parents=True)
    print(f"Run artifacts: {output}", flush=True)
    try:
        result = _run_experiment(args, output)
        if result == 0 and not getattr(args, "offline_only", False):
            _publish_artifacts(root, output)
        return result
    except (Exception, KeyboardInterrupt) as error:
        write_json(output / "error.json", {"type": type(error).__name__, "message": str(error)})
        raise


def _run_experiment(args: argparse.Namespace, output: Path) -> int:
    offline_only = getattr(args, "offline_only", False)
    print("Preparing UCI Online Retail and evaluating historical features…", flush=True)
    path, metadata = prepare(args.data, args.profile, args.seed)
    control_path, _ = prepare(args.data, "no-delay", args.seed)
    with path.open("rb") as file:
        data_version = hashlib.file_digest(file, "sha256").hexdigest()
    manifest = {
        "dataset": metadata,
        "run_mode": "offline" if offline_only else "full",
        "dataset_version": data_version,
        "delay_seed": args.seed,
        "delay_profile": args.profile,
        "feature_contract_version": FEATURE_VERSION,
        "git_commit": git_sha(),
        "build": build_fingerprints(
            Path(__file__).resolve().parent,
            Path(
                os.getenv(
                    "FEATURE_REPLAY_LOCKFILE", Path(__file__).resolve().parents[2] / "uv.lock"
                )
            ),
        ),
    }
    write_json(output / "manifest.json", manifest)
    rows = sorted(evaluate(path), key=lambda row: (row.as_of, row.customer_id))
    control_rows = rows if args.profile == "no-delay" else evaluate(control_path)
    leakage_result, examples = leakage(rows)
    control_result, _ = leakage(control_rows)
    overlap = cohort_overlap(rows, control_rows)
    del control_rows
    leakage_result["cohort_overlap"] = overlap
    leakage_result["no_delay_control"] = control_result
    export_predictions(
        output / "predictions.csv.gz",
        rows,
        dataset_version=data_version,
        contract_version=FEATURE_VERSION,
    )
    with (output / "leakage_examples.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(
            ["customer_id", "as_of"]
            + [f"{mode}_{name}" for mode in ("correct", "naive") for name in FEATURES]
        )
        for row in examples:
            writer.writerow(
                (row.customer_id, iso(row.as_of)) + astuple(row.correct) + astuple(row.naive)
            )

    orders = read_orders(path)
    export_leakage_orders(output / "leakage_orders.csv", examples, orders)
    if not rows or not orders:
        raise ValueError("The experiment produced no predictions or no orders")
    if not control_result["prediction_rows"]:
        raise ValueError("The no-delay control produced no predictions")
    if offline_only:
        passed = control_result["affected_rows"] == 0
        write_json(
            output / "report.json",
            {
                "leakage": leakage_result,
                "skipped_checks": ["redis", "http", "recovery", "benchmark"],
                "passed": passed,
            },
        )
        manifest["artifacts"] = inventory(output, len(rows), offline=True)
        write_json(output / "manifest.json", manifest)
        print(f"Offline predictions: {len(rows):,}. Affected: {leakage_result['affected_rows']:,}.")
        return 0 if passed else 1
    customers = sorted({order.customer_id for order in orders})
    final_at = max(rows[-1].as_of, max(order.available_at for order in orders))
    client = Redis.from_url(args.redis_url, socket_timeout=5.0)
    namespace = f"demo-{uuid4().hex}"
    clean = Store(client, namespace)
    published = False
    try:
        previous = clean.active_namespace()
        print(f"Checking {len(rows):,} predictions against Redis and the HTTP API…", flush=True)
        replay = Replay(clean, orders)
        with candidate_api(args.redis_url, namespace) as candidate_url:
            parity_result = parity(replay, rows, candidate_url, output / "parity_mismatches.csv")
            replay.advance(final_at)
            print("Measuring HTTP latency…", flush=True)
            step = max(1, len(customers) // 100)
            benchmark_result = asyncio.run(
                benchmark(
                    candidate_url,
                    customers[::step][:100],
                    connection_mode=args.benchmark_connection_mode,
                )
            )
        final_expected = historical(path, [(customer, final_at) for customer in customers])
        final_matches = clean.read_many(customers) == final_expected
        print("Interrupting and resuming the worker and replaying duplicate orders…", flush=True)
        recovery_result = recovery(path, orders, clean, final_at, args.redis_url, namespace)
        stable = verify_late_arrival(args.data, Store(client, f"{namespace}-late"))
        benchmark_result["environment"] = {
            "platform": platform.platform(),
            "logical_cpus": os.cpu_count(),
            "python": platform.python_version(),
            "redis": cast("dict[str, Any]", client.info("server"))["redis_version"],
        }
        benchmark_result["p95_target_ms"] = P95_TARGET_MS
        p95 = benchmark_result["p95_ms"]
        benchmark_result["p95_target_met"] = p95 is not None and p95 <= P95_TARGET_MS
        passed = (
            (args.profile == "no-delay" or leakage_result["affected_rows"] > 0)
            and control_result["affected_rows"] == 0
            and parity_result["redis_mismatches"] == parity_result["http_mismatches"] == 0
            and final_matches
            and recovery_result["restart_equal"]
            and recovery_result["duplicates_equal"]
            and stable
            and benchmark_result["warmup_errors"] == benchmark_result["errors"] == 0
        )
        write_json(output / "benchmark.json", benchmark_result)
        write_json(
            output / "report.json",
            {
                "leakage": leakage_result,
                "parity": parity_result,
                "recovery": recovery_result,
                "historical_stability": stable,
                "final_snapshot_matches": final_matches,
                "final_as_of": iso(final_at),
                "benchmark": benchmark_result,
                "passed": passed,
            },
        )
        manifest["artifacts"] = inventory(output, len(rows))
        write_json(output / "manifest.json", manifest)
        if passed:
            httpx.get(f"{args.api_url.rstrip('/')}/healthz", timeout=5.0).raise_for_status()
            clean.activate(previous, demo_completed_at=time.time_ns() // 1_000_000)
            published = True
        print(f"\nPredictions                 {len(rows):,}")
        print(f"Rows affected               {leakage_result['affected_rows']:,}")
        print(f"Leakage rate                {leakage_result['leakage_rate']:.3%}")
        for name, values in leakage_result["features"].items():
            print(f"  {name:<26}{values['rate']:.3%}")
        print(f"No-delay control            {control_result['leakage_rate']:.3%}")
        print(
            f"Prediction cohort overlap   {overlap['shared']:,} shared, "
            f"{overlap['profile_only']:,} profile only, {overlap['control_only']:,} control only"
        )
        print(f"Offline/online parity       {parity_result['match_rate']:.3%}")
        print(f"HTTP mismatches             {parity_result['http_mismatches']:,}")
        print(f"Final snapshot matches      {final_matches}")
        print(f"Worker recovery matched     {recovery_result['restart_equal']}")
        print(f"Duplicate replay matched    {recovery_result['duplicates_equal']}")
        print(f"Historical results stable   {stable}")
        print(f"HTTP connections            {benchmark_result['connection_mode']}")
        print(
            f"API p50 / p95 / p99 (ms)     {benchmark_result['p50_ms']} / {p95} / "
            f"{benchmark_result['p99_ms']}"
        )
        print(f"API throughput (req/s)      {benchmark_result['successful_requests_per_second']}")
        print(f"API errors                  {benchmark_result['errors']:,}")
        if not benchmark_result["p95_target_met"]:
            print(f"Warning                     p95 exceeded the {P95_TARGET_MS} ms target")
        print(f"Result                      {'PASS' if passed else 'FAIL'}")
        return 0 if passed else 1
    finally:
        for suffix in ("restart", "duplicate", "late"):
            _clear_namespace(client, f"{namespace}-{suffix}")
        if not published and clean.active_namespace() not in (namespace, namespace.encode()):
            _clear_namespace(client, namespace)
        client.close()


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--worker-crash":
        path, redis_url, namespace, target, phase, offset = sys.argv[2:]
        with Redis.from_url(redis_url, socket_timeout=5.0) as client:
            crash_worker(Path(path), Store(client, namespace), int(target), phase, int(offset))
        return 1
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--artifacts", type=Path, default=Path("artifacts"))
    parser.add_argument("--redis-url", default=os.getenv("FEATURE_REPLAY_REDIS_URL", REDIS_URL))
    parser.add_argument("--api-url", default=os.getenv("FEATURE_REPLAY_API_URL", API_URL))
    parser.add_argument(
        "--profile", choices=["default", "no-delay", "heavy-tail"], default="default"
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--offline-only", action="store_true", help="Run leakage analysis without Redis or HTTP"
    )
    parser.add_argument(
        "--benchmark-connection-mode",
        choices=CONNECTION_MODES,
        default="shared-pool",
        help="Use one shared HTTP pool or one persistent connection per worker",
    )
    return run(parser.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
