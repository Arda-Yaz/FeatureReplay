"""Advance a namespaced Redis replay from an immutable order Parquet file."""

import argparse
import os
from datetime import datetime
from pathlib import Path

from redis import Redis

from .data import read_orders
from .online import ACTIVE_NAMESPACE_KEY, Replay, Store


def _timestamp(value: str) -> int:
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.microsecond:
            raise ValueError
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "use an ISO 8601 timestamp with a timezone and whole seconds"
        ) from error
    return int(parsed.timestamp())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("orders", type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--as-of", type=_timestamp, required=True)
    parser.add_argument("--publish", action="store_true", help="Route the live API to this replay")
    parser.add_argument(
        "--redis-url",
        default=os.getenv("FEATURE_REPLAY_REDIS_URL", "redis://127.0.0.1:6379/0"),
    )
    args = parser.parse_args()
    with Redis.from_url(args.redis_url, socket_timeout=5.0) as client:
        store = Store(client, args.namespace)
        Replay(store, read_orders(args.orders)).advance(args.as_of)
        if args.publish:
            client.set(ACTIVE_NAMESPACE_KEY, args.namespace)
        print(f"{args.namespace} advanced through {args.as_of} at offset {store.checkpoint()}")


if __name__ == "__main__":
    main()
