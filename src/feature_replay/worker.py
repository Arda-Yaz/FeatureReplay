"""Advance a namespaced Redis replay from an immutable order Parquet file."""

import argparse
import os
from pathlib import Path

from redis import Redis

from .cli import parse_timestamp
from .data import read_orders
from .online import PublicationConflict, Replay, ReplayUnavailable, Store


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("orders", type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--as-of", type=parse_timestamp, required=True)
    parser.add_argument("--publish", action="store_true", help="Route the live API to this replay")
    parser.add_argument(
        "--redis-url",
        default=os.getenv("FEATURE_REPLAY_REDIS_URL", "redis://127.0.0.1:6379/0"),
    )
    args = parser.parse_args()
    with Redis.from_url(args.redis_url, socket_timeout=5.0) as client:
        store = Store(client, args.namespace)
        previous = store.active_namespace() if args.publish else None
        Replay(store, read_orders(args.orders)).advance(args.as_of)
        if args.publish:
            try:
                store.activate(previous)
            except (PublicationConflict, ReplayUnavailable) as error:
                parser.exit(1, f"{error}\n")
        print(f"{args.namespace} advanced through {args.as_of} at offset {store.checkpoint()}")


if __name__ == "__main__":
    main()
