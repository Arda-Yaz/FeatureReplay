"""Preview or retire completed demo replays from Redis."""

import argparse
import json
import os
from typing import cast

from redis import Redis

from . import online
from .online import Store


def prune(client: Redis, keep: int, *, apply: bool = False) -> list[str]:
    if keep < 0:
        raise ValueError("keep must be nonnegative")
    entries = cast("list[bytes | str]", client.zrevrange(online.DEMO_GENERATIONS_KEY, keep, -1))
    retired = []
    for entry in entries:
        namespace = entry.decode() if isinstance(entry, bytes) else entry
        if Store(client, namespace).retire_demo(keep, apply=apply):
            retired.append(namespace)
    return retired


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep", type=int, default=3, help="Keep at least this many newest demos")
    parser.add_argument("--apply", action="store_true", help="Retire eligible replays")
    parser.add_argument(
        "--redis-url",
        default=os.getenv("FEATURE_REPLAY_REDIS_URL", "redis://127.0.0.1:6379/0"),
    )
    args = parser.parse_args()
    if args.keep < 0:
        parser.error("--keep must be nonnegative")
    with Redis.from_url(args.redis_url, socket_timeout=5.0) as client:
        namespaces = prune(client, args.keep, apply=args.apply)
    print(json.dumps({"applied": args.apply, "namespaces": namespaces}))


if __name__ == "__main__":
    main()
