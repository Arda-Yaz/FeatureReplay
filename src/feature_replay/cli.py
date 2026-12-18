"""Argument parsers shared by command-line entry points."""

import argparse
from datetime import UTC, datetime


def parse_timestamp(value: str) -> int:
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.microsecond:
            raise ValueError
        return int(parsed.astimezone(UTC).timestamp())
    except (ValueError, OverflowError) as error:
        raise argparse.ArgumentTypeError(
            "use an ISO 8601 timestamp with a timezone and whole seconds"
        ) from error
