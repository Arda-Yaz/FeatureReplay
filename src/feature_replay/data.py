"""Normalize the UCI workbook and persist deterministic order histories."""

from __future__ import annotations

import csv
import hashlib
import json
import shutil
import zipfile
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen
from zoneinfo import ZoneInfo

import duckdb
from openpyxl import load_workbook

from .contracts import DAY, FEATURE_VERSION, Order

SOURCE_URL = "https://archive.ics.uci.edu/static/public/352/online%2Bretail.zip"
SOURCE_DOI = "10.24432/C5BW33"
SOURCE_SHA256 = "f5385cbb54bbebf7196389109c6b0621faab0c304e3702548165e71c84aede8b"
LONDON = ZoneInfo("Europe/London")
NORMALIZATION_VERSION = 3
DELAY_VERSION = 1
PROFILES = {
    "default": (70, 90, 98),
    "heavy-tail": (40, 65, 85),
}
DELAY_BOUNDS = (0, 300, 7_200, DAY, 7 * DAY + 1)


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _source_archive(cache_dir: Path) -> Path:
    archive = cache_dir / "online-retail.zip"
    if not archive.exists():
        with TemporaryDirectory(dir=cache_dir) as temporary:
            downloaded = Path(temporary) / archive.name
            try:
                with urlopen(SOURCE_URL, timeout=90) as response, downloaded.open("wb") as out:
                    shutil.copyfileobj(response, out)
            except (URLError, TimeoutError) as error:
                raise RuntimeError(
                    f"Could not download UCI Online Retail from {SOURCE_URL}"
                ) from error
            _validate_archive(downloaded)
            downloaded.replace(archive)
    _validate_checksum(archive)
    return archive


def _workbook_member(archive: zipfile.ZipFile) -> str:
    matches = [name for name in archive.namelist() if Path(name).name == "Online Retail.xlsx"]
    if len(matches) != 1:
        raise ValueError("UCI archive must contain one Online Retail.xlsx workbook")
    return matches[0]


def _validate_archive(path: Path) -> None:
    _validate_checksum(path)
    try:
        with zipfile.ZipFile(path) as archive:
            _workbook_member(archive)
            if archive.testzip() is not None:
                raise ValueError(f"Corrupt UCI archive: {path}")
    except zipfile.BadZipFile as error:
        raise ValueError(f"Invalid UCI ZIP archive: {path}") from error


def _validate_checksum(path: Path) -> None:
    if _sha256(path) != SOURCE_SHA256:
        raise ValueError(
            f"UCI archive checksum mismatch for {path}. Expected SHA256 {SOURCE_SHA256}"
        )


def _invoice_timestamp(date: datetime, order_id: str, row_number: int) -> int:
    first = date.replace(tzinfo=LONDON, fold=0)
    second = first.replace(fold=1)
    if first.utcoffset() == second.utcoffset():
        return int(first.timestamp())

    # A repeated wall time round-trips under both offsets. A skipped time round-trips under neither.
    candidates = [candidate.astimezone(UTC) for candidate in (first, second)]
    valid = [
        instant for instant in candidates if instant.astimezone(LONDON).replace(tzinfo=None) == date
    ]
    if len(valid) == 1:
        return int(valid[0].timestamp())
    problem = "Ambiguous" if valid else "Nonexistent"
    raise ValueError(
        f"{problem} London invoice time {date.isoformat(sep=' ')} "
        f"for invoice {order_id} on row {row_number}"
    )


def normalize(archive_path: Path) -> tuple[list[Order], dict[str, int]]:
    """Aggregate qualifying purchase lines by invoice and audit every exclusion."""
    invoices: dict[str, tuple[str, int, Decimal]] = {}
    multi_timestamp_invoices: set[str] = set()
    counts: Counter[str] = Counter(
        dict.fromkeys(
            (
                "raw_invoice_lines",
                "missing_customer_lines",
                "canceled_lines",
                "nonpositive_quantity_lines",
                "nonpositive_price_lines",
                "retained_lines",
            ),
            0,
        )
    )
    with (
        zipfile.ZipFile(archive_path) as archive,
        archive.open(_workbook_member(archive)) as source,
    ):
        workbook = load_workbook(source, read_only=True, data_only=True)
        try:
            sheet = workbook.active
            if sheet is None:
                raise ValueError("UCI workbook is missing its worksheet")
            rows = sheet.values
            header = next(rows)
            indexes = [
                header.index(column)
                for column in (
                    "InvoiceNo",
                    "CustomerID",
                    "InvoiceDate",
                    "Quantity",
                    "UnitPrice",
                )
            ]
            for row in rows:
                counts["raw_invoice_lines"] += 1
                invoice, customer, date, quantity, price = (row[i] for i in indexes)
                if customer is None or customer == "":
                    counts["missing_customer_lines"] += 1
                    continue
                order_id = str(invoice)
                if order_id.upper().startswith("C"):
                    counts["canceled_lines"] += 1
                    continue
                if not isinstance(quantity, (int, float, Decimal)) or not isinstance(
                    price, (int, float, Decimal)
                ):
                    raise ValueError(f"Invalid quantity or price for invoice {order_id}")
                if quantity <= 0:
                    counts["nonpositive_quantity_lines"] += 1
                    continue
                if price <= 0:
                    counts["nonpositive_price_lines"] += 1
                    continue
                row_number = counts["raw_invoice_lines"] + 1
                if invoice is None or not isinstance(date, datetime):
                    raise ValueError(
                        f"Missing invoice ID or invalid invoice time on row {row_number}"
                    )
                try:
                    if not isinstance(customer, (int, float, Decimal, str)):
                        raise ValueError
                    number = int(customer)
                    if not isinstance(customer, str) and customer != number:
                        raise ValueError
                except (ValueError, OverflowError) as error:
                    raise ValueError(
                        f"Invalid customer ID for invoice {order_id} on row {row_number}. "
                        "Expected a whole-number customer ID."
                    ) from error
                customer_id = str(number)
                timestamp = _invoice_timestamp(date, order_id, row_number)
                line_amount = Decimal(str(price)) * Decimal(str(quantity))
                previous = invoices.get(order_id)
                if previous is not None:
                    previous_customer, previous_timestamp, previous_amount = previous
                    if previous_customer != customer_id:
                        raise ValueError(f"Conflicting customer for invoice {order_id}")
                    if previous_timestamp != timestamp:
                        multi_timestamp_invoices.add(order_id)
                        # Treat the complete invoice as an event when its final line occurred.
                        timestamp = max(timestamp, previous_timestamp)
                    line_amount += previous_amount
                invoices[order_id] = (customer_id, timestamp, line_amount)
                counts["retained_lines"] += 1
        finally:
            workbook.close()

    orders = [
        Order(
            order_id,
            customer,
            timestamp,
            timestamp,
            int((amount * 100).quantize(Decimal(1), rounding=ROUND_HALF_UP)),
        )
        for order_id, (customer, timestamp, amount) in sorted(invoices.items())
    ]
    counts["valid_orders"] = len(orders)
    counts["customers"] = len({order.customer_id for order in orders})
    counts["multi_timestamp_invoices"] = len(multi_timestamp_invoices)
    return orders, dict(counts)


def delay_seconds(order_id: str, profile: str, seed: int) -> int:
    if profile == "no-delay":
        return 0
    thresholds = PROFILES.get(profile)
    if thresholds is None:
        raise ValueError(f"Unknown delay profile: {profile}")
    digest = hashlib.sha256(f"{seed}:{order_id}".encode()).digest()
    percentile = int.from_bytes(digest[:8], "big") % 100
    band = sum(percentile >= threshold for threshold in thresholds)
    start, end = DELAY_BOUNDS[band : band + 2]
    return start + int.from_bytes(digest[8:16], "big") % (end - start)


def _delay_fingerprint(profile: str) -> str | None:
    if profile == "no-delay":
        return None
    config = json.dumps([DELAY_VERSION, PROFILES[profile], DELAY_BOUNDS], separators=(",", ":"))
    return hashlib.sha256(config.encode()).hexdigest()


def write_orders(path: Path, orders: Iterable[Order]) -> None:
    """Write typed and arrival-sorted Parquet, replacing the old file atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as temporary:
        staging = Path(temporary)
        csv_path = staging / "orders.csv"
        parquet_path = staging / "orders.parquet"
        with csv_path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(
                ("order_id", "customer_id", "event_seconds", "available_seconds", "amount_pence")
            )
            writer.writerows(
                (o.order_id, o.customer_id, o.event_time, o.available_at, o.amount_pence)
                for o in orders
            )
        with duckdb.connect() as db:
            db.sql(
                """
                SELECT order_id, customer_id, to_timestamp(event_seconds) AS event_time,
                       to_timestamp(available_seconds) AS available_at, amount_pence,
                       available_seconds - event_seconds AS delay_seconds
                FROM read_csv(?, header = true, columns = {
                    'order_id': 'VARCHAR', 'customer_id': 'VARCHAR', 'event_seconds': 'BIGINT',
                    'available_seconds': 'BIGINT', 'amount_pence': 'BIGINT'
                })
                ORDER BY available_at, order_id
                """,
                params=[str(csv_path)],
            ).write_parquet(str(parquet_path), compression="zstd")
        parquet_path.replace(path)


def read_orders(path: Path) -> list[Order]:
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT order_id, customer_id, epoch(event_time)::BIGINT,
                   epoch(available_at)::BIGINT, amount_pence
            FROM read_parquet(?) ORDER BY available_at, order_id
            """,
            [str(path)],
        ).fetchall()
    return [Order(*row) for row in rows]


def _cached_history(path: Path, source: str) -> dict[str, Any] | None:
    try:
        record = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
        if (
            isinstance(record, dict)
            and record.get("source_sha256") == source
            and record.get("history") == path.name
            and isinstance(record.get("counts"), dict)
            and record.get("orders_sha256") == _sha256(path)
        ):
            return record
    except (OSError, ValueError):
        pass
    return None


def _record_history(path: Path, source: str, counts: dict[str, int]) -> dict[str, Any]:
    record = {
        "history": path.name,
        "source_sha256": source,
        "orders_sha256": _sha256(path),
        "counts": counts,
    }
    with TemporaryDirectory(dir=path.parent) as temporary:
        staged = Path(temporary) / "record.json"
        staged.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        staged.replace(path.with_suffix(".json"))
    return record


def prepare(
    cache_dir: Path, profile: str = "default", seed: int = 42
) -> tuple[Path, dict[str, Any]]:
    if profile not in (*PROFILES, "no-delay"):
        raise ValueError(f"Unknown delay profile: {profile}")
    cache_dir.mkdir(parents=True, exist_ok=True)
    archive = _source_archive(cache_dir)
    source_sha = _sha256(archive)
    prefix = f"retail-{source_sha}-v{NORMALIZATION_VERSION}"
    base = cache_dir / f"{prefix}-normalized.parquet"
    base_record = _cached_history(base, source_sha)
    if base_record is None:
        orders, counts = normalize(archive)
        write_orders(base, orders)
        base_record = _record_history(base, source_sha, counts)
    counts = base_record["counts"]
    delay_model = _delay_fingerprint(profile)
    path = (
        base
        if delay_model is None
        else cache_dir / f"{prefix}-{profile}-{seed}-{delay_model[:16]}.parquet"
    )
    source = base_record["orders_sha256"]
    record = base_record if path == base else _cached_history(path, source)
    if record is None:
        write_orders(
            path,
            (
                Order(
                    o.order_id,
                    o.customer_id,
                    o.event_time,
                    o.event_time + delay_seconds(o.order_id, profile, seed),
                    o.amount_pence,
                )
                for o in read_orders(base)
            ),
        )
        record = _record_history(path, source, counts)
    return path, {
        "source_url": SOURCE_URL,
        "source_doi": SOURCE_DOI,
        "source_sha256": source_sha,
        "orders_sha256": record["orders_sha256"],
        "seed": seed,
        "profile": profile,
        "delay_model_sha256": delay_model,
        "feature_version": FEATURE_VERSION,
        **counts,
    }
