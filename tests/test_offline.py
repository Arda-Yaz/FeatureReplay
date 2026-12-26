from __future__ import annotations

import hashlib
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from openpyxl import Workbook

from feature_replay import data
from feature_replay.contracts import DAY, Features, Order
from feature_replay.offline import evaluate, historical


def _archive(path: Path, rows: list[tuple[str, int | float | None, datetime, int, float]]) -> Path:
    workbook_path = path / "Online Retail.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.append(("InvoiceNo", "CustomerID", "InvoiceDate", "Quantity", "UnitPrice"))
    for row in rows:
        sheet.append(row)
    workbook.save(workbook_path)
    archive_path = path / "online-retail.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.write(workbook_path, arcname=workbook_path.name)
    return archive_path


def test_normalize_and_cache_purchase_lines(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local_date = datetime(2011, 6, 1, 11)
    archive = _archive(
        tmp_path,
        [
            ("0123", 12345.0, local_date.replace(minute=1), 1, 1.002),
            ("0123", 12345, local_date, 1, 1.003),
            ("C124", 12345, local_date, -1, 1),
            ("125", None, local_date, 1, 1),
            ("126", 12345, local_date, 0, 1),
            ("127", 12345, local_date, 1, 0),
        ],
    )
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    monkeypatch.setattr(data, "SOURCE_SHA256", checksum)
    path, manifest = data.prepare(tmp_path, "no-delay")
    orders = data.read_orders(path)
    assert len(orders) == 1
    assert orders[0] == Order("0123", "12345", 1_306_922_460, 1_306_922_460, 201)
    assert manifest["source_sha256"] == checksum
    assert manifest["raw_invoice_lines"] == 6
    assert manifest["retained_lines"] == 2
    assert manifest["multi_timestamp_invoices"] == 1
    for counter in (
        "missing_customer_lines",
        "canceled_lines",
        "nonpositive_quantity_lines",
        "nonpositive_price_lines",
    ):
        assert manifest[counter] == 1
    assert data.prepare(tmp_path, "no-delay") == (path, manifest)


def test_conflicting_invoice_lines_fail(tmp_path: Path) -> None:
    date = datetime(2011, 6, 1, 11)
    archive = _archive(tmp_path, [("123", 12345, date, 1, 1), ("123", 23456, date, 1, 1)])
    with pytest.raises(ValueError, match="Conflicting customer for invoice 123"):
        data.normalize(archive)


def test_fractional_customer_rejected_even_with_old_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    date = datetime(2011, 6, 1, 11)
    archive = _archive(tmp_path, [("123", 42, date, 1, 1), ("124", 42.5, date, 1, 1)])
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    monkeypatch.setattr(data, "SOURCE_SHA256", checksum)
    legacy = tmp_path / f"retail-{checksum}-v1-normalized.parquet"
    data.write_orders(legacy, [Order("124", "42", 0, 0, 100)])
    legacy.with_suffix(".json").write_text("{}", encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid customer ID for invoice 124 on row 3"):
        data.prepare(tmp_path, "no-delay")


@pytest.mark.parametrize(
    ("date", "problem"),
    [
        (datetime(2011, 3, 27, 1, 30), "Nonexistent"),
        (datetime(2011, 10, 30, 1, 30), "Ambiguous"),
    ],
)
def test_invalid_london_invoice_time_rejected_even_with_old_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, date: datetime, problem: str
) -> None:
    archive = _archive(tmp_path, [("123", 42, date, 1, 1)])
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    monkeypatch.setattr(data, "SOURCE_SHA256", checksum)
    legacy = tmp_path / f"retail-{checksum}-v2-normalized.parquet"
    data.write_orders(legacy, [Order("123", "42", 0, 0, 100)])
    legacy.with_suffix(".json").write_text("{}", encoding="utf-8")

    with pytest.raises(
        ValueError, match=f"{problem} London invoice time .* for invoice 123 on row 2"
    ):
        data.prepare(tmp_path, "no-delay")


@pytest.mark.parametrize(
    ("local_time", "expected_utc"),
    [
        (datetime(2011, 3, 27, 0, 59), datetime(2011, 3, 27, 0, 59, tzinfo=UTC)),
        (datetime(2011, 3, 27, 2, 0), datetime(2011, 3, 27, 1, 0, tzinfo=UTC)),
        (datetime(2011, 10, 30, 0, 59), datetime(2011, 10, 29, 23, 59, tzinfo=UTC)),
        (datetime(2011, 10, 30, 2, 0), datetime(2011, 10, 30, 2, 0, tzinfo=UTC)),
    ],
)
def test_valid_london_times_near_clock_changes(
    tmp_path: Path, local_time: datetime, expected_utc: datetime
) -> None:
    archive = _archive(tmp_path, [("123", 42, local_time, 1, 1)])
    orders, _ = data.normalize(archive)
    assert orders[0].event_time == int(expected_utc.timestamp())


def test_corrupted_cached_source_fails_before_normalization(tmp_path: Path) -> None:
    (tmp_path / "online-retail.zip").write_bytes(b"invalid data")
    with pytest.raises(ValueError, match="checksum mismatch"):
        data.prepare(tmp_path)


def test_prepare_verifies_both_cached_histories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive = _archive(tmp_path, [("123", 42, datetime(2011, 6, 1, 11), 1, 1)])
    monkeypatch.setattr(data, "SOURCE_SHA256", hashlib.sha256(archive.read_bytes()).hexdigest())
    base, _ = data.prepare(tmp_path, "no-delay")
    delayed, manifest = data.prepare(tmp_path)
    expected = data.read_orders(delayed)
    invalid = [Order("different", "42", 0, 0, 100)]
    data.write_orders(delayed, invalid)
    assert data.prepare(tmp_path) == (delayed, manifest)
    assert data.read_orders(delayed) == expected

    data.write_orders(base, invalid)
    delayed.with_suffix(".json").write_text("{", encoding="utf-8")
    assert data.prepare(tmp_path) == (delayed, manifest)
    assert data.read_orders(base)[0].order_id == "123"
    assert data.read_orders(delayed) == expected


def test_delay_definition_change_reuses_normalized_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive = _archive(tmp_path, [("123", 42, datetime(2011, 6, 1, 11), 1, 1)])
    monkeypatch.setattr(data, "SOURCE_SHA256", hashlib.sha256(archive.read_bytes()).hexdigest())
    base, base_manifest = data.prepare(tmp_path, "no-delay")
    first, first_manifest = data.prepare(tmp_path)
    monkeypatch.setitem(data.PROFILES, "default", (69, 90, 98))
    second, second_manifest = data.prepare(tmp_path)
    assert first != second
    assert first.exists() and second.exists()
    assert first_manifest["delay_model_sha256"] != second_manifest["delay_model_sha256"]
    assert data.prepare(tmp_path, "no-delay") == (base, base_manifest)


def test_delay_is_deterministic_per_order_and_profile() -> None:
    identifiers = [str(i) for i in range(200)]
    default = {order: data.delay_seconds(order, "default", 42) for order in identifiers}
    heavy_tail = {order: data.delay_seconds(order, "heavy-tail", 42) for order in identifiers}
    assert default == {
        order: data.delay_seconds(order, "default", 42) for order in reversed(identifiers)
    }
    assert default != {order: data.delay_seconds(order, "default", 17) for order in identifiers}
    assert all(0 <= value <= 7 * DAY for value in default.values())
    assert sum(value >= DAY for value in default.values()) < sum(
        value >= DAY for value in heavy_tail.values()
    )
    assert all(data.delay_seconds(order, "no-delay", 42) == 0 for order in identifiers)


def test_historical_enforces_both_clocks_and_window_bounds(tmp_path: Path) -> None:
    path = tmp_path / "orders.parquet"
    data.write_orders(path, [Order("delayed", "1", 10 * 3600, 12 * 3600, 210)])
    before, at_arrival, week, month, unknown, duplicate = historical(
        path,
        [
            ("1", 11 * 3600),
            ("1", 12 * 3600),
            ("1", 10 * 3600 + 7 * DAY),
            ("1", 10 * 3600 + 30 * DAY),
            ("2", 12 * 3600),
            ("1", 11 * 3600),
        ],
    )
    assert before.features == unknown.features == Features()
    assert before == duplicate
    assert at_arrival.features == Features(1, 210, 2 * 3600)
    assert week.features == Features(0, 210, 7 * DAY)
    assert month.features == Features(0, 0, 30 * DAY)


def test_cohort_uses_known_history_and_daily_london_time(tmp_path: Path) -> None:
    path = tmp_path / "orders.parquet"
    first = int(datetime(2011, 2, 28, 11, tzinfo=data.LONDON).timestamp())
    prediction = int(datetime(2011, 3, 30, 11, tzinfo=data.LONDON).timestamp())
    data.write_orders(
        path,
        [
            Order("start", "2", first, first, 10),
            Order("known", "1", prediction - DAY, prediction - DAY, 20),
            Order("late", "1", prediction - 3_600, prediction + 3_600, 30),
            Order("late-only", "3", prediction - 3_600, prediction + 3_600, 40),
            Order("future", "1", prediction + 1, prediction + 1, 50),
        ],
    )
    rows = evaluate(path)
    assert {row.as_of for row in rows} == {prediction}
    assert {row.customer_id for row in rows} == {"1", "2"}
    row = rows[0]
    assert row.correct == Features(1, 20, DAY)
    assert row.naive == Features(2, 50, 3_600)


def test_empty_history_has_no_default_cohort(tmp_path: Path) -> None:
    path = tmp_path / "empty.parquet"
    data.write_orders(path, [])
    assert evaluate(path) == []
    assert historical(path, [("1", DAY)])[0].features == Features()


def test_duplicate_deliveries_count_once_per_id(tmp_path: Path) -> None:
    path = tmp_path / "orders.parquet"
    first = int(datetime(2011, 1, 1, 0, tzinfo=data.LONDON).timestamp())
    at = first + 30 * DAY + 11 * 3600
    order = Order("A", "alice", at, at, 500)
    other = Order("B", "alice", at, at, 500)
    data.write_orders(path, [Order("start", "bob", first, first, 1), order, other, order])
    expected = Features(2, 1000, 0)
    assert historical(path, [("alice", at)])[0].features == expected
    (row,) = evaluate(path)
    assert row.correct == row.naive == expected


@pytest.mark.parametrize(
    "conflict",
    [
        Order("A", "bob", 1, 2, 500),
        Order("A", "alice", 0, 2, 500),
        Order("A", "alice", 1, 3, 500),
        Order("A", "alice", 1, 2, 501),
    ],
)
def test_conflicting_order_id_rejected_offline(tmp_path: Path, conflict: Order) -> None:
    path = tmp_path / "orders.parquet"
    data.write_orders(path, [Order("A", "alice", 1, 2, 500), conflict])
    with pytest.raises(ValueError, match="conflicting duplicate order A"):
        historical(path, [("alice", 1)])
    with pytest.raises(ValueError, match="conflicting duplicate order A"):
        evaluate(path)


def test_negative_purchase_rejected_at_both_input_boundaries(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="negative purchase amount for order refund"):
        Order("refund", "alice", 0, 0, -500)

    path = tmp_path / "orders.parquet"
    with duckdb.connect() as db:
        db.sql(
            """
            SELECT 'refund' AS order_id, 'alice' AS customer_id,
                   to_timestamp(0) AS event_time, to_timestamp(0) AS available_at,
                   -500::BIGINT AS amount_pence
            """
        ).write_parquet(str(path))

    with pytest.raises(ValueError, match="negative purchase amount for order refund"):
        data.read_orders(path)
    with pytest.raises(ValueError, match="negative purchase amount for order refund"):
        historical(path, [("alice", -1)])
    with pytest.raises(ValueError, match="negative purchase amount for order refund"):
        evaluate(path)


def test_order_amount_must_fit_signed_64_bit_pence() -> None:
    with pytest.raises(ValueError, match="exceeds signed 64-bit pence for order oversized"):
        Order("oversized", "alice", 0, 0, 2**63)
