import json
import subprocess
import sys
from pathlib import Path

import pytest

from feature_replay.contracts import Order
from feature_replay.data import read_orders, write_orders
from feature_replay.import_orders import FIELDS, import_orders


def _lookup(path: Path, customer: str, as_of: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "feature_replay.lookup",
            str(path),
            "--customer-id",
            customer,
            "--as-of",
            as_of,
        ],
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    ("customer", "as_of", "utc", "count", "spend", "age"),
    [
        ("001", "1970-01-01T11:00:00Z", "1970-01-01T11:00:00Z", 0, 0, None),
        ("001", "1970-01-01T13:00:00+01:00", "1970-01-01T12:00:00Z", 1, 500, 7200),
        ("missing", "1970-01-01T12:00:00Z", "1970-01-01T12:00:00Z", 0, 0, None),
    ],
)
def test_historical_lookup(
    tmp_path: Path,
    customer: str,
    as_of: str,
    utc: str,
    count: int,
    spend: int,
    age: int | None,
) -> None:
    orders = tmp_path / "orders.parquet"
    write_orders(orders, [Order("late", "001", 10 * 3600, 12 * 3600, 500)])
    result = _lookup(orders, customer, as_of)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {
        "customer_id": customer,
        "as_of": utc,
        "features": {
            "orders_7d": count,
            "spend_30d_pence": spend,
            "seconds_since_last_order": age,
        },
    }


def test_historical_lookup_rejects_timestamp_without_offset(tmp_path: Path) -> None:
    result = _lookup(tmp_path / "unused.parquet", "001", "1970-01-01T11:00:00")
    assert result.returncode == 2
    assert not result.stdout
    assert "use an ISO 8601 timestamp with a timezone and whole seconds" in result.stderr


def test_csv_import_preserves_ids_arrivals_and_existing_output(tmp_path: Path) -> None:
    source, output = tmp_path / "orders.csv", tmp_path / "orders.parquet"
    heading = ",".join(FIELDS) + "\n"
    valid = "0001,0042,1970-01-01T10:00:00Z,1970-01-01T13:00:00+01:00,500\n"
    source.write_text(heading + valid * 2, encoding="utf-8")
    assert import_orders(source, output) == 1
    assert read_orders(output) == [Order("0001", "0042", 36000, 43200, 500)]
    original = output.read_bytes()
    source.write_text(heading + valid + valid.replace("500", "501"), encoding="utf-8")
    with pytest.raises(ValueError, match="line 3: conflicting duplicate order 0001"):
        import_orders(source, output)
    source.write_text(heading + valid.replace("13:00", "10:00"), encoding="utf-8")
    with pytest.raises(ValueError, match="line 2: An order cannot arrive before"):
        import_orders(source, output)
    assert output.read_bytes() == original
