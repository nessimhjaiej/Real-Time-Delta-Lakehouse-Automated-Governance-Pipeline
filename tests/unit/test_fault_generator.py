"""The fault generator must be reproducible and must record exactly what it did."""

from collections import Counter

import pytest

from src.utils.fault_generator import FAULT_TYPES, inject_faults, record_key


def _rows(n: int = 400) -> list[dict[str, str]]:
    return [
        {
            "invoice_id": f"INV-{i}",
            "customer_id": f"CUST-{i % 50}",
            "customer_name": "x",
            "email": "x@example.com",
            "ip_address": "10.0.0.1",
            "product_id": str(i % 20 + 1),
            "quantity": "2",
            "unit_price": "10.5",
            "timestamp": "2026-05-01T10:00:00Z",
        }
        for i in range(n)
    ]


def test_each_fault_type_is_injected_equally_and_recorded() -> None:
    rows = _rows()
    faulty, manifest = inject_faults(rows, rate=0.1, seed=1)

    counts = Counter(m["fault_type"] for m in manifest)
    assert counts == {fault: 10 for fault in FAULT_TYPES}
    assert len(faulty) == len(rows) + 10  # only duplicates add rows


def test_each_fault_changes_the_row_it_says_it_does() -> None:
    rows = _rows()
    faulty, manifest = inject_faults(rows, rate=0.1, seed=2)
    by_key = {record_key(r): r for r in faulty}
    originals = {record_key(r): r for r in rows}

    for entry in manifest:
        row, original = by_key[entry["record_key"]], originals[entry["record_key"]]
        if entry["fault_type"] == "null_key":
            assert row["customer_id"] == ""
        elif entry["fault_type"] == "negative_value":
            assert int(row["quantity"]) < 0 or float(row["unit_price"]) < 0
        elif entry["fault_type"] == "bad_timestamp":
            assert row["timestamp"] != original["timestamp"]
        else:
            copies = [r for r in faulty if record_key(r) == entry["record_key"]]
            assert len(copies) == 2 and copies[0] == copies[1]


def test_input_rows_are_not_modified() -> None:
    rows = _rows()
    snapshot = [dict(r) for r in rows]
    inject_faults(rows, rate=0.1, seed=3)
    assert rows == snapshot


def test_same_seed_gives_same_faults() -> None:
    assert inject_faults(_rows(), 0.1, seed=4) == inject_faults(_rows(), 0.1, seed=4)
    assert inject_faults(_rows(), 0.1, seed=4) != inject_faults(_rows(), 0.1, seed=5)


def test_faults_are_on_distinct_rows_except_duplicates_of_clean_rows() -> None:
    _, manifest = inject_faults(_rows(), rate=0.1, seed=6)
    destructive = [
        m["record_key"] for m in manifest if m["fault_type"] != "duplicate_row"
    ]
    assert len(destructive) == len(set(destructive))
    duplicated = {
        m["record_key"] for m in manifest if m["fault_type"] == "duplicate_row"
    }
    assert not duplicated & set(destructive)


def test_lines_with_returns_are_never_corrupted() -> None:
    rows = _rows()
    protected = frozenset(record_key(r) for r in rows[:200])
    _, manifest = inject_faults(rows, rate=0.1, seed=7, protected_keys=protected)
    corrupted = {
        m["record_key"] for m in manifest if m["fault_type"] != "duplicate_row"
    }
    assert not corrupted & protected


def test_too_few_free_lines_is_an_error() -> None:
    rows = _rows(40)
    with pytest.raises(ValueError, match="free of returns"):
        inject_faults(
            rows, 0.5, seed=1, protected_keys=frozenset(record_key(r) for r in rows)
        )
