from src.pipelines.fault_report import compare, format_report


def _entry(key: str, fault: str) -> dict[str, str]:
    return {"record_key": key, "fault_type": fault, "source_table": "orders_batch"}


def test_every_fault_caught_is_ok() -> None:
    manifest = [_entry("a|1", "null_key"), _entry("b|2", "duplicate_row")]
    report = compare(manifest, [("a|1", "null_key"), ("b|2", "duplicate_row")])

    assert report.ok
    assert report.injected == {"null_key": 1, "duplicate_row": 1}
    assert report.caught == report.injected


def test_a_fault_that_was_not_routed_is_missed() -> None:
    report = compare([_entry("a|1", "null_key")], [])

    assert not report.ok
    assert report.missed == [("a|1", "null_key")]


def test_a_reject_that_was_not_injected_is_unexpected() -> None:
    report = compare([], [("z|9", "missing_value")])

    assert not report.ok
    assert report.unexpected == [("z|9", "missing_value")]


def test_wrong_reason_counts_as_missed_and_unexpected() -> None:
    report = compare([_entry("a|1", "null_key")], [("a|1", "negative_value")])

    assert report.missed == [("a|1", "null_key")]
    assert report.unexpected == [("a|1", "negative_value")]


def test_repeated_reject_beyond_what_was_injected_is_unexpected() -> None:
    report = compare([_entry("a|1", "duplicate_row")], [("a|1", "duplicate_row")] * 2)

    assert report.caught["duplicate_row"] == 1
    assert report.unexpected == [("a|1", "duplicate_row")]


def test_the_printed_report_states_the_result() -> None:
    ok = compare([_entry("a|1", "null_key")], [("a|1", "null_key")])
    bad = compare([_entry("a|1", "null_key")], [])

    assert "every fault caught" in format_report(ok)
    assert "MISMATCH" in format_report(bad)
