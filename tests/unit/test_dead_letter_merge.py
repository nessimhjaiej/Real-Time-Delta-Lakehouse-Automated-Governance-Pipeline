"""Dead-letter routing (plain Spark) and the Delta MERGE sink (needs the Delta jar)."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.pipelines.dead_letter import (
    ORDER_DEDUPE_COLUMNS,
    order_record_key,
    order_rules,
    split_rejects,
)
from src.utils.sinks import DeltaMergeSink, SinkFactory

ORDER_COLUMNS = [
    "invoice_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "timestamp",
]
GOOD = ("INV-1", "CUST-1", 1, 2, 10.5, "2026-05-01T10:00:00Z")


def _lit(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, float):
        return f"CAST({value!r} AS DOUBLE)"
    return repr(value)


def local_df(spark: SparkSession, rows: list[tuple], columns: list[str]) -> DataFrame:
    """DataFrame from SQL VALUES (never starts a Python worker)."""
    values = ", ".join("(" + ", ".join(_lit(v) for v in row) + ")" for row in rows)
    return spark.sql(f"SELECT * FROM VALUES {values} AS t({', '.join(columns)})")


def _split(spark: SparkSession, rows: list[tuple]) -> tuple[DataFrame, DataFrame]:
    return split_rejects(
        local_df(spark, rows, ORDER_COLUMNS),
        "orders_batch",
        order_rules(),
        order_record_key(),
        ORDER_DEDUPE_COLUMNS,
    )


def test_a_clean_row_is_not_rejected(spark: SparkSession) -> None:
    valid, rejects = _split(spark, [GOOD])
    assert valid.count() == 1 and rejects.count() == 0


def test_each_rule_gives_its_own_reason(spark: SparkSession) -> None:
    rows = [
        ("INV-2", None, 2, 1, 5.0, "2026-05-01T10:00:00Z"),  # null_key
        ("INV-3", "CUST-3", 3, 1, 5.0, "not-a-date"),  # bad_timestamp
        ("INV-4", "CUST-4", 4, None, 5.0, "2026-05-01T10:00:00Z"),  # missing_value
        ("INV-5", "CUST-5", 5, -1, 5.0, "2026-05-01T10:00:00Z"),  # negative_value
        ("INV-6", "CUST-6", 6, 1, -5.0, "2026-05-01T10:00:00Z"),  # negative_value
    ]
    valid, rejects = _split(spark, [GOOD, *rows])

    got = {r["record_key"]: r["reason"] for r in rejects.collect()}
    assert got == {
        "INV-2|2": "null_key",
        "INV-3|3": "bad_timestamp",
        "INV-4|4": "missing_value",
        "INV-5|5": "negative_value",
        "INV-6|6": "negative_value",
    }
    assert [r["invoice_id"] for r in valid.collect()] == ["INV-1"]


def test_only_the_extra_copies_of_a_row_are_duplicates(spark: SparkSession) -> None:
    valid, rejects = _split(spark, [GOOD, GOOD, GOOD])

    assert valid.count() == 1
    assert [r["reason"] for r in rejects.collect()] == ["duplicate_row"] * 2


def test_reject_rows_keep_the_original_row_as_json(spark: SparkSession) -> None:
    _, rejects = _split(
        spark, [("INV-5", "CUST-5", 5, -1, 5.0, "2026-05-01T10:00:00Z")]
    )
    row = rejects.collect()[0]

    assert row["source_table"] == "orders_batch"
    assert (
        '"quantity":-1' in row["payload"] and '"customer_id":"CUST-5"' in row["payload"]
    )
    assert row["rejected_at"] is not None


def _read(spark: SparkSession, path: Path) -> dict[int, str]:
    rows = spark.read.format("delta").load(str(path)).collect()
    return {r["id"]: r["value"] for r in rows}


def test_merge_inserts_updates_and_is_idempotent(
    delta_spark: SparkSession, tmp_path: Path
) -> None:
    path = tmp_path / "t"
    sink = DeltaMergeSink(path, keys=["id"])
    sink.write(local_df(delta_spark, [(1, "a"), (2, "b")], ["id", "value"]))
    second = local_df(delta_spark, [(2, "B"), (3, "c")], ["id", "value"])
    sink.write(second)
    sink.write(second)  # same load again: nothing changes

    assert _read(delta_spark, path) == {1: "a", 2: "B", 3: "c"}


def test_merge_deletes_rows_missing_from_a_full_snapshot(
    delta_spark: SparkSession, tmp_path: Path
) -> None:
    path = tmp_path / "t"
    sink = DeltaMergeSink(path, keys=["id"], delete_unmatched=True)
    sink.write(local_df(delta_spark, [(1, "a"), (2, "b")], ["id", "value"]))
    sink.write(local_df(delta_spark, [(2, "b"), (3, "c")], ["id", "value"]))

    assert _read(delta_spark, path) == {2: "b", 3: "c"}


def test_merge_adds_new_columns_and_drops_duplicate_keys(
    delta_spark: SparkSession, tmp_path: Path
) -> None:
    path = tmp_path / "t"
    sink = DeltaMergeSink(path, keys=["id"])
    sink.write(local_df(delta_spark, [(1, "a")], ["id", "value"]))
    sink.write(
        local_df(delta_spark, [(1, "A", "x"), (1, "A", "x")], ["id", "value", "extra"])
    )

    rows = delta_spark.read.format("delta").load(str(path)).collect()
    assert len(rows) == 1 and rows[0]["extra"] == "x" and rows[0]["value"] == "A"


def test_the_factory_builds_a_merge_sink() -> None:
    sink = SinkFactory.create("delta_merge", "/x", keys="a, b", delete_unmatched="true")
    assert isinstance(sink, DeltaMergeSink)
    assert sink.keys == ["a", "b"] and sink.delete_unmatched
