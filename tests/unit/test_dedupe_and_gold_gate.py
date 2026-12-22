"""Silver dedupes on the order line's own key; Gold is checked before it is written."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.pipelines.bronze import STREAM_ORDER_SCHEMA
from src.pipelines.dead_letter import (
    ORDER_DEDUPE_COLUMNS,
    order_record_key,
    order_rules,
    split_rejects,
)
from src.pipelines.quality import check_gold
from src.pipelines.silver import cleanse

ORDER_COLUMNS = [f.name for f in STREAM_ORDER_SCHEMA.fields]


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


def _line(ts: str, invoice: str = "INV-1", product: str = "1") -> tuple:
    return (invoice, "CUST-1", "Ada", "a@example.com", "10.0.0.1", product, 1, 9.5, ts)


# --- Silver dedupe ---------------------------------------------------------


def test_same_line_with_two_timestamps_is_one_silver_row(spark: SparkSession) -> None:
    rows = [_line("2026-05-01T10:05:00Z"), _line("2026-05-01T10:00:00Z")]
    silver = cleanse(local_df(spark, rows, ORDER_COLUMNS), source_name="batch")

    result = silver.collect()
    assert len(result) == 1  # order_line_id stays unique
    # Earliest kept (10:00 not 10:05; Spark shows it in the session time zone).
    assert result[0]["timestamp"].minute == 0


def test_dead_letter_keeps_the_earliest_copy(spark: SparkSession) -> None:
    rows = [_line("2026-05-01T10:05:00Z"), _line("2026-05-01T10:00:00Z")]
    valid, rejects = split_rejects(
        local_df(spark, rows, ORDER_COLUMNS),
        "orders_batch",
        order_rules(),
        order_record_key(),
        ORDER_DEDUPE_COLUMNS,
        keep_first_by="timestamp",
    )

    assert [r["timestamp"] for r in valid.collect()] == ["2026-05-01T10:00:00Z"]
    assert [r["reason"] for r in rejects.collect()] == ["duplicate_row"]


def test_streaming_drops_a_repeat_within_the_watermark(
    spark: SparkSession, tmp_path: Path
) -> None:
    source = tmp_path / "in"
    source.mkdir()
    events = [
        _line("2026-05-01T10:00:00Z"),
        _line("2026-05-01T10:03:00Z"),  # same line again 3 minutes later
        _line("2026-05-01T10:01:00Z", invoice="INV-2"),
    ]
    with open(source / "events.json", "w", encoding="utf-8") as handle:
        for event in events:
            handle.write(
                json.dumps(dict(zip(ORDER_COLUMNS, event, strict=True))) + "\n"
            )

    stream = spark.readStream.schema(STREAM_ORDER_SCHEMA).json(str(source))
    query = (
        cleanse(stream, source_name="stream", is_streaming=True)
        .writeStream.format("memory")
        .queryName("dedupe_test")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    rows = spark.sql("SELECT invoice_id FROM dedupe_test").collect()
    assert sorted(r["invoice_id"] for r in rows) == ["INV-1", "INV-2"]


# --- Gold gate -------------------------------------------------------------


def _gold(spark: SparkSession, **overrides: list[tuple]) -> dict[str, DataFrame]:
    tables = {
        "dim_customers": (["customer_id", "country"], [("c1", "France")]),
        "dim_products": (["product_id", "price"], [("1", 9.5)]),
        "fact_orders": (
            [
                "order_line_id",
                "customer_id",
                "product_id",
                "quantity",
                "unit_price",
                "total_amount",
                "order_date",
            ],
            [("c1_INV-1_1", "c1", "1", 1, 9.5, 9.5, "2026-05-01")],
        ),
        "fact_returns": (
            [
                "return_id",
                "order_line_id",
                "customer_id",
                "product_id",
                "quantity_returned",
                "refund_amount",
                "return_date",
            ],
            [("RET-1", "c1_INV-1_1", "c1", "1", 1, 9.5, "2026-05-03")],
        ),
    }
    built = {}
    for name, (columns, rows) in tables.items():
        df = local_df(spark, overrides.get(name, rows), columns)
        for date_column in ("order_date", "return_date"):
            if date_column in columns:
                df = df.withColumn(date_column, df[date_column].cast("date"))
        built[name] = df
    built["dim_date"] = spark.sql(
        "SELECT CAST(d AS DATE) AS full_date, CAST(date_format(d, 'yyyyMMdd') AS INT)"
        " AS date_key FROM VALUES (DATE'2026-05-01'), (DATE'2026-05-03') AS t(d)"
    )
    return built


def test_clean_gold_passes(spark: SparkSession) -> None:
    assert check_gold(_gold(spark)) == []


def test_duplicate_key_and_bad_measure_fail(spark: SparkSession) -> None:
    row = ("c1_INV-1_1", "c1", "1", 0, 9.5, 0.0, "2026-05-01")
    failures = check_gold(_gold(spark, fact_orders=[row, row]))

    assert any(
        "order_line_id: expect_column_values_to_be_unique" in f for f in failures
    )
    assert any("quantity: expect_column_values_to_be_between" in f for f in failures)


def test_a_return_without_its_order_line_fails(spark: SparkSession) -> None:
    orphan = ("RET-1", "c9_INV-9_1", "c1", "1", 1, 9.5, "2026-05-03")
    failures = check_gold(_gold(spark, fact_returns=[orphan]))

    assert failures == [
        "gold_fact_returns.order_line_id: 1 row(s) with no match in "
        "fact_orders.order_line_id"
    ]


def test_a_fact_date_outside_the_calendar_fails(spark: SparkSession) -> None:
    late = ("c1_INV-1_1", "c1", "1", 1, 9.5, 9.5, "2030-01-01")
    failures = check_gold(_gold(spark, fact_orders=[late]))

    assert any("fact_orders.order_date" in f and "dim_date" in f for f in failures)
