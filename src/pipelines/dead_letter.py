"""Dead-letter routing: bad rows are set aside with a reason, not dropped or fatal.

Silver used to either silently clean a bad row or let it through to fail the
quality gate. Here each source row that breaks a rule is moved to one Delta
table, ``dead_letter/rejects``, with the reason and the original row as JSON
so it can be inspected, fixed upstream and replayed. Good rows continue to
Silver untouched.

Reasons: ``null_key``, ``bad_timestamp``, ``missing_value``, ``negative_value``
and ``duplicate_row`` (the second and later copies of a row; the first is kept).
A row gets the first reason that applies, in that order.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as f

from config.lake import LAKE_ROOT

DEAD_LETTER_PATH = f"{LAKE_ROOT}/dead_letter/rejects"
REJECT_COLUMNS = ["source_table", "reason", "record_key", "payload", "rejected_at"]


@dataclass(frozen=True)
class Rule:
    """``condition`` is true for a row that must be rejected with ``reason``."""

    reason: str
    condition: Column


def _blank(name: str) -> Column:
    return f.col(name).isNull() | (f.trim(f.col(name).cast("string")) == "")


def _bad_timestamp(name: str) -> Column:
    return f.col(name).isNull() | f.col(name).cast("timestamp").isNull()


def order_rules() -> list[Rule]:
    """Rules for raw (Bronze) order lines."""
    return [
        Rule(
            "null_key",
            _blank("customer_id") | _blank("invoice_id") | _blank("product_id"),
        ),
        Rule("bad_timestamp", _bad_timestamp("timestamp")),
        Rule(
            "missing_value",
            f.col("quantity").isNull() | f.col("unit_price").isNull(),
        ),
        Rule(
            "negative_value",
            (f.col("quantity").cast("double") <= 0)
            | (f.col("unit_price").cast("double") < 0),
        ),
    ]


# The columns order_line_id is built from: one line per customer, invoice and
# product. A second row with the same three values is a duplicate even if its
# timestamp differs.
ORDER_LINE_KEY = ["customer_id", "invoice_id", "product_id"]
ORDER_DEDUPE_COLUMNS = ORDER_LINE_KEY


def order_record_key() -> Column:
    """An order line is identified by its invoice and product."""
    return f.concat_ws("|", f.col("invoice_id"), f.col("product_id").cast("string"))


def return_rules() -> list[Rule]:
    """Rules for raw (Bronze) returns."""
    return [
        Rule(
            "null_key",
            _blank("return_id")
            | _blank("invoice_id")
            | _blank("product_id")
            | _blank("customer_id"),
        ),
        Rule("bad_timestamp", _bad_timestamp("return_timestamp")),
        Rule(
            "missing_value",
            f.col("quantity_returned").isNull() | f.col("refund_amount").isNull(),
        ),
        Rule(
            "negative_value",
            (f.col("quantity_returned").cast("double") <= 0)
            | (f.col("refund_amount").cast("double") < 0),
        ),
    ]


RETURN_DEDUPE_COLUMNS = ["return_id"]


def return_record_key() -> Column:
    return f.col("return_id").cast("string")


def split_rejects(
    df: DataFrame,
    source_table: str,
    rules: list[Rule],
    record_key: Column,
    dedupe_columns: list[str] | None = None,
    keep_first_by: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Split ``df`` into ``(valid rows, reject rows)``.

    Valid rows keep the input columns. Reject rows have ``REJECT_COLUMNS``:
    where it came from, why, which record, the whole original row as JSON, when.
    With ``dedupe_columns``, the second and later rows sharing those values are
    rejected as ``duplicate_row``; with ``keep_first_by`` (a timestamp column)
    the earliest one is the row kept. Batch DataFrames only (it uses a window).
    """
    reasons = [f.when(rule.condition, f.lit(rule.reason)) for rule in rules]
    if dedupe_columns:
        ordering = [f.monotonically_increasing_id()]
        if keep_first_by:
            ordering.insert(0, f.col(keep_first_by).cast("timestamp").asc_nulls_last())
        order = Window.partitionBy(*dedupe_columns).orderBy(*ordering)
        reasons.append(f.when(f.row_number().over(order) > 1, f.lit("duplicate_row")))

    original = df.columns
    flagged = df.withColumn("_reject_reason", f.coalesce(*reasons))
    valid = flagged.filter(f.col("_reject_reason").isNull()).select(*original)
    rejects = flagged.filter(f.col("_reject_reason").isNotNull()).select(
        f.lit(source_table).alias("source_table"),
        f.col("_reject_reason").alias("reason"),
        record_key.alias("record_key"),
        f.to_json(f.struct(*original)).alias("payload"),
        f.current_timestamp().alias("rejected_at"),
    )
    return valid, rejects


def write_rejects(rejects: DataFrame, source_table: str) -> None:
    """Replace this source's rows in the dead-letter table, keep every other source's.

    Silver is rebuilt from a full snapshot on each run, so the rejects of that
    snapshot replace the previous ones instead of piling up run after run.
    """
    rejects.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"source_table = '{source_table}'"
    ).save(DEAD_LETTER_PATH)
