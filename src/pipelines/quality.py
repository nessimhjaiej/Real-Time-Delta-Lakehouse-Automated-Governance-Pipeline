"""
basically citcuit breaker for the silver-to-gold pipeline. If any Silver table fails
its Great Expectations suite, the quality gate task fails and the Gold layer is not built.
This prevents bad data from propagating into the star schema.

Gold has its own gate (``check_gold``), run by the Gold pipeline on the tables it
has just built and *before* it writes them: every key unique and not null, sane
measures, and no fact row pointing at a dimension row that does not exist.
Bronze is deliberately not gated: it keeps raw data as it arrived, and bad rows
are routed to the dead letter in Silver instead of stopping the pipeline.
"""

from __future__ import annotations

import logging
from collections.abc import Callable

import great_expectations as gx
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.data_context import AbstractDataContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as f

from config.lake import LAKE_ROOT
from config.spark_config import get_spark_session

logger = logging.getLogger(__name__)

SILVER_PATHS = {
    "silver_orders_batch": f"{LAKE_ROOT}/silver/orders_batch",
    "silver_orders_stream": f"{LAKE_ROOT}/silver/orders_stream",
    "silver_products_catalog": f"{LAKE_ROOT}/silver/products_catalog",
    "silver_customers": f"{LAKE_ROOT}/silver/customers",
    "silver_returns": f"{LAKE_ROOT}/silver/returns",
}


class DataQualityError(RuntimeError):
    """Raised when a Silver or Gold table fails its quality checks."""


def _orders_suite(name: str) -> ExpectationSuite:
    """order_line_id must be a real primary key; core FKs/measures must be sane."""
    suite = gx.ExpectationSuite(name=name)
    for expectation in (
        gx.expectations.ExpectColumnValuesToBeUnique(column="order_line_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="order_line_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="customer_id_hash"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="product_id"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="quantity", min_value=0),
        gx.expectations.ExpectColumnValuesToBeBetween(column="unit_price", min_value=0),
    ):
        suite.add_expectation(expectation)
    return suite


def _products_suite(name: str) -> ExpectationSuite:
    suite = gx.ExpectationSuite(name=name)
    for expectation in (
        gx.expectations.ExpectColumnValuesToBeUnique(column="id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="id"),
        gx.expectations.ExpectColumnValuesToBeBetween(column="price", min_value=0),
    ):
        suite.add_expectation(expectation)
    return suite


def _returns_suite(name: str) -> ExpectationSuite:
    """return_id is the key; every return must point at a customer and an order line."""
    suite = gx.ExpectationSuite(name=name)
    for expectation in (
        gx.expectations.ExpectColumnValuesToBeUnique(column="return_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="return_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="order_line_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="customer_id_hash"),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="quantity_returned", min_value=1
        ),
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="refund_amount", min_value=0
        ),
    ):
        suite.add_expectation(expectation)
    return suite


def _customers_suite(name: str) -> ExpectationSuite:
    """Mirrors 01_explore_bronze.py's combined null check on customer_id/email/ip_address."""
    suite = gx.ExpectationSuite(name=name)
    for expectation in (
        gx.expectations.ExpectColumnValuesToBeUnique(column="customer_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="customer_id"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="email"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="ip_address"),
    ):
        suite.add_expectation(expectation)
    return suite


_SUITE_BUILDERS: dict[str, Callable[[str], ExpectationSuite]] = {
    "silver_orders_batch": _orders_suite,
    "silver_orders_stream": _orders_suite,
    "silver_products_catalog": _products_suite,
    "silver_customers": _customers_suite,
    "silver_returns": _returns_suite,
}


def _gold_suite(
    key: str, at_least: dict[str, float] | None = None
) -> Callable[[str], ExpectationSuite]:
    """A Gold table: ``key`` is its primary key; ``at_least`` are minimum values."""

    def build(name: str) -> ExpectationSuite:
        suite = gx.ExpectationSuite(name=name)
        suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column=key))
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=key))
        for column, minimum in (at_least or {}).items():
            suite.add_expectation(
                gx.expectations.ExpectColumnValuesToBeBetween(
                    column=column, min_value=minimum
                )
            )
        return suite

    return build


_SUITE_BUILDERS.update(
    {
        "gold_dim_customers": _gold_suite("customer_id"),
        "gold_dim_products": _gold_suite("product_id", {"price": 0}),
        "gold_dim_date": _gold_suite("date_key"),
        "gold_fact_orders": _gold_suite(
            "order_line_id", {"quantity": 1, "unit_price": 0, "total_amount": 0}
        ),
        "gold_fact_returns": _gold_suite(
            "return_id", {"quantity_returned": 1, "refund_amount": 0}
        ),
    }
)

# (child table, child column, parent table, parent column): every non-null
# child value must exist in the parent. Great Expectations checks one table at a
# time, so these cross-table checks are plain anti-joins.
GOLD_RELATIONSHIPS = [
    ("fact_orders", "customer_id", "dim_customers", "customer_id"),
    ("fact_orders", "product_id", "dim_products", "product_id"),
    ("fact_orders", "order_date", "dim_date", "full_date"),
    ("fact_returns", "customer_id", "dim_customers", "customer_id"),
    ("fact_returns", "product_id", "dim_products", "product_id"),
    ("fact_returns", "return_date", "dim_date", "full_date"),
    ("fact_returns", "order_line_id", "fact_orders", "order_line_id"),
]


def _orphan_count(child: DataFrame, column: str, parent: DataFrame, key: str) -> int:
    values = child.select(column).where(f.col(column).isNotNull())
    known = parent.select(f.col(key).alias(column)).distinct()
    return values.join(known, column, "left_anti").count()


def check_gold(tables: dict[str, DataFrame]) -> list[str]:
    """Validate the Gold tables about to be written; return the failures.

    ``tables`` maps Gold table names (``fact_orders``...) to DataFrames.
    """
    context = gx.get_context(mode="ephemeral")
    failures: list[str] = []
    for name, df in tables.items():
        failures += _validate_table(context, f"gold_{name}", df)
    for child, column, parent, key in GOLD_RELATIONSHIPS:
        if child not in tables or parent not in tables:
            continue
        orphans = _orphan_count(tables[child], column, tables[parent], key)
        if orphans:
            failures.append(
                f"gold_{child}.{column}: {orphans} row(s) with no match in "
                f"{parent}.{key}"
            )
    return failures


def _validate_table(
    context: AbstractDataContext, table_name: str, df: DataFrame
) -> list[str]:
    """Validate one Silver table and return its failed-expectation descriptions."""
    data_source = context.data_sources.add_spark(name=f"{table_name}_source")
    data_asset = data_source.add_dataframe_asset(name=table_name)
    batch_definition = data_asset.add_batch_definition_whole_dataframe(
        f"{table_name}_batch"
    )
    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})

    suite = _SUITE_BUILDERS[table_name](f"{table_name}_suite")
    result = batch.validate(suite)

    failures = []
    for expectation_result in result.results:
        if expectation_result.success:
            continue
        config = expectation_result.expectation_config
        assert config is not None  # always set on a result from batch.validate()
        column = config.kwargs.get("column")
        failures.append(f"{table_name}.{column}: {config.type}")
    return failures


def run_quality_gate() -> None:
    """Validate every Silver table; raise DataQualityError if any suite fails.

    Wired as the Airflow task between silver_layer and gold_layer so a data
    quality regression blocks Gold instead of silently propagating into the
    star schema.
    """
    spark = get_spark_session("SilverToGoldQualityGate")
    try:
        context = gx.get_context(mode="ephemeral")
        all_failures: list[str] = []

        for table_name, path in SILVER_PATHS.items():
            df = spark.read.format("delta").load(path)
            failures = _validate_table(context, table_name, df)
            if failures:
                all_failures.extend(failures)
            else:
                logger.info("Quality gate passed: %s", table_name)

        if all_failures:
            summary = "\n".join(f"  - {failure}" for failure in all_failures)
            raise DataQualityError(f"Silver-to-Gold quality gate failed:\n{summary}")

        logger.info("Silver-to-Gold quality gate passed for all tables.")
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_quality_gate()
