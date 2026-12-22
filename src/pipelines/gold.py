"""Gold layer: staging, cleaning, and dimensional modeling.

Builds the Gold analytical layer from Silver tables:
    - dim_customers  <- silver_customers
    - dim_products   <- silver_products
    - fact_orders    <- silver_orders_batch + silver_orders_stream
    - fact_returns   <- silver_returns
    - dim_date       <- generated calendar covering the facts' date range

Each build_* function is a pure transformation (DataFrame in, DataFrame out)
so it can be unit tested against small in-memory DataFrames without needing
a live Delta/MinIO setup.
"""

from __future__ import annotations

import logging
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as f

from config.lake import LAKE_ROOT
from src.pipelines.quality import DataQualityError, check_gold
from src.utils.sinks import DeltaMergeSink

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Dimension: customers
# ---------------------------------------------------------------------------

DIM_CUSTOMERS_COLUMNS = [
    "customer_id",
    "full_name",
    "email",
    "ip_address",
    "country",
    "first_sign_up",
]


def build_dim_customers(silver_customers: DataFrame) -> DataFrame:
    """Stage and clean ``silver_customers`` into the ``dim_customers`` table.

    Drops technical metadata (``_ingested_at``, ``_source_system``) and keeps
    only the business attributes, keyed by ``customer_id``.
    """
    return silver_customers.select(*DIM_CUSTOMERS_COLUMNS)


# ---------------------------------------------------------------------------
# Dimension: products
# ---------------------------------------------------------------------------

DIM_PRODUCTS_COLUMNS = [
    "product_id",
    "category",
    "description",
    "price",
    "rating_avg",
    "rating_count",
    "title",
]


def build_dim_products(silver_products: DataFrame) -> DataFrame:
    """Stage and clean ``silver_products`` into the ``dim_products`` table.

    Drops technical metadata (``_ingested_at``, ``_source_system``,
    ``_processed_at``), renames ``id`` to ``product_id`` (the dimension's
    primary key, cast to ``string`` to match ``fact_orders.product_id``), and
    flattens the ``rating`` struct
    (``{rate, count}``) into ``rating_avg``/``rating_count`` so downstream
    SQL/BI consumers don't have to deal with nested fields.
    """
    return silver_products.select(
        f.col("id").cast("string").alias("product_id"),
        "category",
        "description",
        "price",
        f.col("rating.rate").alias("rating_avg"),
        f.col("rating.count").alias("rating_count"),
        "title",
    )


# ---------------------------------------------------------------------------
# Fact: orders
# ---------------------------------------------------------------------------

FACT_ORDERS_COLUMNS = [
    "order_line_id",
    "invoice_id",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price",
    "total_amount",
    "timestamp",
    "order_date",
]

_ORDERS_METADATA_COLUMNS = [
    "_silver_source",
    "_processed_at",
    "email_hash",
    "ip_address_hash",
]


def _stage_orders(orders: DataFrame) -> DataFrame:
    """Common cleanup applied to both batch and stream orders sources.

    Casts ``product_id`` to ``string`` (so batch and stream agree on type),
    drops pipeline metadata and PII hash columns, and aliases
    ``customer_id_hash`` to ``customer_id`` to match the dimension key.
    """
    return (
        orders.withColumn("product_id", f.col("product_id").cast("string"))
        .withColumnRenamed("customer_id_hash", "customer_id")
        .drop(*_ORDERS_METADATA_COLUMNS)
    )


def build_fact_orders(
    silver_orders_batch: DataFrame, silver_orders_stream: DataFrame
) -> DataFrame:
    """Stage, union, and enrich orders into the ``fact_orders`` table.

    Grain: one row per ``order_line_id``. Foreign keys: ``customer_id``,
    ``product_id``, ``order_date`` (-> ``dim_date.full_date``). Recomputes ``total_amount`` as ``quantity * unit_price``
    (rounded to 2 decimals, as in Silver) in Gold, overwriting whatever value (if any) came from Silver, so Gold
    is the single source of truth for that metric.
    """
    batch = _stage_orders(silver_orders_batch)
    stream = _stage_orders(silver_orders_stream)

    orders = (
        batch.unionByName(stream)
        .withColumn("total_amount", f.round(f.col("quantity") * f.col("unit_price"), 2))
        .withColumn("order_date", f.to_date(f.col("timestamp")))
    )

    return orders.select(*FACT_ORDERS_COLUMNS)


# ---------------------------------------------------------------------------
# Fact: returns
# ---------------------------------------------------------------------------

FACT_RETURNS_COLUMNS = [
    "return_id",
    "order_line_id",
    "invoice_id",
    "customer_id",
    "product_id",
    "quantity_returned",
    "refund_amount",
    "reason",
    "status",
    "return_timestamp",
    "return_date",
]


def build_fact_returns(silver_returns: DataFrame) -> DataFrame:
    """Stage ``silver_returns`` into the ``fact_returns`` table.

    Grain: one row per ``return_id`` (one returned order line).
    Foreign keys: ``order_line_id`` (-> ``fact_orders``), ``customer_id`` and
    ``product_id`` (same keys as ``fact_orders``), ``return_date``
    (-> ``dim_date.full_date``). ``refund_amount`` is what has actually been
    refunded: 0 while a return is ``pending`` and for ``rejected`` returns.
    """
    return (
        silver_returns.withColumnRenamed("customer_id_hash", "customer_id")
        .withColumn("product_id", f.col("product_id").cast("string"))
        .withColumn("return_date", f.to_date(f.col("return_timestamp")))
        .select(*FACT_RETURNS_COLUMNS)
    )


# ---------------------------------------------------------------------------
# Dimension: date
# ---------------------------------------------------------------------------

DIM_DATE_COLUMNS = [
    "date_key",
    "full_date",
    "year",
    "quarter",
    "month",
    "month_name",
    "year_month",
    "day",
    "day_of_week",
    "day_name",
    "week_of_year",
    "is_weekend",
]


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    """A calendar table with one row per day from ``start`` to ``end`` (inclusive).

    There is no source system for a calendar, so Gold generates it. ``day_of_week``
    is ISO (Monday = 1 .. Sunday = 7); ``year_month`` is ``YYYY-MM`` so months
    sort correctly across years.
    """
    days = spark.sql(
        f"SELECT explode(sequence(to_date('{start.isoformat()}'), "
        f"to_date('{end.isoformat()}'), interval 1 day)) AS full_date"
    )
    day_of_week = ((f.dayofweek("full_date") + 5) % 7) + 1
    return days.select(
        f.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        f.year("full_date").alias("year"),
        f.quarter("full_date").alias("quarter"),
        f.month("full_date").alias("month"),
        f.date_format("full_date", "MMMM").alias("month_name"),
        f.date_format("full_date", "yyyy-MM").alias("year_month"),
        f.dayofmonth("full_date").alias("day"),
        day_of_week.alias("day_of_week"),
        f.date_format("full_date", "EEEE").alias("day_name"),
        f.weekofyear("full_date").alias("week_of_year"),
        (day_of_week >= 6).alias("is_weekend"),
    ).select(*DIM_DATE_COLUMNS)


def date_range_for_facts(*date_columns: DataFrame) -> tuple[date, date]:
    """First day of the earliest year .. last day of the latest year in the given
    single-column date DataFrames (falls back to the current year when empty)."""
    bounds = [
        row
        for df in date_columns
        for row in [df.agg(f.min(df.columns[0]), f.max(df.columns[0])).first()]
        if row is not None and row[0] is not None
    ]
    if not bounds:
        year = date.today().year
        return date(year, 1, 1), date(year, 12, 31)
    low = min(row[0] for row in bounds)
    high = max(row[1] for row in bounds)
    return date(low.year, 1, 1), date(high.year, 12, 31)


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

SILVER_PATHS = {
    "customers": f"{LAKE_ROOT}/silver/customers",
    "products": f"{LAKE_ROOT}/silver/products_catalog",
    "orders_batch": f"{LAKE_ROOT}/silver/orders_batch",
    "orders_stream": f"{LAKE_ROOT}/silver/orders_stream",
    "returns": f"{LAKE_ROOT}/silver/returns",
}

GOLD_PATHS = {
    "dim_customers": f"{LAKE_ROOT}/gold/dim_customers",
    "dim_products": f"{LAKE_ROOT}/gold/dim_products",
    "fact_orders": f"{LAKE_ROOT}/gold/fact_orders",
    "fact_returns": f"{LAKE_ROOT}/gold/fact_returns",
    "dim_date": f"{LAKE_ROOT}/gold/dim_date",
}

# Primary key of each Gold table: what MERGE matches on.
GOLD_KEYS = {
    "dim_customers": ["customer_id"],
    "dim_products": ["product_id"],
    "fact_orders": ["order_line_id"],
    "fact_returns": ["return_id"],
    "dim_date": ["date_key"],
}


def run_gold_pipeline() -> None:
    """Read Silver tables, build the Gold dims/fact, and write them out."""
    from config.spark_config import get_spark_session

    spark = get_spark_session("GoldLayerBuild")
    try:
        silver_customers = spark.read.format("delta").load(SILVER_PATHS["customers"])
        silver_products = spark.read.format("delta").load(SILVER_PATHS["products"])
        silver_orders_batch = spark.read.format("delta").load(
            SILVER_PATHS["orders_batch"]
        )
        silver_orders_stream = spark.read.format("delta").load(
            SILVER_PATHS["orders_stream"]
        )

        silver_returns = spark.read.format("delta").load(SILVER_PATHS["returns"])

        dim_customers = build_dim_customers(silver_customers)
        dim_products = build_dim_products(silver_products)
        fact_orders = build_fact_orders(silver_orders_batch, silver_orders_stream)
        fact_returns = build_fact_returns(silver_returns)
        start, end = date_range_for_facts(
            fact_orders.select("order_date"), fact_returns.select("return_date")
        )
        dim_date = build_dim_date(spark, start, end)

        outputs = {
            "dim_customers": dim_customers,
            "dim_products": dim_products,
            "fact_orders": fact_orders,
            "fact_returns": fact_returns,
            "dim_date": dim_date,
        }
        # Gold quality gate: check what is about to be published, before any
        # table is written, so a failure leaves the previous Gold untouched.
        for df in outputs.values():
            df.cache()
        failures = check_gold(outputs)
        if failures:
            summary = "\n".join(f"  - {failure}" for failure in failures)
            raise DataQualityError(f"Gold quality gate failed:\n{summary}")
        logger.info("Gold quality gate passed for %d tables.", len(outputs))

        for name, df in outputs.items():
            # Upsert by key. Every input is a full Silver snapshot, so rows that
            # are no longer in Silver (e.g. now routed to the dead letter) are
            # deleted from Gold as well.
            DeltaMergeSink(
                GOLD_PATHS[name], keys=GOLD_KEYS[name], delete_unmatched=True
            ).write(df)

        logger.info("Gold layer built: %s", ", ".join(outputs))
    finally:
        spark.stop()


if __name__ == "__main__":
    run_gold_pipeline()
