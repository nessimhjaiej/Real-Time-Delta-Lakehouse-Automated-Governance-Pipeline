"""Silver layer cleansing and governance checks."""

from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as f
from pyspark.sql.streaming import StreamingQuery

from config.lake import LAKE_ROOT
from config.spark_config import get_spark_session
from src.pipelines.dead_letter import (
    ORDER_DEDUPE_COLUMNS,
    ORDER_LINE_KEY,
    RETURN_DEDUPE_COLUMNS,
    order_record_key,
    order_rules,
    return_record_key,
    return_rules,
    split_rejects,
    write_rejects,
)

logger = logging.getLogger(__name__)

BRONZE_BATCH_PATH = f"{LAKE_ROOT}/bronze/orders_batch"
BRONZE_STREAM_PATH = f"{LAKE_ROOT}/bronze/orders_stream"
BRONZE_PRODUCTS_PATH = f"{LAKE_ROOT}/bronze/products_catalog"
SILVER_BATCH_PATH = f"{LAKE_ROOT}/silver/orders_batch"
SILVER_STREAM_PATH = f"{LAKE_ROOT}/silver/orders_stream"
SILVER_PRODUCTS_PATH = f"{LAKE_ROOT}/silver/products_catalog"
SILVER_STREAM_CHECKPOINT = f"{LAKE_ROOT}/silver/_checkpoints/orders_stream"
BRONZE_CUSTOMERS_PATH = f"{LAKE_ROOT}/bronze/customers"
SILVER_CUSTOMERS_PATH = f"{LAKE_ROOT}/silver/customers"
BRONZE_RETURNS_PATH = f"{LAKE_ROOT}/bronze/returns"
SILVER_RETURNS_PATH = f"{LAKE_ROOT}/silver/returns"


def hash_customer_id(col: Column) -> Column:
    """Pseudonymize a customer id; shared by orders and customers so keys join."""
    return f.sha2(f.trim(col), 256)


def hash_email(col: Column) -> Column:
    """Pseudonymize an email address (case- and whitespace-insensitive)."""
    return f.sha2(f.lower(f.trim(col)), 256)


def hash_ip_address(col: Column) -> Column:
    """Pseudonymize an IP address."""
    return f.sha2(f.trim(col), 256)


def cleanse(df: DataFrame, source_name: str, is_streaming: bool = False) -> DataFrame:
    """Deduplicate orders, protect PII, enforce types, and add Silver metadata."""

    # 1. Standardize timestamp
    df = df.withColumn("timestamp", f.col("timestamp").cast("timestamp"))

    # 2. Deduplicate on exactly the columns order_line_id is built from, so the
    #    id is unique in Silver. (Including the timestamp here used to let the
    #    same line through twice when it arrived with two different timestamps.)
    if is_streaming:
        # Keeps dedup state bounded: a key is remembered for 10 minutes of event
        # time, so a repeat within that window is dropped (Spark 3.5+).
        df = df.withWatermark("timestamp", "10 minutes").dropDuplicatesWithinWatermark(
            ORDER_LINE_KEY
        )
    else:
        # Keep the earliest event of each line, deterministically.
        first = Window.partitionBy(*ORDER_LINE_KEY).orderBy(
            f.col("timestamp").asc_nulls_last()
        )
        df = (
            df.withColumn("_line_rank", f.row_number().over(first))
            .filter(f.col("_line_rank") == 1)
            .drop("_line_rank")
        )

    # 3. Transform & Select final columns explicitly
    return (
        df.withColumn("customer_id_hash", hash_customer_id(f.col("customer_id")))
        .withColumn(
            "order_line_id",
            f.concat_ws(
                "_",
                f.col("customer_id_hash"),
                f.col("invoice_id"),
                f.col("product_id"),
            ),
        )
        .withColumn("quantity", f.col("quantity").cast("integer"))
        .withColumn("unit_price", f.col("unit_price").cast("double"))
        .withColumn("total_amount", f.round(f.col("quantity") * f.col("unit_price"), 2))
        .withColumn("email_hash", hash_email(f.col("email")))
        .withColumn("ip_address_hash", hash_ip_address(f.col("ip_address")))
        .withColumn("_silver_source", f.lit(source_name))
        .withColumn("_processed_at", f.current_timestamp())
        .select(
            "order_line_id",
            "invoice_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
            "timestamp",
            "customer_id_hash",
            "email_hash",
            "ip_address_hash",
            "_silver_source",
            "_processed_at",
        )
    )


def cleanse_products(df: DataFrame) -> DataFrame:
    """Remove duplicate catalog entries and add Silver metadata."""
    return (
        df.dropDuplicates(["id"])
        .withColumn("price", f.col("price").cast("double"))
        .withColumn("_processed_at", f.current_timestamp())
    )


def cleanse_customers(df: DataFrame) -> DataFrame:
    """PII scrubbing for customer id, email and ip address.

    ``customer_id`` is hashed exactly like ``customer_id_hash`` in ``cleanse`` so
    Gold's ``fact_orders.customer_id`` joins to ``dim_customers.customer_id``.
    All other columns are retained as-is.
    """
    return (
        df.withColumn("customer_id", hash_customer_id(f.col("customer_id")))
        .withColumn("email", hash_email(f.col("email")))
        .withColumn("ip_address", hash_ip_address(f.col("ip_address")))
    )


def cleanse_returns(df: DataFrame) -> DataFrame:
    """Deduplicate returns, pseudonymize the customer and link back to the order line.

    ``order_line_id`` is built exactly like in ``cleanse`` (hashed customer, invoice,
    product) so Gold's ``fact_returns.order_line_id`` joins to ``fact_orders``.
    Text fields are trimmed and lower-cased so the reason/status vocabularies are
    stable; the raw customer id is dropped.
    """
    return (
        df.dropDuplicates(["return_id"])
        .withColumn("customer_id_hash", hash_customer_id(f.col("customer_id")))
        .withColumn(
            "order_line_id",
            f.concat_ws(
                "_",
                f.col("customer_id_hash"),
                f.col("invoice_id"),
                f.col("product_id"),
            ),
        )
        .withColumn("quantity_returned", f.col("quantity_returned").cast("integer"))
        .withColumn("refund_amount", f.col("refund_amount").cast("double"))
        .withColumn("reason", f.lower(f.trim(f.col("reason"))))
        .withColumn("status", f.lower(f.trim(f.col("status"))))
        .withColumn("return_timestamp", f.col("return_timestamp").cast("timestamp"))
        .withColumn("_silver_source", f.lit("returns_batch_csv"))
        .withColumn("_processed_at", f.current_timestamp())
        .select(
            "return_id",
            "order_line_id",
            "invoice_id",
            "product_id",
            "customer_id_hash",
            "quantity_returned",
            "refund_amount",
            "reason",
            "status",
            "return_timestamp",
            "_silver_source",
            "_processed_at",
        )
    )


def write_batch_silver(spark: SparkSession) -> None:
    """Transform Bronze batch data, then overwrite Silver tables.

    Order lines and returns that break a rule (missing key, bad timestamp,
    negative value, duplicate...) are routed to the dead-letter table instead
    of Silver; see ``dead_letter``.
    """
    good_orders, order_rejects = split_rejects(
        spark.read.format("delta").load(BRONZE_BATCH_PATH),
        "orders_batch",
        order_rules(),
        order_record_key(),
        ORDER_DEDUPE_COLUMNS,
        keep_first_by="timestamp",
    )
    good_returns, return_rejects = split_rejects(
        spark.read.format("delta").load(BRONZE_RETURNS_PATH),
        "returns",
        return_rules(),
        return_record_key(),
        RETURN_DEDUPE_COLUMNS,
        keep_first_by="return_timestamp",
    )
    batch_orders = cleanse(good_orders, source_name="uci_batch_csv", is_streaming=False)
    products = cleanse_products(spark.read.format("delta").load(BRONZE_PRODUCTS_PATH))
    customers = cleanse_customers(
        spark.read.format("delta").load(BRONZE_CUSTOMERS_PATH)
    )
    returns = cleanse_returns(good_returns)
    batch_orders.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(SILVER_BATCH_PATH)

    products.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(SILVER_PRODUCTS_PATH)
    customers.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(SILVER_CUSTOMERS_PATH)
    returns.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(SILVER_RETURNS_PATH)

    write_rejects(order_rejects, "orders_batch")
    write_rejects(return_rejects, "returns")

    logger.info(
        "Silver batch orders, product catalog, customer and returns data written successfully."
    )


def start_streaming_silver(spark: SparkSession) -> StreamingQuery:
    """Start the Bronze-to-Silver order stream and return its active query."""
    # Defensively stop any existing query writing to the same path/checkpoint
    for q in spark.streams.active:
        if q.name is None or "SilverOrdersStream" not in (q.name or ""):
            continue
        logger.info("Stopping existing streaming query: %s", q.id)
        q.stop()

    stream_orders = cleanse(
        spark.readStream.format("delta").load(BRONZE_STREAM_PATH),
        source_name="kafka_stream",
        is_streaming=True,
    )

    return (
        stream_orders.writeStream.format("delta")
        .queryName("SilverOrdersStream")
        .outputMode("append")
        .option("checkpointLocation", SILVER_STREAM_CHECKPOINT)
        .start(SILVER_STREAM_PATH)
    )


def run_silver_pipeline() -> StreamingQuery:
    """Run batch Silver transformations and start the Silver streaming query."""
    spark = get_spark_session("SilverTransformation")
    write_batch_silver(spark)
    query = start_streaming_silver(spark)
    logger.info("Silver streaming query started: %s", query.id)
    return query


def run_silver_batch_pipeline() -> None:
    """Run only finite Silver batch transformations for Airflow."""
    spark = get_spark_session("SilverBatchTransformation")
    try:
        write_batch_silver(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_silver_pipeline().awaitTermination()
