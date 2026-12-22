"""Fill the streaming tables without Kafka.

    python -m src.utils.stream_backfill [--invoices 200] [--hours 36]

Normally ``bronze/orders_stream`` and ``silver/orders_stream`` are written by the
always-on streaming services. Gold needs both, so on a fresh lake (or a new S3
bucket) run this once instead of starting the whole Kafka stack: it generates
recent invoices with the same ``OrderFactory`` the producer uses, writes them to
Bronze in the Kafka payload shape, then to Silver with the same ``cleanse``.

The tables are overwritten. If the streaming services have run against the same
paths before, delete their ``_checkpoints`` folders (or let them start fresh)
before restarting them, since a checkpoint no longer matches overwritten tables.
"""

from __future__ import annotations

import argparse
import logging
import random
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as f

from config.lake import LAKE_ROOT
from config.spark_config import get_spark_session
from src.pipelines.bronze import STREAM_ORDER_SCHEMA
from src.pipelines.silver import SILVER_STREAM_PATH, cleanse
from src.utils.order_generator import OrderFactory, load_catalog, load_customers

logger = logging.getLogger(__name__)

BRONZE_STREAM_PATH = f"{LAKE_ROOT}/bronze/orders_stream"


def generate_stream_events(
    invoices: int, hours: int, seed: int = 7, now: datetime | None = None
) -> list[dict[str, object]]:
    """``invoices`` invoices spread over the last ``hours`` hours, as stream events."""
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    rng = random.Random(seed)
    factory = OrderFactory(
        rng,
        load_catalog(),
        load_customers(),
        start=now.date() - timedelta(days=1),
        end=now.date(),
    )
    events: list[dict[str, object]] = []
    for number in range(invoices):
        moment = now - timedelta(seconds=rng.randint(0, hours * 3600))
        customer = factory.pick_customer()
        if customer.first_sign_up > moment.date():
            continue  # signed up after this moment
        for event in factory.lines(f"INV-STREAM-{5000 + number}", customer, moment):
            event["product_id"] = str(event["product_id"])  # stream schema: string
            events.append(event)
    return events


def _sql_literal(value: object) -> str:
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, float):
        return f"CAST({value!r} AS DOUBLE)"
    return repr(value)


def _events_frame(spark: SparkSession, events: list[dict[str, object]]) -> DataFrame:
    """Events as a typed DataFrame, built with SQL VALUES (no Python workers)."""
    columns = [field.name for field in STREAM_ORDER_SCHEMA.fields]
    values = ", ".join(
        "(" + ", ".join(_sql_literal(e[c]) for c in columns) + ")" for e in events
    )
    raw = spark.sql(f"SELECT * FROM VALUES {values} AS t({', '.join(columns)})")
    return raw.select(
        *[f.col(fld.name).cast(fld.dataType) for fld in STREAM_ORDER_SCHEMA.fields]
    )


def run_backfill(invoices: int = 200, hours: int = 36) -> int:
    """Write bronze + silver orders_stream; return the number of order lines."""
    events = generate_stream_events(invoices, hours)
    spark = get_spark_session("StreamBackfill")
    try:
        bronze = (
            _events_frame(spark, events)
            .withColumn("_ingested_at", f.current_timestamp())
            .withColumn("_source_system", f.lit("kafka_stream"))
        )
        bronze.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(BRONZE_STREAM_PATH)
        logger.info("Wrote %d events to %s", len(events), BRONZE_STREAM_PATH)

        silver = cleanse(
            spark.read.format("delta").load(BRONZE_STREAM_PATH),
            source_name="kafka_stream",
        )
        silver.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(SILVER_STREAM_PATH)
        logger.info("Wrote silver orders_stream to %s", SILVER_STREAM_PATH)
    finally:
        spark.stop()
    return len(events)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--invoices", type=int, default=200)
    parser.add_argument("--hours", type=int, default=36)
    args = parser.parse_args()
    run_backfill(args.invoices, args.hours)
