import json
import logging
import os
import random
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

from kafka import KafkaProducer

from src.utils.order_generator import OrderFactory, load_catalog, load_customers

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_TOPIC = "ecommerce.orders.v1"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")


def build_factory() -> OrderFactory:
    """Same catalog and customers as the batch data (run seed_data first)."""
    today = date.today()
    return OrderFactory(
        random.Random(),
        load_catalog(),
        load_customers(),
        start=today - timedelta(days=365),
        end=today,
    )


def generate_order_events(
    factory: OrderFactory, invoice_num: int
) -> list[dict[str, Any]]:
    """One invoice (1-4 order lines, one customer, "now") as streaming events."""
    customer = factory.pick_customer()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    events = factory.lines(f"INV-STREAM-{invoice_num}", customer, now)
    for event in events:
        event["product_id"] = str(event["product_id"])  # stream schema: string
    return events


def start_producer() -> None:
    """Publishes continuous JSON event payloads to Kafka."""
    factory = build_factory()
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    logger.info(f"Kafka Producer initialized. Streaming to topic: '{KAFKA_TOPIC}'...")

    invoice_counter = 5000
    try:
        while True:
            for event in generate_order_events(factory, invoice_counter):
                producer.send(KAFKA_TOPIC, value=event)
                logger.info(
                    f"Published event: {event['invoice_id']} product {event['product_id']}"
                )
            invoice_counter += 1
            time.sleep(2)  # One invoice every 2 seconds
    except KeyboardInterrupt:
        logger.info("Stopping Kafka Producer...")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    start_producer()
