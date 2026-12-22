"""Generate the raw source files: customers, a year of batch orders, and returns.

    python -m src.utils.fetch_api_data      # once: the product catalog
    python -m src.utils.seed_data           # writes data/customers.csv,
                                            #   data/raw_transactions/orders_batch.csv,
                                            #   data/raw_transactions/returns.csv

All activity comes from ``order_generator`` (see its docstring for the realism
rules), so the Kafka producer and these files describe the same customers and the
same catalog prices. ``--seed`` makes a run reproducible; ``--end`` is the last
day of history (default: yesterday), so streaming events continue from there.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from src.utils.order_generator import (
    CUSTOMERS_PATH,
    PROJECT_ROOT,
    Customer,
    OrderFactory,
    build_customers,
    generate_batch_orders,
    generate_returns,
    load_catalog,
)

OUTPUT_PATH = PROJECT_ROOT / "data" / "raw_transactions" / "orders_batch.csv"
RETURNS_PATH = PROJECT_ROOT / "data" / "raw_transactions" / "returns.csv"

ORDER_COLUMNS = [
    "invoice_id",
    "customer_id",
    "customer_name",
    "email",
    "ip_address",
    "product_id",
    "quantity",
    "unit_price",
    "timestamp",
]
RETURN_COLUMNS = [
    "return_id",
    "invoice_id",
    "customer_id",
    "product_id",
    "quantity_returned",
    "reason",
    "status",
    "return_timestamp",
    "refund_amount",
]
CUSTOMER_COLUMNS = [
    "customer_id",
    "full_name",
    "email",
    "ip_address",
    "country",
    "first_sign_up",
]


def _write(path: Path, columns: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def _customer_row(customer: Customer) -> dict[str, Any]:
    return {
        "customer_id": customer.customer_id,
        "full_name": customer.full_name,
        "email": customer.email,
        "ip_address": customer.ip_address,
        "country": customer.country,
        "first_sign_up": customer.first_sign_up.isoformat(),
    }


def generate_mock_orders(
    num_rows: int = 10000,
    seed: int = 42,
    end: date | None = None,
    history_days: int = 365,
) -> dict[str, int]:
    """Write customers.csv, orders_batch.csv and returns.csv; return their row counts."""
    end = end or date.today() - timedelta(days=1)
    start = end - timedelta(days=history_days - 1)
    rng = random.Random(seed)

    catalog = load_catalog()
    customers = build_customers(rng, history_start=start, end=end)
    factory = OrderFactory(rng, catalog, customers, start, end)
    orders = generate_batch_orders(factory, target_lines=num_rows)
    returns = generate_returns(
        rng, orders, catalog, as_of=datetime.combine(end, datetime.max.time())
    )

    # Clean data again: a manifest from an earlier fault injection no longer applies.
    (PROJECT_ROOT / "data" / "fault_manifest.json").unlink(missing_ok=True)

    _write(CUSTOMERS_PATH, CUSTOMER_COLUMNS, [_customer_row(c) for c in customers])
    _write(OUTPUT_PATH, ORDER_COLUMNS, orders)
    _write(RETURNS_PATH, RETURN_COLUMNS, returns)

    counts = {
        "customers": len(customers),
        "order_lines": len(orders),
        "returns": len(returns),
    }
    print(
        f"Generated {counts['customers']} customers, {counts['order_lines']} order lines "
        f"({start} .. {end}) and {counts['returns']} returns."
    )
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--rows", type=int, default=10000, help="approximate order lines"
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--end",
        type=date.fromisoformat,
        default=None,
        help="last history day, YYYY-MM-DD",
    )
    args = parser.parse_args()
    generate_mock_orders(args.rows, args.seed, args.end)
