"""The generated source data must look like a real shop, and be reproducible."""

import random
from collections import Counter
from datetime import date, datetime

import pytest

from src.utils.order_generator import (
    OrderFactory,
    Product,
    build_customers,
    generate_batch_orders,
    generate_returns,
)

START, END = date(2026, 1, 1), date(2026, 12, 31)
CATALOG = [
    Product(i, f"item {i}", cat, price)
    for i, (cat, price) in enumerate(
        [("electronics", 99.0), ("jewelery", 250.0), ("men's clothing", 15.5)] * 7, 1
    )
]


def _orders(seed: int = 1, lines: int = 3000) -> tuple[list[dict], OrderFactory]:
    rng = random.Random(seed)
    customers = build_customers(rng, history_start=START, end=END)
    factory = OrderFactory(rng, CATALOG, customers, START, END)
    return generate_batch_orders(factory, target_lines=lines), factory


def test_generation_is_reproducible_for_a_seed() -> None:
    assert _orders(seed=5)[0] == _orders(seed=5)[0]
    assert _orders(seed=5)[0] != _orders(seed=6)[0]


def test_every_line_is_sold_at_the_catalog_price() -> None:
    orders, _ = _orders()
    price = {p.product_id: p.price for p in CATALOG}
    assert all(line["unit_price"] == price[line["product_id"]] for line in orders)
    assert {line["product_id"] for line in orders} == set(price)


def test_invoices_have_several_distinct_products() -> None:
    orders, _ = _orders()
    per_invoice = Counter(line["invoice_id"] for line in orders)
    assert max(per_invoice.values()) > 1
    assert len({(line["invoice_id"], line["product_id"]) for line in orders}) == len(
        orders
    )


def test_customer_activity_is_uneven() -> None:
    orders, _ = _orders()
    by_customer = Counter(line["customer_id"] for line in orders).most_common()
    top_decile = sum(n for _, n in by_customer[: len(by_customer) // 10])
    assert top_decile / len(orders) > 0.25


def test_customers_order_only_after_signing_up() -> None:
    orders, factory = _orders()
    signup = {c.customer_id: c.first_sign_up for c in factory.customers}
    assert all(
        datetime.fromisoformat(str(line["timestamp"]).removesuffix("Z")).date()
        >= signup[line["customer_id"]]
        for line in orders
    )


def test_returns_match_orders_and_never_precede_them() -> None:
    orders, _ = _orders()
    as_of = datetime(2026, 12, 31, 23, 59)
    returns = generate_returns(random.Random(2), orders, CATALOG, as_of)
    assert returns
    lines = {(o["invoice_id"], o["product_id"]): o for o in orders}
    ids = [r["return_id"] for r in returns]
    assert len(set(ids)) == len(ids)
    for ret in returns:
        line = lines[(ret["invoice_id"], ret["product_id"])]
        assert ret["customer_id"] == line["customer_id"]
        assert 1 <= ret["quantity_returned"] <= line["quantity"]
        ordered = datetime.fromisoformat(str(line["timestamp"]).removesuffix("Z"))
        assert (
            datetime.fromisoformat(str(ret["return_timestamp"]).removesuffix("Z"))
            > ordered
        )
        assert ret["status"] in {"pending", "refunded", "rejected"}
        if ret["status"] == "refunded":
            assert ret["refund_amount"] == pytest.approx(
                ret["quantity_returned"] * line["unit_price"], abs=0.01
            )
        else:
            assert ret["refund_amount"] == 0


def test_stream_backfill_events_match_the_stream_schema() -> None:
    from src.pipelines.bronze import STREAM_ORDER_SCHEMA
    from src.utils.stream_backfill import generate_stream_events

    now = datetime(2026, 12, 22, 12, 0)
    events = generate_stream_events(50, 12, seed=3, now=now)

    assert events
    columns = [f.name for f in STREAM_ORDER_SCHEMA.fields]
    assert all(list(e) == columns for e in events)
    assert all(isinstance(e["product_id"], str) for e in events)
    assert all(
        datetime.fromisoformat(str(e["timestamp"]).removesuffix("Z")) <= now
        for e in events
    )
