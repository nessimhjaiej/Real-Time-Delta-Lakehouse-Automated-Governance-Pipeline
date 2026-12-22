"""Realistic synthetic e-commerce activity, shared by the batch seeder and the Kafka producer.

What "realistic" means here (each point fixes a gap the first generator had):

* every product in the catalog (``data/raw_transactions/products_api.json``) is
  sold, at its real catalog price, with a few best-sellers and a long tail;
* an invoice has 1-4 lines (distinct products) for one customer at one moment;
* customer activity is uneven: a few heavy repeat buyers, many occasional ones;
* customers sign up *before* their first order and come from a realistic country
  mix, not 250 equally likely countries;
* order volume follows a calendar: busier in Nov/Dec (with a Black Friday spike),
  quieter in summer, evening-peaked, mild weekday pattern;
* about 5-12 % of lines are returned (rate depends on the product category), some
  days later, with category-specific reasons and a status that depends on age.

Everything is driven by one ``random.Random`` so a seed reproduces a dataset.
"""

from __future__ import annotations

import json
import random
import re
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from faker import Faker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
PRODUCTS_PATH = DATA_DIR / "raw_transactions" / "products_api.json"
CUSTOMERS_PATH = DATA_DIR / "customers.csv"

FIRST_CUSTOMER_NUMBER = 100
CUSTOMER_COUNT = 900  # CUST-100 .. CUST-999, as in the original dataset

COUNTRIES: list[tuple[str, int]] = [
    ("France", 30),
    ("Germany", 14),
    ("United Kingdom", 12),
    ("Spain", 9),
    ("Italy", 8),
    ("United States", 7),
    ("Belgium", 6),
    ("Netherlands", 5),
    ("Switzerland", 4),
    ("Canada", 3),
    ("Portugal", 2),
]
EMAIL_DOMAINS: list[tuple[str, int]] = [
    ("gmail.com", 45),
    ("outlook.com", 15),
    ("yahoo.com", 12),
    ("hotmail.com", 10),
    ("icloud.com", 8),
    ("proton.me", 5),
    ("orange.fr", 5),
]

LINES_PER_INVOICE = ([1, 2, 3, 4], [62, 25, 9, 4])
QUANTITY_CHEAP = ([1, 2, 3, 4, 5], [40, 28, 16, 10, 6])  # unit price < 20
QUANTITY_NORMAL = ([1, 2, 3, 4, 5], [68, 20, 7, 3, 2])
CHEAP_PRICE = 20.0

# Share of order lines that end up returned, by catalog category.
RETURN_RATE = {
    "men's clothing": 0.09,
    "women's clothing": 0.12,
    "jewelery": 0.04,  # (sic) fakestoreapi's spelling
    "electronics": 0.05,
}
DEFAULT_RETURN_RATE = 0.06
_CLOTHING_REASONS = [
    ("wrong size", 40),
    ("not as described", 20),
    ("changed mind", 20),
    ("defective", 10),
    ("arrived late", 10),
]
RETURN_REASONS: dict[str, list[tuple[str, int]]] = {
    "men's clothing": _CLOTHING_REASONS,
    "women's clothing": _CLOTHING_REASONS,
    "jewelery": [
        ("not as described", 35),
        ("changed mind", 30),
        ("defective", 15),
        ("arrived late", 10),
        ("wrong item", 10),
    ],
    "electronics": [
        ("defective", 40),
        ("changed mind", 25),
        ("not as described", 20),
        ("arrived late", 10),
        ("wrong item", 5),
    ],
}
PENDING_WITHIN_DAYS = 4  # returns this recent are still being processed
REJECTED_SHARE = 0.08

MONTH_FACTOR = {
    1: 0.85,
    2: 0.80,
    3: 0.90,
    4: 0.95,
    5: 1.00,
    6: 1.00,
    7: 0.90,
    8: 0.85,
    9: 1.00,
    10: 1.05,
    11: 1.40,
    12: 1.55,
}
WEEKDAY_FACTOR = [1.10, 1.00, 1.00, 1.00, 1.05, 0.95, 1.00]  # Monday first
HOUR_WEIGHTS = [
    1,
    1,
    0.5,
    0.3,
    0.3,
    0.5,
    1,
    2,
    3,
    4,
    5,
    5,
    6,
    6,
    5,
    5,
    5,
    6,
    7,
    8,
    9,
    8,
    5,
    3,
]


@dataclass(frozen=True)
class Product:
    product_id: int
    title: str
    category: str
    price: float


@dataclass(frozen=True)
class Customer:
    customer_id: str
    full_name: str
    email: str
    ip_address: str
    country: str
    first_sign_up: date


def load_catalog(path: Path = PRODUCTS_PATH) -> list[Product]:
    """Read the product catalog the pipeline ingests (so prices always match)."""
    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found. Run `python -m src.utils.fetch_api_data` first."
        )
    items = json.loads(path.read_text(encoding="utf-8"))
    return [
        Product(int(p["id"]), str(p["title"]), str(p["category"]), float(p["price"]))
        for p in items
    ]


def load_customers(path: Path = CUSTOMERS_PATH) -> list[Customer]:
    """Read ``data/customers.csv`` (written by seed_data) for the Kafka producer."""
    import csv

    if not path.exists():
        raise FileNotFoundError(
            f"{path} not found. Run `python -m src.utils.seed_data` first."
        )
    with open(path, newline="", encoding="utf-8") as handle:
        return [
            Customer(
                row["customer_id"],
                row["full_name"],
                row["email"],
                row["ip_address"],
                row["country"],
                date.fromisoformat(row["first_sign_up"]),
            )
            for row in csv.DictReader(handle)
        ]


def _slug(text: str) -> str:
    ascii_text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "", ascii_text.lower()) or "user"


def _weighted(rng: random.Random, pairs: list[tuple[str, int]]) -> str:
    return rng.choices([v for v, _ in pairs], [w for _, w in pairs])[0]


def build_customers(
    rng: random.Random,
    history_start: date,
    end: date,
    count: int = CUSTOMER_COUNT,
    first_number: int = FIRST_CUSTOMER_NUMBER,
) -> list[Customer]:
    """Create customers that signed up before ``end`` (some long before the history)."""
    fake = Faker()
    fake.seed_instance(rng.randint(0, 2**31))
    earliest = history_start - timedelta(days=540)
    latest = end - timedelta(days=21)
    span = (latest - earliest).days
    customers = []
    for number in range(first_number, first_number + count):
        first, last = fake.first_name(), fake.last_name()
        octet = rng.choice([o for o in range(11, 126) if o not in (10, 127)])
        customers.append(
            Customer(
                customer_id=f"CUST-{number}",
                full_name=f"{first} {last}",
                email=f"{_slug(first)}.{_slug(last)}{number}@{_weighted(rng, EMAIL_DOMAINS)}",
                ip_address=f"{octet}.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}",
                country=_weighted(rng, COUNTRIES),
                first_sign_up=earliest + timedelta(days=rng.randint(0, span)),
            )
        )
    return customers


def _black_friday(year: int) -> date:
    thursday, count = date(year, 11, 1), 0
    while True:
        if thursday.weekday() == 3:
            count += 1
            if count == 4:
                return thursday + timedelta(days=1)
        thursday += timedelta(days=1)


def day_weights(start: date, end: date) -> tuple[list[date], list[float]]:
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    weights = []
    for day in days:
        weight = MONTH_FACTOR[day.month] * WEEKDAY_FACTOR[day.weekday()]
        if day == _black_friday(day.year):
            weight *= 2.5
        weights.append(weight)
    return days, weights


class OrderFactory:
    """Draws invoices (customer + moment + 1-4 product lines) from the shared model."""

    def __init__(
        self,
        rng: random.Random,
        catalog: list[Product],
        customers: list[Customer],
        start: date,
        end: date,
    ) -> None:
        if not catalog or not customers:
            raise ValueError("catalog and customers must not be empty")
        self.rng = rng
        self.catalog = catalog
        self.customers = customers
        self.days, self.day_weights = day_weights(start, end)
        # A few heavy buyers, a long tail: Zipf-like weights over a shuffled order.
        order = list(range(len(customers)))
        rng.shuffle(order)
        self.customer_weights = [0.0] * len(customers)
        for rank, index in enumerate(order):
            self.customer_weights[index] = 1.0 / (rank + 1) ** 0.9
        # Best-sellers and a long tail across the catalog.
        product_order = list(range(len(catalog)))
        rng.shuffle(product_order)
        self.product_weights = [0.0] * len(catalog)
        for rank, index in enumerate(product_order):
            self.product_weights[index] = 1.0 / (rank + 1) ** 0.6

    def pick_customer(self) -> Customer:
        return self.rng.choices(self.customers, self.customer_weights)[0]

    def moment_for(self, customer: Customer) -> datetime:
        """A timestamp on/after the customer's sign-up, shaped by season and hour."""
        for _ in range(30):
            day = self.rng.choices(self.days, self.day_weights)[0]
            if day >= customer.first_sign_up:
                break
        else:
            day = max(customer.first_sign_up, self.days[0])
        hour = self.rng.choices(range(24), HOUR_WEIGHTS)[0]
        return datetime(day.year, day.month, day.day, hour) + timedelta(
            minutes=self.rng.randint(0, 59), seconds=self.rng.randint(0, 59)
        )

    def lines(
        self, invoice_id: str, customer: Customer, moment: datetime
    ) -> list[dict[str, Any]]:
        n_lines = self.rng.choices(*LINES_PER_INVOICE)[0]
        chosen: dict[int, Product] = {}
        while len(chosen) < min(n_lines, len(self.catalog)):
            product = self.rng.choices(self.catalog, self.product_weights)[0]
            chosen.setdefault(product.product_id, product)
        rows = []
        for product in chosen.values():
            tier = QUANTITY_CHEAP if product.price < CHEAP_PRICE else QUANTITY_NORMAL
            rows.append(
                {
                    "invoice_id": invoice_id,
                    "customer_id": customer.customer_id,
                    "customer_name": customer.full_name,
                    "email": customer.email,
                    "ip_address": customer.ip_address,
                    "product_id": product.product_id,
                    "quantity": self.rng.choices(*tier)[0],
                    "unit_price": product.price,
                    "timestamp": moment.isoformat() + "Z",
                }
            )
        return rows


def generate_batch_orders(
    factory: OrderFactory, target_lines: int, first_invoice_number: int = 1000
) -> list[dict[str, Any]]:
    """About ``target_lines`` order lines, numbered in chronological order."""
    pending: list[tuple[datetime, Customer]] = []
    estimated_lines, mean_lines = 0.0, 1.6
    while estimated_lines < target_lines:
        customer = factory.pick_customer()
        pending.append((factory.moment_for(customer), customer))
        estimated_lines += mean_lines
    pending.sort(key=lambda item: item[0])
    rows: list[dict[str, Any]] = []
    for offset, (moment, customer) in enumerate(pending):
        rows.extend(
            factory.lines(f"INV-{first_invoice_number + offset}", customer, moment)
        )
    return rows


def generate_returns(
    rng: random.Random,
    order_lines: list[dict[str, Any]],
    catalog: list[Product],
    as_of: datetime,
) -> list[dict[str, Any]]:
    """Returns for a share of the order lines, in return-date order, as of ``as_of``."""
    category = {p.product_id: p.category for p in catalog}
    found: list[dict[str, Any]] = []
    for line in order_lines:
        cat = category[line["product_id"]]
        if rng.random() >= RETURN_RATE.get(cat, DEFAULT_RETURN_RATE):
            continue
        ordered = datetime.fromisoformat(str(line["timestamp"]).removesuffix("Z"))
        returned = ordered + timedelta(
            days=2 + int(rng.expovariate(1 / 8)),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        if returned > as_of:
            continue  # has not happened yet
        quantity = line["quantity"]
        quantity_returned = quantity if rng.random() < 0.8 else rng.randint(1, quantity)
        if (as_of - returned).days < PENDING_WITHIN_DAYS:
            status = "pending"
        else:
            status = "rejected" if rng.random() < REJECTED_SHARE else "refunded"
        refund = (
            round(quantity_returned * line["unit_price"], 2)
            if status == "refunded"
            else 0.0
        )
        found.append(
            {
                "invoice_id": line["invoice_id"],
                "customer_id": line["customer_id"],
                "product_id": line["product_id"],
                "quantity_returned": quantity_returned,
                "reason": _weighted(rng, RETURN_REASONS.get(cat, _CLOTHING_REASONS)),
                "status": status,
                "return_timestamp": returned.isoformat() + "Z",
                "refund_amount": refund,
            }
        )
    found.sort(key=lambda r: r["return_timestamp"])
    return [
        {"return_id": f"RET-{i:06d}", **row} for i, row in enumerate(found, start=1)
    ]
