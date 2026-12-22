"""Inject known faults into the batch orders file, and record exactly which.

    python -m src.utils.seed_data            # clean data (also deletes the manifest)
    python -m src.utils.fault_generator      # faults into orders_batch.csv + manifest
    ...run the pipeline (Bronze -> Silver -> Gold)...
    python -m src.pipelines.fault_report     # injected vs routed to the dead letter

Four fault types, each on its own rows and in equal number:

* ``null_key``       customer_id blanked
* ``negative_value`` quantity or unit_price made negative
* ``bad_timestamp``  timestamp replaced by something that is not a date
* ``duplicate_row``  an exact copy of the line added right after it

The manifest (``data/fault_manifest.json``) is the ground truth. Lines that have
a return are never made to disappear, so returns keep pointing at real orders.
The run is reproducible for a given ``--seed``.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.utils.order_generator import PROJECT_ROOT
from src.utils.seed_data import ORDER_COLUMNS, OUTPUT_PATH, RETURNS_PATH

MANIFEST_PATH = PROJECT_ROOT / "data" / "fault_manifest.json"
SOURCE_TABLE = "orders_batch"
FAULT_TYPES = ("null_key", "negative_value", "bad_timestamp", "duplicate_row")
BAD_TIMESTAMPS = ["not-a-date", "2026-13-45T99:00:00Z", "yesterday", ""]

Row = dict[str, str]


def record_key(row: Row) -> str:
    """Identifies an order line, same as the dead letter's ``record_key``."""
    return f"{row['invoice_id']}|{row['product_id']}"


def inject_faults(
    rows: list[Row],
    rate: float,
    seed: int,
    protected_keys: frozenset[str] = frozenset(),
) -> tuple[list[Row], list[dict[str, Any]]]:
    """Return ``(faulty rows, manifest entries)``; ``rows`` is not modified.

    ``rate`` is the share of rows to fault, split evenly over the four types
    (so a few rows fewer than ``rate`` if it does not divide by four).
    ``protected_keys`` are lines that must not be removed from the data, so they
    only ever receive the harmless ``duplicate_row`` fault.
    """
    per_type = round(rate * len(rows)) // len(FAULT_TYPES)
    rng = random.Random(seed)
    removable = [i for i, r in enumerate(rows) if record_key(r) not in protected_keys]
    destructive = FAULT_TYPES[:3]
    needed = per_type * len(destructive)
    if needed > len(removable):
        raise ValueError(
            f"need {needed} lines to corrupt, only {len(removable)} are free of returns"
        )
    chosen = rng.sample(removable, needed)
    plan: dict[int, str] = {}
    for n, fault_type in enumerate(destructive):
        for index in chosen[n * per_type : (n + 1) * per_type]:
            plan[index] = fault_type
    free = [i for i in range(len(rows)) if i not in plan]
    duplicated = set(rng.sample(free, per_type))

    out: list[Row] = []
    manifest: list[dict[str, Any]] = []
    for index, original in enumerate(rows):
        row = dict(original)
        fault = plan.get(index)
        detail = ""
        if fault == "null_key":
            row["customer_id"] = ""
            detail = "customer_id blanked"
        elif fault == "negative_value":
            if rng.random() < 0.5:
                row["quantity"] = str(-abs(int(row["quantity"])))
                detail = "quantity negated"
            else:
                row["unit_price"] = str(-abs(float(row["unit_price"])))
                detail = "unit_price negated"
        elif fault == "bad_timestamp":
            row["timestamp"] = rng.choice(BAD_TIMESTAMPS)
            detail = f"timestamp set to {row['timestamp']!r}"
        out.append(row)
        if fault:
            manifest.append(
                {
                    "fault_type": fault,
                    "source_table": SOURCE_TABLE,
                    "record_key": record_key(original),
                    "detail": detail,
                }
            )
        if index in duplicated:
            out.append(dict(original))
            manifest.append(
                {
                    "fault_type": "duplicate_row",
                    "source_table": SOURCE_TABLE,
                    "record_key": record_key(original),
                    "detail": "exact copy added after the original",
                }
            )
    return out, manifest


def _read_rows(path: Path) -> list[Row]:
    with open(path, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _returned_keys(path: Path) -> frozenset[str]:
    if not path.exists():
        return frozenset()
    return frozenset(record_key(r) for r in _read_rows(path))


def write_faulty_orders(rate: float = 0.02, seed: int = 11) -> dict[str, int]:
    """Rewrite ``orders_batch.csv`` with faults and write the manifest."""
    if MANIFEST_PATH.exists():
        raise SystemExit(
            f"{MANIFEST_PATH.name} already exists: faults are already in the file. "
            "Run `python -m src.utils.seed_data` to get clean data first."
        )
    rows = _read_rows(OUTPUT_PATH)
    faulty, manifest = inject_faults(rows, rate, seed, _returned_keys(RETURNS_PATH))

    with open(OUTPUT_PATH, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=ORDER_COLUMNS)
        writer.writeheader()
        writer.writerows(faulty)
    MANIFEST_PATH.write_text(
        json.dumps(
            {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "seed": seed,
                "rate": rate,
                "source_file": OUTPUT_PATH.name,
                "rows_before": len(rows),
                "rows_after": len(faulty),
                "faults": manifest,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    counts = {fault: 0 for fault in FAULT_TYPES}
    for entry in manifest:
        counts[entry["fault_type"]] += 1
    print(
        f"Injected {len(manifest)} faults into {OUTPUT_PATH.name} "
        f"({len(rows)} -> {len(faulty)} rows): {counts}"
    )
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--rate", type=float, default=0.02, help="share of rows faulted"
    )
    parser.add_argument("--seed", type=int, default=11)
    args = parser.parse_args()
    write_faulty_orders(args.rate, args.seed)
