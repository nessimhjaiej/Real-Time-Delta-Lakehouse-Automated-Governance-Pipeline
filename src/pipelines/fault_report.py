"""Fault report: which injected faults the pipeline caught, and which it missed.

    python -m src.pipelines.fault_report

Compares the manifest written by ``fault_generator`` (what was injected) with the
dead-letter table (what Silver routed away). For every fault type it shows how
many were injected, routed with the right reason, missed (still in the data),
and how many rejects were *not* injected (natural bad data, or a wrong reason).
Exits non-zero if anything was missed or unexpected.
"""

from __future__ import annotations

import json
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from config import lake
from src.utils.fault_generator import FAULT_TYPES, MANIFEST_PATH

REPORT_PATH = Path(__file__).resolve().parents[2] / "reports" / "fault_report.json"


@dataclass
class FaultReport:
    injected: Counter[str] = field(default_factory=Counter)
    caught: Counter[str] = field(default_factory=Counter)
    missed: list[tuple[str, str]] = field(default_factory=list)
    unexpected: list[tuple[str, str]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.missed and not self.unexpected


def compare(
    manifest: list[dict[str, Any]], rejects: list[tuple[str, str]]
) -> FaultReport:
    """Match injected faults to rejects on ``(record_key, reason)``.

    ``rejects`` are ``(record_key, reason)`` pairs from the dead-letter table.
    Two identical faults on the same key need two identical rejects.
    """
    injected = Counter((m["record_key"], m["fault_type"]) for m in manifest)
    routed = Counter(rejects)
    report = FaultReport()
    for (key, fault), count in injected.items():
        report.injected[fault] += count
        matched = min(count, routed[(key, fault)])
        report.caught[fault] += matched
        report.missed += [(key, fault)] * (count - matched)
    for (key, reason), count in routed.items():
        extra = count - min(count, injected[(key, reason)])
        report.unexpected += [(key, reason)] * extra
    return report


def read_rejects(source_table: str) -> list[tuple[str, str]]:
    """``(record_key, reason)`` of this source's rows in the dead-letter table."""
    conn = duckdb.connect()
    lake.configure_duckdb(conn)
    path = f"{lake.lake_root('s3')}/dead_letter/rejects"
    rows = conn.execute(
        f"SELECT record_key, reason FROM delta_scan('{path}') WHERE source_table = ?",
        [source_table],
    ).fetchall()
    conn.close()
    return [(str(k), str(r)) for k, r in rows]


def format_report(report: FaultReport) -> str:
    lines = [f"{'fault type':<16}{'injected':>9}{'caught':>8}{'missed':>8}"]
    for fault in FAULT_TYPES:
        missed = report.injected[fault] - report.caught[fault]
        lines.append(
            f"{fault:<16}{report.injected[fault]:>9}{report.caught[fault]:>8}{missed:>8}"
        )
    total_in = sum(report.injected.values())
    total_caught = sum(report.caught.values())
    lines.append(f"{'total':<16}{total_in:>9}{total_caught:>8}{len(report.missed):>8}")
    lines.append(f"rejects that were not injected: {len(report.unexpected)}")
    for key, reason in report.unexpected[:10]:
        lines.append(f"  unexpected: {reason} {key}")
    for key, fault in report.missed[:10]:
        lines.append(f"  missed: {fault} {key}")
    lines.append("RESULT: " + ("every fault caught" if report.ok else "MISMATCH"))
    return "\n".join(lines)


def run_fault_report() -> FaultReport:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    entries = manifest["faults"]
    source = entries[0]["source_table"] if entries else "orders_batch"
    report = compare(entries, read_rejects(source))
    print(format_report(report))
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        json.dumps(
            {
                "injected": dict(report.injected),
                "caught": dict(report.caught),
                "missed": report.missed,
                "unexpected": report.unexpected,
                "ok": report.ok,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return report


if __name__ == "__main__":
    sys.exit(0 if run_fault_report().ok else 1)
