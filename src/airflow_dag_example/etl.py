"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Pure-Python ETL callables: extract, transform, load and summarize.

These functions contain the real business logic exercised by the ETL example DAG.
They take and return plain Python objects, never touch Airflow, and are fully
unit-testable offline.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Record:
    """A single normalized data record flowing through the pipeline."""

    id: int
    name: str
    amount: float


def extract_records(raw_rows: Iterable[dict[str, object]]) -> list[Record]:
    """Extract well-formed :class:`Record` objects from raw input rows.

    Rows missing the required keys, with an unparseable ``id``/``amount``, or with a
    non-finite (``NaN``/``inf``) ``amount`` are skipped rather than raising — mirroring
    a resilient extract task.

    Args:
        raw_rows: An iterable of dict-shaped rows (e.g. parsed from JSON/CSV).

    Returns:
        A list of validated records, in input order.
    """
    records: list[Record] = []
    for row in raw_rows:
        if not {"id", "name", "amount"} <= row.keys():
            continue
        try:
            record = Record(
                id=int(str(row["id"])),
                name=str(row["name"]).strip(),
                amount=float(str(row["amount"])),
            )
        except (TypeError, ValueError):
            continue
        if not record.name or not math.isfinite(record.amount):
            continue
        records.append(record)
    return records


def transform_records(
    records: Iterable[Record],
    *,
    tax_rate: float = 0.0,
    drop_negative: bool = True,
) -> list[Record]:
    """Apply tax and optionally drop non-positive amounts.

    Args:
        records: Records to transform.
        tax_rate: Fractional tax applied to each amount (e.g. ``0.18`` for 18%).
        drop_negative: When ``True``, records with amount <= 0 are removed.

    Returns:
        A new list of transformed records (input is never mutated).

    Raises:
        ValueError: If ``tax_rate`` is negative.
    """
    if tax_rate < 0:
        raise ValueError("tax_rate must be non-negative")
    out: list[Record] = []
    for record in records:
        if drop_negative and record.amount <= 0:
            continue
        taxed = round(record.amount * (1.0 + tax_rate), 2)
        out.append(Record(id=record.id, name=record.name.title(), amount=taxed))
    return out


def load_records(records: Iterable[Record], sink: list[Record]) -> int:
    """Load records into an in-memory ``sink`` (stand-in for a database).

    Args:
        records: Records to append.
        sink: A mutable list acting as the destination store.

    Returns:
        The number of records loaded.
    """
    count = 0
    for record in records:
        sink.append(record)
        count += 1
    return count


def summarize(records: Iterable[Record]) -> dict[str, float]:
    """Compute aggregate statistics over a collection of records.

    Args:
        records: Records to summarize.

    Returns:
        A dict with ``count``, ``total`` and ``average`` keys. An empty input
        yields zeros (and an average of ``0.0`` rather than dividing by zero).
    """
    materialized = list(records)
    count = len(materialized)
    total = round(sum(r.amount for r in materialized), 2)
    average = round(total / count, 2) if count else 0.0
    return {"count": float(count), "total": total, "average": average}
