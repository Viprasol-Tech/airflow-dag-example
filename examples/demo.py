"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Runnable demo of the pure ETL + branch callables — no Airflow needed.

    python examples/demo.py
"""

from __future__ import annotations

from airflow_dag_example import (
    Record,
    decide_branch,
    extract_records,
    load_records,
    summarize,
    transform_records,
)


def main() -> None:
    raw = [
        {"id": 1, "name": "alice", "amount": 120.0},
        {"id": 2, "name": "bob", "amount": -5.0},
        {"id": 3, "name": "carol", "amount": 80.0},
    ]
    records = extract_records(raw)
    transformed = transform_records(records, tax_rate=0.18)
    sink: list[Record] = []
    load_records(transformed, sink)
    stats = summarize(sink)

    print("Loaded records:")
    for r in sink:
        print(f"  {r.id}: {r.name} -> {r.amount}")
    print(f"Summary: {stats}")
    print(f"Branch decision for total={stats['total']}: {decide_branch(stats['total'])}")


if __name__ == "__main__":
    main()
