"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Reusable, pure-Python callables and helpers powering the example Airflow DAGs.

Everything exported here is framework-free: the functions can be unit-tested and
reused without importing Apache Airflow at all. The DAGs in ``/dags`` simply wire
these callables into Airflow operators.
"""

from __future__ import annotations

from airflow_dag_example.branch import (
    Threshold,
    decide_branch,
    file_is_ready,
)
from airflow_dag_example.etl import (
    Record,
    extract_records,
    load_records,
    summarize,
    transform_records,
)

__all__ = [
    "Record",
    "Threshold",
    "decide_branch",
    "extract_records",
    "file_is_ready",
    "load_records",
    "summarize",
    "transform_records",
]

__version__ = "0.1.0"
