"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Example ETL DAG: extract -> transform -> load -> summarize.

The heavy lifting lives in :mod:`airflow_dag_example.etl` (pure, tested callables);
this module only wires them into Airflow tasks.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow_dag_example.etl import (
    extract_records,
    load_records,
    summarize,
    transform_records,
)

_RAW_ROWS: list[dict[str, object]] = [
    {"id": 1, "name": "alice", "amount": 120.0},
    {"id": 2, "name": "bob", "amount": -5.0},
    {"id": 3, "name": "carol", "amount": 80.0},
]

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "viprasol",
    "retries": 1,
    "retry_delay": dt.timedelta(minutes=5),
}


def _extract(**_: Any) -> list[dict[str, Any]]:
    return [r.__dict__ for r in extract_records(_RAW_ROWS)]


def _transform(**context: Any) -> list[dict[str, Any]]:
    from airflow_dag_example.etl import Record

    rows = context["ti"].xcom_pull(task_ids="extract")
    records = [Record(**r) for r in rows]
    return [r.__dict__ for r in transform_records(records, tax_rate=0.18)]


def _load_and_summarize(**context: Any) -> dict[str, float]:
    from airflow_dag_example.etl import Record

    rows = context["ti"].xcom_pull(task_ids="transform")
    records = [Record(**r) for r in rows]
    sink: list[Record] = []
    load_records(records, sink)
    return summarize(sink)


with DAG(
    dag_id="etl_pipeline_example",
    description="Extract, transform, load and summarize sample records.",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=dt.datetime(2025, 1, 1),
    catchup=False,
    tags=["viprasol", "example", "etl"],
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=_extract)
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    load = PythonOperator(task_id="load", python_callable=_load_and_summarize)

    extract >> transform >> load
