"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Example DAG using a ``TaskGroup`` to organize parallel transform stages.

Each group member reuses the pure callables from
:mod:`airflow_dag_example.etl`, demonstrating clean DAG organization.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from airflow_dag_example.etl import Record, summarize, transform_records

_RECORDS = [
    Record(id=1, name="alice", amount=120.0),
    Record(id=2, name="bob", amount=80.0),
]


def _transform_stage(rate: float, **_: Any) -> dict[str, float]:
    return summarize(transform_records(_RECORDS, tax_rate=rate))


with DAG(
    dag_id="task_group_example",
    description="Organize parallel transform stages with a TaskGroup.",
    schedule=None,
    start_date=dt.datetime(2025, 1, 1),
    catchup=False,
    tags=["viprasol", "example", "taskgroup"],
) as dag:
    start = EmptyOperator(task_id="start")
    finish = EmptyOperator(task_id="finish")

    with TaskGroup(group_id="transforms") as transforms:
        for label, rate in (("standard", 0.18), ("reduced", 0.05)):
            PythonOperator(
                task_id=f"transform_{label}",
                python_callable=_transform_stage,
                op_kwargs={"rate": rate},
            )

    start >> transforms >> finish
