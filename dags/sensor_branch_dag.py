"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Example sensor + branch DAG.

A ``PythonSensor`` waits for a metric to be available, then a
``BranchPythonOperator`` routes to a low/high handler using the pure
:func:`airflow_dag_example.branch.decide_branch` decider.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.sensors.python import PythonSensor

from airflow_dag_example.branch import Threshold, decide_branch

_THRESHOLD = Threshold(low_task="handle_low", high_task="handle_high", boundary=100.0)
_METRIC = 150.0


def _metric_available() -> bool:
    return _METRIC is not None


def _choose(**_: Any) -> str:
    return decide_branch(_METRIC, _THRESHOLD)


with DAG(
    dag_id="sensor_branch_example",
    description="Wait for a metric, then branch on its value.",
    schedule=None,
    start_date=dt.datetime(2025, 1, 1),
    catchup=False,
    tags=["viprasol", "example", "branch", "sensor"],
) as dag:
    wait = PythonSensor(
        task_id="wait_for_metric",
        python_callable=_metric_available,
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )
    branch = BranchPythonOperator(task_id="branch", python_callable=_choose)
    handle_low = EmptyOperator(task_id="handle_low")
    handle_high = EmptyOperator(task_id="handle_high")
    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")

    wait >> branch >> [handle_low, handle_high] >> done
