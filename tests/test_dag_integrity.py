"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

DAG-integrity tests. These are SKIPPED entirely when Apache Airflow is not
installed, so the offline suite stays green without a scheduler or DB.
"""

from __future__ import annotations

from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

_DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(_DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_expected_dags_present(dagbag: DagBag) -> None:
    expected = {
        "etl_pipeline_example",
        "sensor_branch_example",
        "task_group_example",
    }
    assert expected <= set(dagbag.dag_ids)
