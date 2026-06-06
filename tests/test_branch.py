"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Offline unit tests for the pure branch / sensor decider callables.
"""

from __future__ import annotations

import pytest

from airflow_dag_example.branch import Threshold, decide_branch, file_is_ready


def test_decide_branch_high() -> None:
    assert decide_branch(150.0) == "handle_high"


def test_decide_branch_low() -> None:
    assert decide_branch(50.0) == "handle_low"


def test_decide_branch_boundary_is_high() -> None:
    assert decide_branch(100.0) == "handle_high"


def test_decide_branch_custom_threshold() -> None:
    t = Threshold(low_task="small", high_task="big", boundary=10.0)
    assert decide_branch(9.9, t) == "small"
    assert decide_branch(10.0, t) == "big"


def test_file_is_ready_true(tmp_path) -> None:  # type: ignore[no-untyped-def]
    f = tmp_path / "data.txt"
    f.write_text("payload")
    assert file_is_ready(f) is True


def test_file_is_ready_missing(tmp_path) -> None:  # type: ignore[no-untyped-def]
    assert file_is_ready(tmp_path / "nope.txt") is False


def test_file_is_ready_too_small(tmp_path) -> None:  # type: ignore[no-untyped-def]
    f = tmp_path / "tiny.txt"
    f.write_text("ab")
    assert file_is_ready(f, min_size=10) is False


def test_file_is_ready_rejects_negative_min_size() -> None:
    with pytest.raises(ValueError):
        file_is_ready("x", min_size=-1)
