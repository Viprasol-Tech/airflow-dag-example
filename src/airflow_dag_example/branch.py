"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Pure-Python decision helpers for the sensor + branch example DAG.

``decide_branch`` returns the *task id* a BranchPythonOperator should follow, and
``file_is_ready`` is the poke predicate a sensor would call. Both are framework
free and unit-testable offline.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class Threshold:
    """Branch thresholds mapping a numeric value to a downstream task id."""

    low_task: str = "handle_low"
    high_task: str = "handle_high"
    boundary: float = 100.0


def decide_branch(value: float, threshold: Threshold | None = None) -> str:
    """Decide which downstream task id to follow based on ``value``.

    Args:
        value: The metric driving the branch (e.g. a row count or total).
        threshold: Boundary and task-id configuration; defaults are used if omitted.

    Returns:
        ``threshold.high_task`` when ``value >= boundary``, else ``threshold.low_task``.
    """
    threshold = threshold or Threshold()
    return threshold.high_task if value >= threshold.boundary else threshold.low_task


def file_is_ready(path: str | Path, *, min_size: int = 1) -> bool:
    """Return whether a file exists and meets a minimum byte size.

    This is the kind of predicate a ``PythonSensor`` would poke on.

    Args:
        path: Filesystem path to check.
        min_size: Minimum size in bytes for the file to be considered ready.

    Returns:
        ``True`` if the path is an existing file of at least ``min_size`` bytes.

    Raises:
        ValueError: If ``min_size`` is negative.
    """
    if min_size < 0:
        raise ValueError("min_size must be non-negative")
    p = Path(path)
    return p.is_file() and p.stat().st_size >= min_size
