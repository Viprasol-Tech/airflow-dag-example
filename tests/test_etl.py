"""Part of Airflow DAG Example by Viprasol Tech Private Limited (https://viprasol.com).

Offline unit tests for the pure ETL callables. No Airflow required.
"""

from __future__ import annotations

import pytest

from airflow_dag_example.etl import (
    Record,
    extract_records,
    load_records,
    summarize,
    transform_records,
)


def test_extract_records_keeps_valid_rows() -> None:
    rows = [
        {"id": 1, "name": "alice", "amount": "10.5"},
        {"id": 2, "name": "bob", "amount": 3},
    ]
    records = extract_records(rows)
    assert records == [
        Record(id=1, name="alice", amount=10.5),
        Record(id=2, name="bob", amount=3.0),
    ]


def test_extract_records_skips_missing_keys() -> None:
    rows = [{"id": 1, "name": "alice"}, {"id": 2, "amount": 5}]
    assert extract_records(rows) == []


def test_extract_records_skips_unparseable_and_blank_name() -> None:
    rows = [
        {"id": "x", "name": "alice", "amount": 1},
        {"id": 1, "name": "   ", "amount": 1},
    ]
    assert extract_records(rows) == []


def test_extract_records_skips_non_finite_amounts() -> None:
    rows = [
        {"id": 1, "name": "alice", "amount": "150"},
        {"id": 2, "name": "bob", "amount": "NaN"},
        {"id": 3, "name": "carol", "amount": "inf"},
        {"id": 4, "name": "dave", "amount": float("-inf")},
    ]
    assert extract_records(rows) == [Record(id=1, name="alice", amount=150.0)]


def test_transform_applies_tax_and_titles_name() -> None:
    out = transform_records([Record(1, "alice", 100.0)], tax_rate=0.18)
    assert out == [Record(1, "Alice", 118.0)]


def test_transform_drops_non_positive_by_default() -> None:
    out = transform_records([Record(1, "a", 0.0), Record(2, "b", -3.0)])
    assert out == []


def test_transform_can_keep_non_positive() -> None:
    out = transform_records([Record(1, "a", -3.0)], drop_negative=False)
    assert out == [Record(1, "A", -3.0)]


def test_transform_does_not_mutate_input() -> None:
    src = [Record(1, "alice", 10.0)]
    transform_records(src, tax_rate=0.5)
    assert src == [Record(1, "alice", 10.0)]


def test_transform_rejects_negative_tax() -> None:
    with pytest.raises(ValueError):
        transform_records([], tax_rate=-0.1)


def test_load_records_appends_to_sink() -> None:
    sink: list[Record] = []
    loaded = load_records([Record(1, "a", 1.0), Record(2, "b", 2.0)], sink)
    assert loaded == 2
    assert len(sink) == 2


def test_summarize_computes_aggregates() -> None:
    stats = summarize([Record(1, "a", 10.0), Record(2, "b", 20.0)])
    assert stats == {"count": 2.0, "total": 30.0, "average": 15.0}


def test_summarize_empty_is_safe() -> None:
    assert summarize([]) == {"count": 0.0, "total": 0.0, "average": 0.0}


def test_end_to_end_pipeline() -> None:
    rows = [
        {"id": 1, "name": "alice", "amount": 120.0},
        {"id": 2, "name": "bob", "amount": -5.0},
        {"id": 3, "name": "carol", "amount": 80.0},
    ]
    sink: list[Record] = []
    load_records(transform_records(extract_records(rows), tax_rate=0.0), sink)
    stats = summarize(sink)
    assert stats["count"] == 2.0
    assert stats["total"] == 200.0
