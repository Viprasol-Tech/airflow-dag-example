# Contributing

Thanks for your interest in improving **Airflow DAG Example** by
[Viprasol Tech](https://viprasol.com)!

## Development setup

```bash
python -m pip install -e ".[dev]"
```

## Before you open a PR

Please make sure the full local gate passes:

```bash
python -m ruff check .
python -m ruff format --check .
python -m mypy src
python -m pytest
```

- The **core test suite must stay fully offline** — it cannot require a running
  Airflow scheduler or database. DAG-integrity tests must remain guarded with
  `pytest.importorskip("airflow")`.
- Keep Airflow an **optional** dependency (the `[airflow]` extra). Pure logic
  belongs in `src/airflow_dag_example/`.
- Add or update tests for any behavior change.

## Commit & PR guidelines

- Use clear, descriptive commit messages.
- Reference any related issues.
- Keep PRs focused and small where possible.

## Code of Conduct

By participating you agree to abide by our
[Code of Conduct](CODE_OF_CONDUCT.md).
