<p align="center"><img src="docs/assets/logo.png" width="120"></p>

# Airflow DAG Example

> Production-style Apache Airflow DAGs built on top of reusable, fully-tested pure-Python callables.

*Built and maintained by [Viprasol Tech](https://viprasol.com) — Fintech Experts. Full-Stack Builders.*

![CI](https://img.shields.io/github/actions/workflow/status/Viprasol-Tech/airflow-dag-example/ci.yml?style=flat-square)
![License: MIT](https://img.shields.io/badge/license-MIT-green?style=flat-square)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue?style=flat-square)
![Ruff](https://img.shields.io/badge/lint-ruff-261230?style=flat-square)
![Telegram](https://img.shields.io/badge/Telegram-viprasol__help-26A5E4?style=flat-square)
![Stars](https://img.shields.io/github/stars/Viprasol-Tech/airflow-dag-example?style=flat-square)

A clean, copy-pasteable reference for writing **maintainable, testable** Apache Airflow pipelines. The interesting logic lives in a typed `src/` package of pure callables — the DAGs are thin wiring on top, so your unit tests never need a scheduler or a database.

## ✨ Features

- 🧩 **Three real DAG patterns** — ETL pipeline, sensor + branch, and task groups.
- 🧪 **Offline-first tests** — core suite runs green with **no** Airflow installed.
- 🪶 **Airflow is optional** — it lives in an `[airflow]` extra, never a hard dependency.
- 🔁 **Reusable callables** — extract / transform / load / summarize / branch decider.
- 🧮 **DagBag integrity check** — asserts zero import errors *only* when Airflow is present.
- 🧷 **Strict typing** — `mypy --strict` clean, ships `py.typed`.
- ⚡ **Ruff-formatted & linted** — one fast tool for style and lint.
- 📦 **Hatchling packaging** — single-source `pyproject.toml`.
- 🚀 **CI matrix** — Ubuntu / macOS / Windows × Python 3.11–3.13.
- 🐳 **Dockerfile** included for reproducible runs.
- 📝 **Runnable demo** — `python examples/demo.py`, no Airflow required.
- 🔒 **No secrets, no surprises** — sane `.gitignore`, `.env.example`, security policy.

## 🚀 Quickstart

```bash
git clone https://github.com/Viprasol-Tech/airflow-dag-example.git
cd airflow-dag-example
python -m pip install -e ".[dev]"
python -m pytest          # core suite runs fully offline
python examples/demo.py   # see the callables in action
```

Want the DAGs to actually load in Airflow? Install the optional extra:

```bash
python -m pip install -e ".[airflow]"
```

## 🧑‍💻 Usage example

```python
from airflow_dag_example import (
    extract_records, transform_records, load_records, summarize, decide_branch,
)

raw = [{"id": 1, "name": "alice", "amount": 120.0}]
records = transform_records(extract_records(raw), tax_rate=0.18)
sink: list = []
load_records(records, sink)

stats = summarize(sink)
print(stats)                        # {'count': 1.0, 'total': 141.6, 'average': 141.6}
print(decide_branch(stats["total"]))  # 'handle_high'
```

## 🗺️ Roadmap

- [x] ETL, sensor+branch, and task-group example DAGs
- [x] Offline-first test suite with optional Airflow extra
- [x] CI matrix across 3 OSes and 3 Python versions
- [ ] Dynamic task mapping example
- [ ] Datasets / data-aware scheduling example
- [ ] TaskFlow API (`@task`) variant of the ETL DAG

## 🤝 Contributing

Contributions are welcome! Please read [CONTRIBUTING.md](CONTRIBUTING.md) and our
[Code of Conduct](CODE_OF_CONDUCT.md) before opening a PR.

## 📬 Contact — Viprasol Tech Private Limited

- 🌐 Website: [viprasol.com](https://viprasol.com)
- ✉️ Email: [support@viprasol.com](mailto:support@viprasol.com)
- 💬 Telegram: [t.me/viprasol_help](https://t.me/viprasol_help) · 📱 WhatsApp: +91 96336 52112
- 🐙 GitHub: [@Viprasol-Tech](https://github.com/Viprasol-Tech) · 💼 [LinkedIn](https://www.linkedin.com/in/viprasol/) · 𝕏 [@viprasol](https://twitter.com/viprasol)

> *Viprasol Tech — fintech software, algorithmic trading systems, MT4/MT5 bots, AI voice agents, and B2B SaaS. Need a custom build? [Get in touch](mailto:support@viprasol.com).*

## 📄 License

Released under the [MIT License](LICENSE) © 2025 Viprasol Tech Private Limited.
