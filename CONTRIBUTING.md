# Contributing

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
make install
```

## Before you commit

```bash
make test   # pytest, runs against a local Spark session
make lint   # ruff
```

Or install the pre-commit hooks once and let them run on every commit:

```bash
pre-commit install
```

## Local smoke test

`make run-local` generates synthetic data (if needed) and runs the full bronze-to-gold flow in
memory. Use it to sanity-check pipeline changes without a Databricks workspace.

## Style

- Python 3.10+, type hints on public functions.
- Keep business thresholds in `src/fraud_pipeline/config.py`, not inline.
- Tests use the shared `spark` fixture in `tests/conftest.py`.
