.PHONY: install test lint format ci data run-local compare wheel

install:
	pip install -e ".[dev]"

test:
	pytest -q

ci: lint test

lint:
	ruff check src tests scripts notebooks
	ruff format --check src tests scripts data notebooks

format:
	ruff format src tests scripts data notebooks

data:
	python data/generate_sample_data.py --rows 50000 --out data/sample

run-local:
	PYTHONPATH=src python scripts/run_local_pipeline.py

compare:
	PYTHONPATH=src python scripts/compare_rules_and_model.py

wheel:
	python -m build --wheel
