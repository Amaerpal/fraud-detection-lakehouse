.PHONY: install test lint data run-local wheel

install:
	pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check src tests scripts notebooks

data:
	python data/generate_sample_data.py --rows 50000 --out data/sample

run-local:
	PYTHONPATH=src python scripts/run_local_pipeline.py

wheel:
	python -m build --wheel
