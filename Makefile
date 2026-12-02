.PHONY: install test lint data

install:
	pip install -e ".[dev]"

test:
	pytest -q

lint:
	ruff check src tests

data:
	python data/generate_sample_data.py --rows 50000 --out data/sample
