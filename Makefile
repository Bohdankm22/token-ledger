.PHONY: dev-api dev-console test chaos bench lint docker-up docker-down

PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest
RUFF ?= .venv/bin/ruff
UVICORN ?= .venv/bin/uvicorn

dev-api:
	PYTHONPATH=services/ledger/src:sdk/python/src $(UVICORN) token_ledger.api:app --reload --port 8000

dev-console:
	cd apps/console && npm run dev

test:
	PYTHONPATH=services/ledger/src:sdk/python/src $(PYTEST) services/ledger/tests -v

chaos:
	PYTHONPATH=services/ledger/src:sdk/python/src $(PYTEST) services/ledger/tests/test_chaos_concurrency.py -v -s

bench:
	PYTHONPATH=services/ledger/src:sdk/python/src $(PYTHON) services/ledger/benchmarks/bench_ingestion.py

lint:
	$(RUFF) check --config services/ledger/pyproject.toml services/ledger/src services/ledger/tests services/ledger/benchmarks sdk/python/src

docker-up:
	docker compose up --build

docker-down:
	docker compose down -v
