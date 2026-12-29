PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
RUFF ?= $(if $(wildcard .venv/bin/ruff),.venv/bin/ruff,ruff)

.PHONY: sync up-nats down-nats test lint discover run-bot run-gmail gmail-dry-run run-jobs jobs-dry-run test-dispatch

sync:
	uv sync --extra dev

up-nats:
	docker compose up -d

down-nats:
	docker compose down

test:
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -v

lint:
	$(RUFF) check src tests

discover:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.bridge.bot --discover

run-bot:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.bridge.bot

run-gmail:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.email.worker

gmail-dry-run:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.email.worker --once --dry-run

run-jobs:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.jobs.pipeline --once

jobs-dry-run:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.jobs.pipeline --once --dry-run

test-dispatch:
	PYTHONPATH=src $(PYTHON) -m job_autopilot.dispatch.dispatcher --test-self
