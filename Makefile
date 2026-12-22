.PHONY: up-nats down-nats test lint discover run-bot

up-nats:
	docker compose up -d

down-nats:
	docker compose down

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -v

lint:
	ruff check src tests

discover:
	PYTHONPATH=src python3 -m job_autopilot.bridge.bot --discover

run-bot:
	PYTHONPATH=src python3 -m job_autopilot.bridge.bot
