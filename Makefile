SHELL := /usr/bin/env bash
COMPOSE := docker compose -p vin-day28 --env-file .env --env-file .llm.env
PYTHON := $(shell command -v python3.12 || command -v python3)

.PHONY: init-env models up stop down status verify test

init-env:
	@$(PYTHON) scripts/init_env.py
	@if [ ! -f .llm.env ]; then \
		echo "ERROR: .llm.env not found. Create .llm.env (chmod 600) with LLM_MODEL and LLM_API_KEY."; \
		exit 1; \
	fi
	@chmod 600 .llm.env

models:
	@if [ -f models/paraphrase-multilingual-MiniLM-L12-v2/config.json ]; then \
		echo "Models already downloaded in ./models"; \
	elif command -v uv >/dev/null 2>&1; then \
		uv run --with huggingface_hub python3 scripts/download_models.py; \
	else \
		$(PYTHON) scripts/download_models.py; \
	fi

up: init-env models
	@$(PYTHON) scripts/generate_data.py --seed 282026 --out data
	$(COMPOSE) up -d --build
	@$(PYTHON) scripts/wait_up.py

stop:
	$(COMPOSE) stop

down:
	$(COMPOSE) down -v

status:
	$(COMPOSE) ps

verify:
	@if command -v uv >/dev/null 2>&1; then \
		uv run --with httpx --with PyJWT python3 scripts/verify_checkpoints.py; \
	else \
		$(PYTHON) scripts/verify_checkpoints.py; \
	fi

test:
	@if command -v uv >/dev/null 2>&1; then \
		uv run --with httpx --with PyJWT python3 tests/run_acceptance.py; \
	else \
		$(PYTHON) tests/run_acceptance.py; \
	fi
