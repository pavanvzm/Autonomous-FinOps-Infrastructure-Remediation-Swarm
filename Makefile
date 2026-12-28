.PHONY: install test run-web run-worker run-consumer

VENV ?= .venv
PYTHON := $(VENV)/bin/python
PIP := $(VENV)/bin/pip

install:
	python3 -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -e ".[dev]"

test:
	$(PYTHON) -m pytest tests/ --ignore=tests/test_remediation_workflow.py --ignore=tests/test_terraform_rollback.py -q

run-web:
	$(VENV)/bin/finops-web

run-worker:
	$(VENV)/bin/finops-worker

run-consumer:
	$(VENV)/bin/finops-consumer
