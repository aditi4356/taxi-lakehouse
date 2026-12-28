PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest
RUFF ?= .venv/bin/ruff
MONTHS ?= 2024-01 2024-11 2024-12 2025-01

.PHONY: download explore bronze silver gold pipeline test lint clean

download:
	$(PYTHON) scripts/download_data.py --months $(MONTHS)

explore:
	$(PYTHON) scripts/explore_raw.py --months $(MONTHS)

bronze:
	$(PYTHON) -m taxi_lakehouse.bronze --months $(MONTHS)

silver:
	$(PYTHON) -m taxi_lakehouse.silver --months $(MONTHS)

gold:
	$(PYTHON) -m taxi_lakehouse.gold --action build

pipeline: bronze silver gold

test:
	$(PYTEST) -v

lint:
	$(RUFF) check src scripts dags tests

clean:
	rm -rf warehouse/ dbt/target/ dbt/logs/
