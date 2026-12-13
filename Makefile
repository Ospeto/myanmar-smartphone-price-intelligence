.PHONY: demo test replay gold clean

PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest

demo:
	@PYTHONPATH=src $(PYTHON) -m warehouse.cli demo

replay:
	@PYTHONPATH=src $(PYTHON) -m warehouse.cli replay

gold:
	@PYTHONPATH=src $(PYTHON) -m warehouse.cli gold

test:
	@PYTHONPATH=src $(PYTEST) -v

clean:
	@rm -rf data/demo data/bronze data/silver data/gold
