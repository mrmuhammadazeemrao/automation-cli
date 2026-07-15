VENV ?= .venv
BIN  := $(VENV)/bin

.PHONY: setup service demo chaos test lint clean

setup:            ## create venv and install (Python 3.11+)
	python3 -m venv $(VENV)
	$(BIN)/pip install -e ".[dev]"

service:          ## run the unreliable service in the foreground (seeded)
	$(BIN)/flaky-service --seed 42

demo:             ## the story: chaos -> crash -> resume -> restart -> PROOF
	DEMO_BIN=$(BIN) bash scripts/demo.sh

chaos:            ## soak: 200 jobs at ~60% fault rate + ledger proof
	DEMO_BIN=$(BIN) bash scripts/chaos.sh

test:             ## full suite (161 tests, under a minute)
	$(BIN)/pytest

lint:
	$(BIN)/ruff check src tests

clean:
	rm -f demo.db* chaos.db* automation.db* demo-ledger.json *.log
