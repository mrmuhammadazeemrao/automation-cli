VENV ?= .venv
BIN  := $(VENV)/bin

# Pick an interpreter that actually satisfies requires-python (>=3.11): try the
# versioned names first (pyenv/homebrew expose these), then bare python3 only if
# it is new enough. Override with `make setup PYTHON=/path/to/python`.
PYTHON ?= $(shell for p in python3.13 python3.12 python3.11 python3; do \
	command -v $$p >/dev/null 2>&1 && \
	$$p -c 'import sys; sys.exit(0 if sys.version_info[:2] >= (3, 11) else 1)' 2>/dev/null && \
	{ command -v $$p; break; }; \
	done)

.PHONY: setup service demo chaos test lint clean

setup:            ## create venv and install (needs Python 3.11+)
	@if [ -z "$(PYTHON)" ]; then \
	  echo "error: no Python 3.11+ interpreter found (looked for python3.13/3.12/3.11/python3)."; \
	  echo "       install Python 3.11+ or run: make setup PYTHON=/path/to/python3.12"; \
	  exit 1; \
	fi
	@echo "using $(PYTHON) ($$($(PYTHON) --version))"
	$(PYTHON) -m venv $(VENV)
	$(BIN)/python -m pip install --quiet --upgrade pip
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
