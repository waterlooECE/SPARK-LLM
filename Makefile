.DEFAULT_GOAL := help

ENV_FILE ?= .env
CAMPAIGN ?= principal
STAGE ?= length-scaling
SPEC ?=
CAMPAIGN_DIR ?=
OUTPUT ?=
REQUIREMENTS ?=

.PHONY: help init setup lint test quality
.PHONY: connect deploy remote-setup status smoke freeze run collect verify
.PHONY: charts reproduce-charts report

help:
	@printf '%s\n' \
	  'One-time setup:  make init, edit .env, make setup' \
	  'Server tools:    make connect | deploy | remote-setup | status | smoke' \
	  'Run a stage:     make run STAGE=length-scaling|partition-control|batching' \
	  'Natural check:   make run CAMPAIGN=natural' \
	  'Save results:    make collect, then make verify' \
	  'Local analysis:  make charts [CAMPAIGN=natural] | reproduce-charts | report' \
	  'Local tests:     make test' \
	  'Code checks:     make lint' \
	  'Offline quality: make quality CAMPAIGN_DIR=/local/campaign OUTPUT=/new/output' \
	  'Acceptance:      add REQUIREMENTS=/local/required-pairs.json to make quality' \
	  'New study only:  make freeze SPEC=/absolute/server/path/to/spec.toml' \
	  'Full sequence:   docs/guides/reproducing-experiments.md'

init:
	@test -e "$(ENV_FILE)" || cp .env.example "$(ENV_FILE)"
	@printf 'Settings: %s\n' "$(ENV_FILE)"

setup:
	uv sync --frozen --extra data --extra evaluation --extra analysis --group lint

lint:
	.venv/bin/ruff check src scripts tests

test:
	.venv/bin/python -m unittest discover -s tests/unit -v

quality:
	@test -n "$(CAMPAIGN_DIR)" && test -n "$(OUTPUT)" || { \
	  printf '%s\n' 'Set CAMPAIGN_DIR and OUTPUT for offline quality checks.' >&2; \
	  exit 1; \
	}
	.venv/bin/python scripts/validate_summaries.py \
	  --campaign "$(CAMPAIGN_DIR)" --output "$(OUTPUT)" \
	  $(if $(REQUIREMENTS),--requirements "$(REQUIREMENTS)")

connect deploy remote-setup status smoke freeze run collect verify charts reproduce-charts report:
	@bash scripts/project.sh "$@" "$(ENV_FILE)" "$(CAMPAIGN)" "$(STAGE)" "$(SPEC)"
