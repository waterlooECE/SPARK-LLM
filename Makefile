.DEFAULT_GOAL := help

ENV_FILE ?= .env
CAMPAIGN ?= principal
STAGE ?= length-scaling
SPEC ?=

.PHONY: help init setup test connect deploy remote-setup status smoke freeze run collect verify charts reproduce-charts report

help:
	@printf '%s\n' \
	  'One-time setup:  make init, edit .env, make setup' \
	  'Server tools:    make connect | deploy | remote-setup | status | smoke' \
	  'Run a stage:     make run STAGE=length-scaling|partition-control|batching' \
	  'Natural check:   make run CAMPAIGN=natural' \
	  'Save results:    make collect, then make verify' \
	  'Local analysis:  make charts [CAMPAIGN=natural] | reproduce-charts | report' \
	  'Local tests:     make test' \
	  'New study only:  make freeze SPEC=/absolute/server/path/to/spec.toml' \
	  'Full sequence:   docs/guides/reproducing-experiments.md'

init:
	@test -e "$(ENV_FILE)" || cp .env.example "$(ENV_FILE)"
	@printf 'Settings: %s\n' "$(ENV_FILE)"

setup:
	uv sync --frozen --extra data --extra evaluation --extra analysis

test:
	.venv/bin/python -m unittest discover -s tests/unit -v

connect deploy remote-setup status smoke freeze run collect verify charts reproduce-charts report:
	@bash scripts/project.sh "$@" "$(ENV_FILE)" "$(CAMPAIGN)" "$(STAGE)" "$(SPEC)"
