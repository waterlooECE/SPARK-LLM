.DEFAULT_GOAL := help

ENV_FILE ?= .env
STUDY ?=
MAX_HOURS ?=
CAMPAIGN ?= $(or $(firstword $(STUDY_CAMPAIGNS)),principal)
STAGE ?= length-scaling
SPEC ?=
CAMPAIGN_DIR ?=
OUTPUT ?=
REQUIREMENTS ?=

include configs/studies.mk

.PHONY: help init setup lint test quality study studies
.PHONY: connect deploy remote-setup status smoke freeze run run-all preview-all collect verify
.PHONY: charts reproduce-charts report report-data publication-assets presentation check-publication
.PHONY: prepare-publication-inputs
.PHONY: package

help:
	@printf '%s\n' \
	  'Local setup:     make setup (docs/guides/install.md)' \
	  'Server settings: make init, then edit your .env once' \
	  'Study names:     ./scripts/study studies' \
	  'Preview:         ./scripts/study plan af' \
	  'Continue:        ./scripts/study resume af --analyze' \
	  'Progress:        ./scripts/study status af' \
	  'Saved results:   ./scripts/study reproduce principal' \
	  'Fresh runs:      ./scripts/study prepare large-input-shape' \
	  'Study options:   ./scripts/study --help' \
	  'Figures/tables:  make publication-assets' \
	  'Publications:    make report | presentation | check-publication' \
	  'Development:     make lint | test' \
	  'Project archive: make package' \
	  'Choose a task:   README.md#start-here'

init:
	@test -e "$(ENV_FILE)" || cp .env.example "$(ENV_FILE)"
	@printf 'Settings: %s\n' "$(ENV_FILE)"

setup:
	uv sync --frozen --extra data --extra evaluation --extra analysis --group lint

study:
	@.venv/bin/python scripts/study.py

studies:
	@.venv/bin/python scripts/study.py studies

lint:
	.venv/bin/ruff check src scripts tests

test:
	.venv/bin/python -m unittest discover -s tests/unit -v

report-data:
	@test -n "$(OUTPUT)" || { \
	  printf '%s\n' 'Set OUTPUT to a new local report-data directory.' >&2; \
	  exit 1; \
	}
	.venv/bin/python scripts/publish_report_data.py --output "$(OUTPUT)"

prepare-publication-inputs:
	@test -n "$(OUTPUT)" || { \
	  printf '%s\n' 'Set OUTPUT to a new local compact-input directory.' >&2; \
	  exit 1; \
	}
	.venv/bin/python scripts/prepare_publication_inputs.py --output "$(OUTPUT)"

quality:
	@test -n "$(CAMPAIGN_DIR)" && test -n "$(OUTPUT)" || { \
	  printf '%s\n' 'Set CAMPAIGN_DIR and OUTPUT for offline quality checks.' >&2; \
	  exit 1; \
	}
	.venv/bin/python scripts/validate_summaries.py \
	  --campaign "$(CAMPAIGN_DIR)" --output "$(OUTPUT)" \
	  $(if $(REQUIREMENTS),--requirements "$(REQUIREMENTS)")

.PHONY: input-volume-pairs
input-volume-pairs:
	@test -n "$(CAMPAIGN_DIR)" && test -n "$(OUTPUT)" || { \
	  printf '%s\n' 'Set CAMPAIGN_DIR and OUTPUT for declared output pairs.' >&2; \
	  exit 1; \
	}
	.venv/bin/python scripts/declare_input_volume_pairs.py \
	  --campaign "$(CAMPAIGN_DIR)" --output "$(OUTPUT)"

connect deploy remote-setup status smoke freeze run run-all preview-all collect verify charts reproduce-charts:
	@bash scripts/project.sh "$@" "$(ENV_FILE)" "$(CAMPAIGN)" "$(STAGE)" "$(SPEC)" \
	  "$(STUDY)" "$(STUDY_DIRECTORY)" "$(STUDY_LOCAL_DIRECTORY)" \
	  "$(STUDY_CAMPAIGNS)" "$(STUDY_DEFERRALS)" "$(MAX_HOURS)"

report:
	@output="$(if $(OUTPUT),$(OUTPUT),results/report-builds/$$(date -u +%Y%m%dT%H%M%SZ)-$$$$)"; \
	.venv/bin/python scripts/build_report.py --output "$$output" && \
	cp "$$output/build/report.pdf" docs/report/report.pdf && \
	printf 'Paper: docs/report/report.pdf\n'

publication-assets:
	@output="$(if $(OUTPUT),$(OUTPUT),results/publication-assets/$$(date -u +%Y%m%dT%H%M%SZ)-$$$$)"; \
	.venv/bin/python scripts/render_report_figures.py --output "$$output" && \
	cp -R "$$output/." docs/report/

presentation:
	@test -n "$(RUNTIME_NODE)" || { printf '%s\n' 'Set RUNTIME_NODE and the authoring environment described in docs/presentation/README.md.' >&2; exit 1; }
	"$(RUNTIME_NODE)" scripts/update_calibration_presentation.mjs

check-publication:
	.venv/bin/python scripts/check_publication.py

package:
	@output="$(if $(OUTPUT),$(OUTPUT),results/submission-packages/$$(date -u +%Y%m%dT%H%M%SZ)-$$$$)"; \
	$(MAKE) check-publication && \
	$(MAKE) report OUTPUT="$$output-report" && \
	.venv/bin/python scripts/package_submission.py create \
	  --report-build "$$output-report" --output "$$output" && \
	printf 'Package: %s/submission.tar.gz\n' "$$output"
