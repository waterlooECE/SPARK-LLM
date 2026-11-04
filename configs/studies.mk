# Compatibility defaults read from the same TOML registry as the Python CLI.
selected_study := $(if $(STUDY),$(STUDY),principal)
study_catalog_python := $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
study_catalog_fields = $(shell $(study_catalog_python) scripts/study_catalog.py "$(selected_study)")
study_catalog_comma := ,

STUDY_DIRECTORY ?= $(filter-out -,$(word 1,$(study_catalog_fields)))
STUDY_LOCAL_DIRECTORY ?= $(or $(filter-out -,$(word 2,$(study_catalog_fields))),$(STUDY_DIRECTORY))
STUDY_CAMPAIGNS ?= $(subst $(study_catalog_comma), ,$(filter-out -,$(word 3,$(study_catalog_fields))))
STUDY_DEFERRALS ?= $(filter-out -,$(word 4,$(study_catalog_fields)))
