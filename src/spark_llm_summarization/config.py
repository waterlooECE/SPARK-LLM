"""Shared, dependency-free configuration for driver and executor code."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import json
import re
import tomllib
from urllib.parse import urlsplit


QUANTIZATION_PACKAGES = {"accelerate": "1.6.0", "bitsandbytes": "0.45.5"}
CONDITION_FIELDS = {
    "id",
    "manifest",
    "stage",
    "gpu_workers",
    "partitions",
    "partition_policy",
    "scheduling_mode",
    "chunk_width",
    "merge_width",
    "document_schedule",
    "max_inflight_documents",
    "chunk_source_tokens",
    "weight_format",
}


def condition_config(base: dict, condition: dict, *, evidence=None) -> dict:
    """Resolve the configuration measured by one declared experiment condition."""
    config = deepcopy(base)

    for key in ("gpu_workers", "partitions", "partition_policy", "scheduling_mode"):
        if key in condition:
            config["execution"][key] = condition[key]

    for field, section, key in (
        ("chunk_width", "batching", "chunk_width"),
        ("merge_width", "batching", "merge_width"),
        ("document_schedule", "batching", "document_schedule"),
        ("max_inflight_documents", "batching", "max_inflight_documents"),
        ("chunk_source_tokens", "chunking", "max_source_tokens"),
        ("weight_format", "model", "weight_format"),
    ):
        if field in condition:
            config[section][key] = condition[field]

    batching = config["batching"]
    if batching.get("document_schedule") == "streaming":
        if "max_inflight_documents" in condition:
            raise ConfigurationError("Streaming cannot set a report window")

        batching.pop("max_inflight_documents", None)

    if config["execution"]["partition_policy"] == "estimated_compute":
        if evidence is not None:
            config["compute_cost"] = deepcopy(evidence)
    else:
        config.pop("compute_cost", None)

    return validate_config(config)


def scientific_controls(config: dict) -> dict:
    """Compare controls while allowing the existing personal deployment bindings."""
    controls = deepcopy(config)
    controls["spark"].pop("worker_python")
    controls["cache"].pop("model_dir")
    controls["model"].setdefault("weight_format", "fp16")
    return controls


def weight_format(config):
    """Older frozen FP16 configurations did not declare a separate weight format."""
    return config["model"].get("weight_format", "fp16")


class ConfigurationError(ValueError):
    """A run cannot be interpreted consistently with its configuration."""


def validate_config(config: dict) -> dict:
    """Validate explicit controls; do not silently supply missing run settings."""

    def require(section, name, kind, predicate=lambda value: True):
        value = config.get(section, {}).get(name)

        if type(value) is not kind or not predicate(value):
            raise ConfigurationError(f"Invalid or missing {section}.{name}: {value!r}")

        return value

    for section in (
        "runtime",
        "spark",
        "execution",
        "batching",
        "cache",
        "startup",
        "dataset",
        "model",
        "chunking",
        "generation",
        "merge",
        "prompts",
        "instrumentation",
        "quality",
    ):
        if not isinstance(config.get(section), dict):
            raise ConfigurationError(f"Missing configuration table [{section}]")

    require(
        "runtime", "python", str, lambda x: re.fullmatch(r"3\.12\.\d+", x) is not None
    )
    require("runtime", "java_major", int, lambda x: x == 21)
    require("runtime", "cuda", str, bool)

    if "gpu_name" in config["runtime"]:
        require("runtime", "gpu_name", str, lambda value: bool(value.strip()))

    packages = config["runtime"].get("packages", {})

    if not isinstance(packages, dict):
        raise ConfigurationError("runtime.packages must be a table")

    for name in (
        "pyspark",
        "torch",
        "transformers",
        "huggingface-hub",
        "tokenizers",
        "safetensors",
        "numpy",
        "jinja2",
    ):
        if not isinstance(packages.get(name), str) or not packages[name]:
            raise ConfigurationError(f"Missing runtime.packages.{name}")

    for name, scheme in (("master", "spark"), ("master_ui", "http")):
        raw = require("spark", name, str, bool)
        try:
            url = urlsplit(raw)

            if url.scheme != scheme or not url.hostname or url.port is None:
                raise ValueError("expected scheme://host:port")
        except ValueError as exc:
            raise ConfigurationError(f"Invalid spark.{name}: {raw!r}") from exc

    for name in ("driver_host", "java_home", "worker_python"):
        require("spark", name, str, bool)

    for name in ("java_home", "worker_python"):
        if not Path(config["spark"][name]).is_absolute():
            raise ConfigurationError(f"spark.{name} must be an absolute path")

    for name in ("driver_port", "application_ui_port"):
        require("spark", name, int, lambda x: 0 < x < 65536)

    hosts = require("spark", "expected_hosts", list, bool)

    if any(type(x) is not str or not x for x in hosts) or len(set(hosts)) != len(hosts):
        raise ConfigurationError("spark.expected_hosts must contain unique host names")

    workers = require("execution", "gpu_workers", int, lambda x: 1 <= x <= 3)

    if workers > len(hosts):
        raise ConfigurationError("More GPUs requested than configured hosts")

    if type(
        config["execution"].get("scheduling_mode", "document_owned")
    ) is not str or config["execution"].get(
        "scheduling_mode", "document_owned"
    ) not in {
        "document_owned",
        "independent_chunks",
    }:
        raise ConfigurationError("Unsupported scheduling mode")

    require("execution", "partitions", int, lambda x: x >= workers)
    require(
        "execution",
        "partition_policy",
        str,
        lambda x: x in {"equal_count", "token_balanced", "estimated_compute"},
    )
    require("execution", "seed", int)
    require("execution", "cpu_threads", int, lambda x: x > 0)
    require("batching", "chunk_width", int, lambda x: x > 0)
    require("batching", "merge_width", int, lambda x: x > 0)
    require("batching", "ready_order", str, lambda x: x == "fifo")
    require("batching", "formation_wait_ms", int, lambda x: x >= 0)

    batching = config["batching"]
    schedule = batching.get("document_schedule", "windowed")
    if schedule == "streaming":
        execution = config["execution"]
        if (
            "max_inflight_documents" in batching
            or execution.get("scheduling_mode", "document_owned") != "document_owned"
            or batching["formation_wait_ms"] != 0
        ):
            raise ConfigurationError(
                "Streaming requires document-owned FIFO execution without a report "
                "window or formation wait"
            )
    elif schedule == "windowed":
        require("batching", "max_inflight_documents", int, lambda x: x > 0)
        if batching["merge_width"] != 1:
            raise ConfigurationError("Merge batching requires the streaming schedule")
    else:
        raise ConfigurationError(f"Unsupported document schedule: {schedule!r}")

    require("cache", "model_dir", str)

    for name in ("local_files_only", "reuse_model", "use_kv_cache"):
        require("cache", name, bool, lambda x: x is True)

    require("cache", "reuse_completed_summaries", bool, lambda x: x is False)
    require("startup", "mode", str, lambda x: x in {"warm", "cold"})
    require("startup", "warmup_calls", int, lambda x: x >= 0)
    require(
        "instrumentation", "gpu_sample_interval_seconds", float, lambda x: 0 < x <= 60
    )
    require("quality", "review_sample_size", int, lambda x: x > 0)
    require("quality", "review_seed", int)

    for section in ("dataset", "model"):
        require(section, "name", str, bool)
        require(
            section,
            "revision",
            str,
            lambda x: re.fullmatch(r"[0-9a-f]{40}", x) is not None,
        )

    require("dataset", "config", str, lambda x: x == "plain_text")
    require("dataset", "split", str, bool)
    require("model", "precision", str, lambda x: x == "float16")

    if type(weight_format(config)) is not str or weight_format(config) not in {
        "fp16",
        "nf4",
    }:
        raise ConfigurationError("model.weight_format must be fp16 or nf4")

    if weight_format(config) == "nf4":
        for name, version in QUANTIZATION_PACKAGES.items():
            if packages.get(name) != version:
                raise ConfigurationError(
                    f"NF4 requires runtime.packages.{name}={version}"
                )

        if config["execution"]["partition_policy"] == "estimated_compute":
            raise ConfigurationError(
                "Policy C is currently calibrated only for FP16 weights"
            )

    require("model", "attention_implementation", str, lambda x: x == "sdpa")
    context = require("model", "context_window", int, lambda x: x > 0)
    chunk = require("chunking", "max_source_tokens", int, lambda x: x > 0)
    output = require("generation", "max_new_tokens", int, lambda x: x > 0)
    require("generation", "do_sample", bool, lambda x: x is False)
    require("generation", "stop_at_eos", bool, lambda x: x is True)

    if chunk + output >= context:
        raise ConfigurationError(
            "Source chunk plus output leaves no room for the prompt"
        )

    require("merge", "max_source_tokens", int, lambda x: 0 < x < context)
    require("merge", "strategy", str, lambda x: x == "fixed_recursive")
    require("merge", "separator", str, bool)
    require("merge", "singleton_policy", str, lambda x: x == "carry")

    for name in ("chunk", "merge"):
        require("prompts", name, str, lambda x: bool(x.strip()))

    if config["execution"]["partition_policy"] == "estimated_compute":
        evidence = config.get("compute_cost")

        if (
            not isinstance(evidence, dict)
            or set(evidence) != {"model", "screen"}
            or any(not isinstance(value, dict) for value in evidence.values())
        ):
            raise ConfigurationError(
                "Policy C requires frozen compute_cost.model and compute_cost.screen objects"
            )

        if (
            config["execution"].get("scheduling_mode", "document_owned")
            != "document_owned"
            or config["batching"]["chunk_width"] != 1
            or config["batching"]["formation_wait_ms"] != 0
        ):
            raise ConfigurationError(
                "Policy C currently requires scalar, document-owned execution"
            )
    elif "compute_cost" in config:
        raise ConfigurationError(
            "compute_cost evidence is only used by estimated_compute placement"
        )

    return config


def load_config(path: str | Path) -> dict:
    if Path(path).suffix == ".json":
        return validate_config(json.loads(Path(path).read_text()))

    with Path(path).open("rb") as stream:
        return validate_config(tomllib.load(stream))
