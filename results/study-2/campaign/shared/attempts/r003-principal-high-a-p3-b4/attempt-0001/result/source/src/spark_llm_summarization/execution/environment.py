"""Explicit environment checks; GPU/model work runs only when requested."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import time

from spark_llm_summarization.config import load_config
from spark_llm_summarization.config import weight_format
from spark_llm_summarization.summarization.loading import load_model


def check_environment(config: dict, *, gpu: bool = False) -> dict:
    report = {
        "host": socket.gethostname().split(".")[0],
        "pid": os.getpid(),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "python_executable": sys.executable,
        "architecture": platform.machine(),
        "cpu_count": os.cpu_count(),
        "packages": {},
        "errors": [],
    }
    errors = report["errors"]

    if platform.python_version() != config["runtime"]["python"]:
        errors.append(f"Expected Python {config['runtime']['python']}")

    expected = config["runtime"]["packages"]

    for name in expected if gpu else ("pyspark",):
        try:
            actual = metadata.version(name)
        except metadata.PackageNotFoundError:
            actual = None

        report["packages"][name] = actual

        if actual != expected[name]:
            errors.append(f"{name}: expected {expected[name]}, found {actual}")

    java_home = Path(config["spark"]["java_home"])
    java = java_home / "bin/java"
    report["java_executable"] = str(java)

    try:
        process = subprocess.run(
            [str(java), "-version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        report["java_version"] = process.stderr.strip() or process.stdout.strip()
        match = re.search(r'version "(\d+)', report["java_version"])

        if not match or int(match[1]) != config["runtime"]["java_major"]:
            errors.append(f"Expected Java {config['runtime']['java_major']} at {java}")
    except (OSError, subprocess.SubprocessError) as exc:
        errors.append(f"Java check failed: {exc}")

    if gpu:
        report["nvidia_uvm_device_exists"] = Path("/dev/nvidia-uvm").exists()
        modules = Path("/proc/modules")
        report["nvidia_uvm_module_loaded"] = modules.exists() and any(
            line.startswith("nvidia_uvm ") for line in modules.read_text().splitlines()
        )

        if platform.system() != "Linux" or platform.machine() != "x86_64":
            errors.append("GPU runtime requires Linux x86_64")

        try:
            process = subprocess.run(
                [
                    "nvidia-smi",
                    "--query-gpu=name,uuid,driver_version,memory.total",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=15,
                check=True,
            )
            report["nvidia_smi"] = process.stdout.strip()
            rows = process.stdout.strip().splitlines()
            expected_gpu = config["runtime"].get("gpu_name", "RTX 3070")
            fields = []
            if len(rows) == 1:
                fields = [field.strip() for field in rows[0].split(",")]

            if len(fields) != 4 or expected_gpu not in fields[0] or not fields[1]:
                errors.append(
                    f"Expected exactly one physical {expected_gpu} with a GPU UUID"
                )
            else:
                report["gpu_uuid"] = fields[1]
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"NVIDIA driver check failed: {exc}")

    return report


def check_cuda(config: dict) -> dict:
    import torch

    if torch.__version__ != config["runtime"]["packages"]["torch"]:
        raise RuntimeError(f"Unexpected torch build: {torch.__version__}")

    if torch.version.cuda != config["runtime"]["cuda"]:
        raise RuntimeError(f"Unexpected CUDA runtime: {torch.version.cuda}")

    if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
        hint = (
            " NVIDIA UVM device /dev/nvidia-uvm is missing."
            if not Path("/dev/nvidia-uvm").exists()
            else ""
        )
        raise RuntimeError(
            "Expected exactly one visible CUDA GPU; CPU fallback is forbidden." + hint
        )

    torch.set_num_threads(config["execution"]["cpu_threads"])
    a = torch.ones((64, 64), device="cuda", dtype=torch.float16)
    b = torch.full_like(a, 2)
    c = a @ b
    torch.cuda.synchronize()

    if not bool(torch.all(c == 128).item()):
        raise RuntimeError("FP16 CUDA computation returned an incorrect result")

    return {
        "cuda": torch.version.cuda,
        "gpu": torch.cuda.get_device_name(0),
        "gpu_memory_bytes": torch.cuda.get_device_properties(0).total_memory,
        "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES"),
        "fp16_matmul_ok": True,
    }


def check_model(config: dict, on_ready=None) -> dict:
    """Small real Qwen diagnostic, not a benchmark or production inference adapter."""
    import torch
    from transformers import AutoTokenizer

    common = {
        "revision": config["model"]["revision"],
        "cache_dir": config["cache"]["model_dir"] or None,
        "local_files_only": True,
    }
    tokenizer = AutoTokenizer.from_pretrained(config["model"]["name"], **common)
    started = time.perf_counter()
    model, inference = load_model(
        model_name=config["model"]["name"],
        revision=config["model"]["revision"],
        cache_dir=config["cache"]["model_dir"] or None,
        attention_implementation=config["model"]["attention_implementation"],
        weight_format=weight_format(config),
    )
    torch.cuda.synchronize()
    load_seconds = time.perf_counter() - started
    messages = [
        {
            "role": "user",
            "content": config["prompts"]["chunk"]
            + "\n\nThe team completed a safety inspection. All checks passed.",
        }
    ]
    inputs = tokenizer.apply_chat_template(
        messages, tokenize=True, add_generation_prompt=True, return_tensors="pt"
    ).to("cuda")
    limit = min(config["model"]["context_window"], model.config.max_position_embeddings)

    if inputs.shape[1] + config["generation"]["max_new_tokens"] > limit:
        raise RuntimeError(
            "Diagnostic request exceeds the configured/model context limit"
        )

    if on_ready is not None:
        on_ready()

    started = time.perf_counter()

    with torch.inference_mode():
        output = model.generate(
            inputs,
            attention_mask=torch.ones_like(inputs),
            do_sample=False,
            max_new_tokens=config["generation"]["max_new_tokens"],
            use_cache=config["cache"]["use_kv_cache"],
            pad_token_id=tokenizer.eos_token_id,
            eos_token_id=tokenizer.eos_token_id,
        )

    torch.cuda.synchronize()
    generation_seconds = time.perf_counter() - started
    generated = output[0, inputs.shape[1] :].tolist()
    summary = tokenizer.decode(generated, skip_special_tokens=True).strip()

    if not summary:
        raise RuntimeError("Qwen returned an empty summary")

    return {
        "model_revision": config["model"]["revision"],
        "model_load_seconds": load_seconds,
        "model_dtype": str(model.dtype),
        "model_device": str(model.device),
        "inference": inference,
        "input_tokens": inputs.shape[1],
        "generated_tokens": len(generated),
        "generation_seconds": generation_seconds,
        "summary": summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/default.toml")
    parser.add_argument(
        "--profile", choices=("config", "driver", "gpu"), default="driver"
    )
    parser.add_argument("--model-smoke", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    if args.model_smoke and args.profile != "gpu":
        parser.error("--model-smoke requires --profile gpu")

    config = load_config(args.config)
    report = {"resolved_config": config, "errors": []}

    if args.profile != "config":
        report.update(check_environment(config, gpu=args.profile == "gpu"))

        if args.profile == "gpu" and not report["errors"]:
            try:
                report.update(check_cuda(config))

                if args.model_smoke:
                    report["inference"] = check_model(config)
            except Exception as exc:
                report["errors"].append(f"{type(exc).__name__}: {exc}")

    report["success"] = not report["errors"]
    rendered = json.dumps(report, indent=2) + "\n"

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x") as stream:
            stream.write(rendered)

    print(rendered, end="")

    if not report["success"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
