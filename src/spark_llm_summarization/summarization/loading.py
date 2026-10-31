"""Shared single-GPU model loading and observed weight-format evidence."""

from importlib import metadata

from spark_llm_summarization.config import (
    QUANTIZATION_PACKAGES,
    weight_format as configured_weight_format,
)


KV_CACHE_POLICY = dict(quantized=False, dtype_policy="model_compute_dtype")


def validate_model_identity(identity, config):
    """Validate the observed backend identity, including historical FP16 records."""
    details = identity.get("inference")
    expected = configured_weight_format(config)

    if details is None and expected == "fp16":
        return

    if (
        not isinstance(details, dict)
        or details.get("weight_format") != expected
        or details.get("compute_dtype") != "float16"
        or details.get("device") != "cuda:0"
        or details.get("kv_cache") != KV_CACHE_POLICY
        or type(details.get("model_memory_footprint_bytes")) is not int
        or details["model_memory_footprint_bytes"] <= 0
    ):
        raise ValueError(
            "Replica inference identity differs from the configured weight/compute/cache controls"
        )

    storage = details.get("parameter_storage_dtypes")
    layers = details.get("quantized_linear_layers")

    if expected == "nf4":
        if (
            storage != ["float16", "uint8"]
            or type(layers) is not int
            or layers <= 0
            or details.get("backend_packages") != QUANTIZATION_PACKAGES
        ):
            raise ValueError(
                "NF4 replica lacks packed weights, converted layers or pinned backend evidence"
            )

    elif storage != ["float16"] or layers != 0:
        raise ValueError(
            "FP16 replica unexpectedly contains quantized or differently typed parameters"
        )


def load_model(
    *, model_name, revision, cache_dir, attention_implementation, weight_format="fp16"
):
    """Load one declared treatment onto the sole CUDA GPU, with no offload."""
    if weight_format not in {"fp16", "nf4"}:
        raise ValueError("Unsupported weight format")

    import torch
    from transformers import AutoModelForCausalLM

    if not torch.cuda.is_available() or torch.cuda.device_count() != 1:
        raise RuntimeError(
            "Exactly one visible CUDA GPU is required; CPU fallback is forbidden"
        )

    options = dict(
        revision=revision,
        cache_dir=cache_dir,
        local_files_only=True,
        torch_dtype=torch.float16,
        attn_implementation=attention_implementation,
    )
    packages, converted = {}, []

    if weight_format == "nf4":
        from transformers import BitsAndBytesConfig

        for name, version in QUANTIZATION_PACKAGES.items():
            try:
                packages[name] = metadata.version(name)
            except metadata.PackageNotFoundError as exc:
                raise RuntimeError(
                    "NF4 requires the pinned inference and quantization extras"
                ) from exc

            if packages[name] != version:
                raise RuntimeError(
                    f"NF4 requires {name}=={version}; found {packages[name]}"
                )

        options.update(
            device_map={"": 0},
            quantization_config=BitsAndBytesConfig(
                load_in_4bit=True,
                bnb_4bit_quant_type="nf4",
                bnb_4bit_compute_dtype=torch.float16,
                bnb_4bit_quant_storage=torch.uint8,
                bnb_4bit_use_double_quant=False,
                llm_int8_enable_fp32_cpu_offload=False,
            ),
        )

    model = AutoModelForCausalLM.from_pretrained(model_name, **options).eval()

    if weight_format == "fp16":
        model = model.to("cuda")

        if getattr(model, "is_quantized", False):
            raise RuntimeError("FP16 loading unexpectedly returned a quantized model")
    else:
        from bitsandbytes.nn import Linear4bit

        converted = [
            module for module in model.modules() if isinstance(module, Linear4bit)
        ]

        if not getattr(model, "is_loaded_in_4bit", False) or not converted:
            raise RuntimeError("NF4 loading did not convert any model layers")

        for module in converted:
            state = module.weight.quant_state

            if (
                state is None
                or state.quant_type != "nf4"
                or state.nested
                or module.compute_dtype != torch.float16
                or module.weight.dtype != torch.uint8
            ):
                raise RuntimeError(
                    "Observed NF4 layer differs from the fixed quantization controls"
                )

    parameters = list(model.parameters())
    tensors = parameters + list(model.buffers())

    if not parameters or any(
        tensor.device.type != "cuda" or tensor.device.index != 0 for tensor in tensors
    ):
        raise RuntimeError(
            "Every model parameter and buffer must remain on CUDA GPU zero"
        )

    if any(
        device not in (0, "cuda", "cuda:0")
        for device in getattr(model, "hf_device_map", {}).values()
    ):
        raise RuntimeError("CPU/disk offload and model parallelism are forbidden")

    details = dict(
        weight_format=weight_format,
        compute_dtype="float16",
        device="cuda:0",
        parameter_storage_dtypes=sorted(
            {str(parameter.dtype).removeprefix("torch.") for parameter in parameters}
        ),
        quantized_linear_layers=len(converted),
        backend_packages=packages,
        model_memory_footprint_bytes=int(model.get_memory_footprint()),
        kv_cache=dict(KV_CACHE_POLICY),
    )
    validate_model_identity(
        dict(inference=details), dict(model=dict(weight_format=weight_format))
    )

    return model, details
