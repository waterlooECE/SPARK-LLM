from copy import deepcopy
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.config import (
    ConfigurationError,
    QUANTIZATION_PACKAGES,
    load_config,
    validate_config,
    weight_format,
)
from spark_llm_summarization.measurement.metrics import build_metrics
from spark_llm_summarization.summarization import inference
from spark_llm_summarization.summarization.loading import (
    load_model,
    validate_model_identity,
)
from tests.fixtures.compute_runs import calibration_run


ROOT = Path(__file__).resolve().parents[2]


class ModelLoadingTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/default.toml")

    def test_legacy_fp16_and_explicit_nf4_controls_without_loading_a_model(self):
        del self.config["model"]["weight_format"]

        self.assertEqual(weight_format(validate_config(self.config)), "fp16")
        self.config["model"]["weight_format"] = "nf4"

        with self.assertRaisesRegex(ConfigurationError, "NF4 requires"):
            validate_config(self.config)

        self.config["runtime"]["packages"].update(QUANTIZATION_PACKAGES)
        validate_config(self.config)

        for invalid in ("int8", "fp4", [], True):
            self.config["model"]["weight_format"] = invalid

            with self.assertRaises(ConfigurationError):
                validate_config(self.config)

        self.config["model"]["weight_format"] = "nf4"
        self.config["execution"]["partition_policy"] = "estimated_compute"

        with self.assertRaisesRegex(ConfigurationError, "only for FP16"):
            validate_config(self.config)

    def model_modules(self, format):
        def tensor(dtype):
            return SimpleNamespace(
                dtype=dtype, device=SimpleNamespace(type="cuda", index=0)
            )

        class Linear4bit:
            compute_dtype = "torch.float16"

            def __init__(self):
                self.weight = tensor("torch.uint8")
                self.weight.quant_state = SimpleNamespace(
                    quant_type="nf4", nested=False
                )

        layer = Linear4bit()
        parameters = [tensor("torch.float16")]

        if format == "nf4":
            parameters.append(layer.weight)

        model = Mock(
            is_quantized=format == "nf4",
            is_loaded_in_4bit=format == "nf4",
            hf_device_map={"": 0},
        )
        model.eval.return_value = model
        model.to.return_value = model
        model.parameters.return_value = parameters
        model.buffers.return_value = []
        model.modules.return_value = [layer] if format == "nf4" else []
        model.get_memory_footprint.return_value = 4096
        factory = Mock(return_value=model)
        torch = SimpleNamespace(
            float16="torch.float16",
            uint8="torch.uint8",
            cuda=SimpleNamespace(is_available=lambda: True, device_count=lambda: 1),
        )
        modules = dict(
            torch=torch,
            transformers=SimpleNamespace(
                AutoModelForCausalLM=SimpleNamespace(from_pretrained=factory),
                BitsAndBytesConfig=lambda **kwargs: SimpleNamespace(**kwargs),
            ),
            bitsandbytes=SimpleNamespace(),
            **{"bitsandbytes.nn": SimpleNamespace(Linear4bit=Linear4bit)},
        )

        return model, layer, factory, modules

    def load(self, format, modules):
        with (
            patch.dict(sys.modules, modules),
            patch(
                "spark_llm_summarization.summarization.loading.metadata.version",
                side_effect=QUANTIZATION_PACKAGES.__getitem__,
            ),
        ):
            return load_model(
                model_name="pinned-model",
                revision="a" * 40,
                cache_dir="local-cache",
                attention_implementation="sdpa",
                weight_format=format,
            )

    def test_nf4_loads_on_the_assigned_gpu_without_recasting_packed_weights(self):
        model, _, factory, modules = self.model_modules("nf4")
        loaded, details = self.load("nf4", modules)

        self.assertIs(loaded, model)
        options = factory.call_args.kwargs

        self.assertEqual(options["device_map"], {"": 0})
        self.assertTrue(options["local_files_only"])
        self.assertEqual(options["torch_dtype"], "torch.float16")
        quant = options["quantization_config"]

        self.assertEqual(quant.bnb_4bit_quant_type, "nf4")
        self.assertEqual(quant.bnb_4bit_compute_dtype, "torch.float16")
        self.assertFalse(quant.bnb_4bit_use_double_quant)
        self.assertFalse(quant.llm_int8_enable_fp32_cpu_offload)
        model.to.assert_not_called()

        self.assertEqual(details["parameter_storage_dtypes"], ["float16", "uint8"])
        self.assertEqual(details["quantized_linear_layers"], 1)
        self.assertFalse(details["kv_cache"]["quantized"])

    def test_fp16_keeps_existing_placement_and_does_not_enable_quantization(self):
        model, _, factory, modules = self.model_modules("fp16")
        _, details = self.load("fp16", modules)
        model.to.assert_called_once_with("cuda")

        self.assertNotIn("quantization_config", factory.call_args.kwargs)
        self.assertNotIn("device_map", factory.call_args.kwargs)
        self.assertEqual(details["parameter_storage_dtypes"], ["float16"])

    def test_missing_conversion_wrong_dtype_and_cpu_offload_are_rejected(self):
        for fault in (
            "conversion",
            "quant_type",
            "compute_dtype",
            "nested",
            "cpu",
            "device_map",
        ):
            with self.subTest(fault=fault):
                model, layer, _, modules = self.model_modules("nf4")

                if fault == "conversion":
                    model.modules.return_value = []
                elif fault == "quant_type":
                    layer.weight.quant_state.quant_type = "fp4"
                elif fault == "compute_dtype":
                    layer.compute_dtype = "torch.float32"
                elif fault == "nested":
                    layer.weight.quant_state.nested = True
                elif fault == "cpu":
                    layer.weight.device.type = "cpu"
                else:
                    model.hf_device_map = {"": "cpu"}

                with self.assertRaises(RuntimeError):
                    self.load("nf4", modules)

    def test_runtime_pins_and_visible_gpu_count_fail_before_model_loading(self):
        _, _, factory, modules = self.model_modules("nf4")

        with (
            patch.dict(sys.modules, modules),
            patch(
                "spark_llm_summarization.summarization.loading.metadata.version",
                return_value="0.0",
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "NF4 requires"):
                load_model(
                    model_name="pinned",
                    revision="a" * 40,
                    cache_dir=None,
                    attention_implementation="sdpa",
                    weight_format="nf4",
                )

        factory.assert_not_called()
        modules["torch"].cuda.device_count = lambda: 2

        with self.assertRaisesRegex(RuntimeError, "Exactly one"):
            self.load("nf4", modules)

        factory.assert_not_called()

    def test_worker_reuse_does_not_cross_weight_formats(self):
        self.addCleanup(inference.close_worker_summarizer)
        inference.close_worker_summarizer()
        with patch.object(inference, "QwenSummarizer") as factory:
            inference.get_worker_summarizer(self.config)
            factory.assert_called_once()

            self.assertEqual(factory.call_args.kwargs["weight_format"], "fp16")
            self.config["model"]["weight_format"] = "nf4"

            with self.assertRaisesRegex(RuntimeError, "settings changed"):
                inference.get_worker_summarizer(self.config)

    def test_offline_analysis_requires_nf4_identity_and_preserves_legacy_fp16(self):
        with tempfile.TemporaryDirectory() as temporary:
            run = calibration_run(Path(temporary), self.config, [("source", 4096)])
            build_metrics(run)
            self.config["model"]["weight_format"] = "nf4"
            self.config["runtime"]["packages"].update(QUANTIZATION_PACKAGES)
            (run / "resolved-config.json").write_bytes(json_bytes(self.config))

            with self.assertRaisesRegex(ValueError, "Replica inference identity"):
                build_metrics(run)

        model, _, _, modules = self.model_modules("nf4")
        _, details = self.load("nf4", modules)
        validate_model_identity(dict(inference=details), self.config)
        altered = deepcopy(details)
        altered["kv_cache"]["quantized"] = True

        with self.assertRaises(ValueError):
            validate_model_identity(dict(inference=altered), self.config)


if __name__ == "__main__":
    unittest.main()
