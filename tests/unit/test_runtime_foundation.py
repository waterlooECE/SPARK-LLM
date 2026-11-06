from copy import deepcopy
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from spark_llm_summarization.config import (
    ConfigurationError,
    load_config,
    validate_config,
)
from spark_llm_summarization.execution.environment import check_environment


ROOT = Path(__file__).resolve().parents[2]


def load_script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"scripts/{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    return module


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/default.toml")

    def test_controls_can_vary_independently(self):
        for workers in (1, 2, 3):
            config = deepcopy(self.config)
            config["execution"]["gpu_workers"] = workers
            config["execution"]["partition_policy"] = "token_balanced"
            validate_config(config)

            self.assertEqual(config["execution"]["partitions"], 12)

    def test_rejects_invalid_or_missing_controls(self):
        cases = [
            ("execution", "gpu_workers", 0),
            ("execution", "gpu_workers", 4),
            ("execution", "gpu_workers", True),
            ("execution", "partitions", 2),
            ("execution", "cpu_threads", 0),
            ("batching", "merge_width", 2),
            ("batching", "chunk_width", 0),
            ("batching", "max_inflight_documents", 0),
            ("model", "revision", "main"),
            ("dataset", "revision", "latest"),
            ("model", "precision", "float32"),
            ("generation", "do_sample", True),
            ("generation", "stop_at_eos", False),
            ("cache", "reuse_completed_summaries", True),
            ("spark", "master", "local[3]"),
            ("spark", "master", "spark://host:bad"),
            ("spark", "worker_python", "python"),
            ("spark", "expected_hosts", ["same", "same"]),
            ("chunking", "max_source_tokens", 32768),
            ("runtime", "packages", []),
            ("runtime", "gpu_name", ""),
            ("runtime", "gpu_name", "  "),
            ("runtime", "gpu_name", 1),
            ("prompts", "merge", "  "),
        ]

        for section, key, value in cases:
            with self.subTest(section=section, key=key, value=value):
                config = deepcopy(self.config)
                config[section][key] = value

                with self.assertRaises(ConfigurationError):
                    validate_config(config)

        del self.config["execution"]

        with self.assertRaises(ConfigurationError):
            validate_config(self.config)

    def test_declared_versions_match_packaging_and_python_pin(self):
        import tomllib

        project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]

        self.assertIn("pyspark==4.0.1", project["dependencies"])
        self.assertEqual(
            project["optional-dependencies"]["evaluation"], ["rouge-score==0.1.2"]
        )

        for extra in ("data", "inference"):
            requirements = project["optional-dependencies"][extra]
            for requirement in requirements:
                name, version = requirement.split("==")
                expected = self.config["runtime"]["packages"][name].split("+")[0]

                self.assertEqual(version, expected)

        self.assertEqual(
            (ROOT / ".python-version").read_text().strip(),
            self.config["runtime"]["python"],
        )

    def test_two_gpu_development_config_preserves_scientific_controls(self):
        development = load_config(ROOT / "configs/development-two-gpu.toml")
        expected = deepcopy(self.config)
        expected["execution"]["gpu_workers"] = 2
        expected["spark"]["expected_hosts"] = ["ecetesla2", "ecetesla4"]

        self.assertEqual(development, expected)


class EnvironmentTests(unittest.TestCase):
    def gpu_report(self, gpu_rows, expected_gpu=None):
        config = load_config(ROOT / "configs/default.toml")
        if expected_gpu is not None:
            config["runtime"]["gpu_name"] = expected_gpu

        module = "spark_llm_summarization.execution.environment"
        java = subprocess.CompletedProcess([], 0, "", 'openjdk version "21.0.1"')
        nvidia = subprocess.CompletedProcess([], 0, gpu_rows, "")
        with (
            patch(
                f"{module}.platform.python_version",
                return_value=config["runtime"]["python"],
            ),
            patch(f"{module}.platform.system", return_value="Linux"),
            patch(f"{module}.platform.machine", return_value="x86_64"),
            patch(
                f"{module}.metadata.version",
                side_effect=config["runtime"]["packages"].__getitem__,
            ),
            patch(f"{module}.subprocess.run", side_effect=[java, nvidia]),
        ):
            return check_environment(config, gpu=True)

    def test_gpu_expectation_preserves_the_default_and_requires_an_explicit_platform(self):
        tesla = "NVIDIA GeForce RTX 3070, GPU-tesla, driver, 8192"
        nebula = (
            "NVIDIA RTX PRO 6000 Blackwell Workstation Edition, "
            "GPU-nebula, driver, 98304"
        )
        cases = (
            (tesla, None, True),
            (nebula, None, False),
            (nebula, "RTX PRO 6000 Blackwell", True),
            (tesla, "RTX PRO 6000 Blackwell", False),
            (nebula + "\n" + nebula, "RTX PRO 6000 Blackwell", False),
            (
                "NVIDIA RTX PRO 6000 Blackwell, , driver, 98304",
                "RTX PRO 6000 Blackwell",
                False,
            ),
            ("NVIDIA RTX PRO 6000 Blackwell", "RTX PRO 6000 Blackwell", False),
        )
        for gpu_rows, expectation, accepted in cases:
            with self.subTest(gpu_rows=gpu_rows, expectation=expectation):
                report = self.gpu_report(gpu_rows, expectation)
                self.assertEqual(not report["errors"], accepted)
                self.assertEqual("gpu_uuid" in report, accepted)

    def test_reports_missing_and_mismatched_components(self):
        config = load_config(ROOT / "configs/default.toml")
        java = subprocess.CompletedProcess([], 0, "", 'openjdk version "25.0.1"')

        with (
            patch(
                "spark_llm_summarization.execution.environment.metadata.version",
                return_value="3.5.0",
            ),
            patch(
                "spark_llm_summarization.execution.environment.platform.python_version",
                return_value="3.14.0",
            ),
            patch(
                "spark_llm_summarization.execution.environment.subprocess.run",
                return_value=java,
            ),
        ):
            report = check_environment(config)

        self.assertEqual(len(report["errors"]), 3)
        self.assertEqual(report["packages"], {"pyspark": "3.5.0"})
        self.assertIn("java-21", report["java_executable"])


class SubmissionTests(unittest.TestCase):
    def test_submission_rejects_incomplete_or_busy_shared_pool(self):
        submit = load_script("submit_cluster")
        config = load_config(ROOT / "configs/default.toml")
        workers = [
            {"host": name, "state": "ALIVE"}
            for name in config["spark"]["expected_hosts"]
        ]

        for response in (
            {"workers": workers[:2]},
            {"workers": workers, "activeapps": [{"id": "other-job"}]},
        ):
            with self.subTest(response=response):
                with patch.object(
                    submit, "urlopen", return_value=io.StringIO(json.dumps(response))
                ):
                    with self.assertRaises(RuntimeError):
                        submit.check_master(config)

    def test_executor_archive_imports_without_installed_project(self):
        submit = load_script("submit_cluster")

        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary) / "source.zip"
            snapshot = Path(temporary) / "snapshot"
            submit.archive_source(package)
            code = (
                "import sys; sys.path.insert(0, sys.argv[1]); "
                "import spark_llm_summarization.config as c; "
                "import spark_llm_summarization.data.govreport; "
                "import spark_llm_summarization.data.tokenization; "
                "import spark_llm_summarization.summarization.inference; "
                "import spark_llm_summarization.summarization.loading; "
                "import spark_llm_summarization.execution.spark; "
                "import spark_llm_summarization.execution.documents; "
                "import spark_llm_summarization.execution.chunks; "
                "import spark_llm_summarization.experiments.runner; "
                "import spark_llm_summarization.experiments.capacity; "
                "import spark_llm_summarization.experiments.compute_cost; "
                "import spark_llm_summarization.experiments.sensitivity; "
                "import spark_llm_summarization.experiments.chunk_sizes; "
                "import spark_llm_summarization.experiments.quantization; "
                "import spark_llm_summarization.experiments.bundles; "
                "import spark_llm_summarization.experiments.export_data; "
                "import spark_llm_summarization.experiments.exports; "
                "import spark_llm_summarization.experiments.figures; "
                "import spark_llm_summarization.partitioning.cost_model; "
                "import spark_llm_summarization.partitioning.estimated_compute; "
                "from importlib.resources import files; "
                "from spark_llm_summarization.artifacts import save_source_snapshot; "
                "save_source_snapshot(sys.argv[2]); "
                "assert files('spark_llm_summarization').joinpath('summarization/inference.py').read_bytes(); "
                "import spark_llm_summarization.measurement.metrics; "
                "from spark_llm_summarization.models import Document; "
                "assert 'source.zip' in c.__file__; print('ARCHIVE_IMPORT_OK')"
            )
            result = subprocess.run(
                [sys.executable, "-I", "-S", "-c", code, str(package), str(snapshot)],
                capture_output=True,
                text=True,
                check=True,
            )

            self.assertEqual(result.stdout.strip(), "ARCHIVE_IMPORT_OK")
            self.assertEqual(
                (snapshot / "source/src/spark_llm_summarization/artifacts.py").read_bytes(),
                (ROOT / "src/spark_llm_summarization/artifacts.py").read_bytes(),
            )
            hashes = json.loads((snapshot / "source-hashes.json").read_text())
            self.assertIn("src/spark_llm_summarization/data/workload_manifest.py", hashes)

    def test_executor_archive_accepts_epoch_dated_source(self):
        submit = load_script("submit_cluster")

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "src/spark_llm_summarization/__init__.py"
            source.parent.mkdir(parents=True)
            source.write_text("VALUE = 42\n")
            os.utime(source, (0, 0))
            package = root / "source.zip"

            with patch.object(submit, "ROOT", root):
                submit.archive_source(package)

            with ZipFile(package) as archive:
                member = archive.getinfo("spark_llm_summarization/__init__.py")
                self.assertEqual(member.date_time[0], 1980)
                self.assertEqual(archive.read(member), source.read_bytes())

            self.assertEqual(source.stat().st_mtime_ns, 0)

    def test_one_two_three_gpu_requests_preserve_other_controls(self):
        submit = load_script("submit_cluster")
        config = load_config(ROOT / "configs/default.toml")

        for workers in (1, 2, 3):
            config["execution"]["gpu_workers"] = workers
            command = submit.spark_arguments(
                config, "job.py", ["--example"], "source.zip"
            )

            self.assertEqual(
                command[command.index("--total-executor-cores") + 1], str(workers)
            )
            self.assertIn("spark.executor.resource.gpu.amount=1", command)
            self.assertIn("spark.task.resource.gpu.amount=1", command)
            self.assertIn("spark.speculation=false", command)
            self.assertIn("spark.python.worker.reuse=true", command)
            self.assertEqual(command[-2:], ["job.py", "--example"])

    def test_cluster_results_require_distinct_successful_gpu_workers(self):
        smoke = load_script("cluster_smoke")
        config = load_config(ROOT / "configs/default.toml")
        results = [
            {"host": host, "gpu_uuid": f"GPU-{index}", "success": True}
            for index, host in enumerate(config["spark"]["expected_hosts"])
        ]
        smoke.validate_results(results, config)

        for changed in (
            results[:2],
            [results[0], results[0], results[2]],
            [{**row, "success": False} for row in results],
            [{**row, "gpu_uuid": None} for row in results],
            [{**row, "host": "other"} for row in results],
        ):
            with self.subTest(results=changed), self.assertRaises(RuntimeError):
                smoke.validate_results(changed, config)


if __name__ == "__main__":
    unittest.main()
