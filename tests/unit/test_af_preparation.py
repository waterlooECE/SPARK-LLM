"""Check fresh AF preparation from tracked inputs without historical results."""

from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.bundles import verify_bundle
from spark_llm_summarization.experiments.catalog import load_catalog, resolve_study
from spark_llm_summarization.experiments.preparation import (
    load_instances,
    preparation_inputs,
    prepare_study,
    register_instance,
)
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.summary_validation import read_requirements


ROOT = Path(__file__).resolve().parents[2]
PREPARATION = "spark_llm_summarization.experiments.preparation"
RUNNER = "spark_llm_summarization.experiments.runner"


class AFPreparationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="fresh AF checkout ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()

        for name in ("src/spark_llm_summarization", "scripts", "configs/workloads/af"):
            shutil.copytree(
                ROOT / name,
                self.root / name,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )

        for name in (
            "pyproject.toml",
            "uv.lock",
            ".python-version",
            "configs/studies.toml",
            "configs/default.toml",
            "configs/experiments/natural-partition-analysis.json",
            "configs/experiments/large/natural-partition.toml",
        ):
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, target)

        self.catalog = load_catalog(self.root)
        self.profile = self.catalog["af"]
        self.settings = {
            "WORKER_PYTHON": "/personal/worker-venv/bin/python",
            "MODEL_CACHE": "/personal/model-hub",
            "LOCAL_STUDIES_ROOT": str(self.root / "studies"),
            "REMOTE_STUDIES_ROOT": "/shared/own-studies",
        }
        self.resolved = resolve_study(self.root, self.profile, self.settings)

    def expected_pairs(self):
        pairs = set()
        for repetition in range(1, 4):
            for workload in ("af01", "af02", "af03"):
                prefix = f"r{repetition:03d}-{workload}"
                for partitions in (3, 12, 48):
                    pairs.add(
                        frozenset(
                            f"{prefix}-{policy}-k{partitions}-b4"
                            for policy in ("a", "b")
                        )
                    )

                for policy in ("a", "b"):
                    baseline = f"{prefix}-{policy}-k3-b4"
                    for partitions in (12, 48):
                        pairs.add(
                            frozenset((baseline, f"{prefix}-{policy}-k{partitions}-b4"))
                        )

        return pairs

    def test_clean_checkout_prepares_the_declared_af_matrix(self):
        self.assertFalse((self.root / "results").exists())
        self.assertFalse(self.resolved.local_study.exists())
        self.assertTrue(
            all(path.is_file() for path in preparation_inputs(self.root, self.profile))
        )

        with (
            patch(RUNNER + ".ROOT", self.root),
            patch(PREPARATION + "._retained_campaign") as retained,
        ):
            instance, archive = prepare_study(self.root, self.resolved, self.settings)

        retained.assert_not_called()
        output = self.resolved.local_study.parent / instance.directory
        campaign = output / "natural-partition"
        plan = load_campaign(campaign)
        self.assertEqual(len(plan["conditions"]), 18)
        self.assertEqual(len(plan["order"]), 54)
        self.assertEqual(plan["repetitions"], 3)
        self.assertEqual(plan["run_order_seed"], 852401)
        self.assertEqual(
            (campaign / plan["analysis_plan"]["path"]).read_bytes(),
            (
                self.root / "configs/experiments/natural-partition-analysis.json"
            ).read_bytes(),
        )

        base = load_config(self.root / "configs/default.toml")
        cells = set()
        for condition in plan["conditions"]:
            workload = condition["id"].split("-")[0]
            cells.add((workload, condition["policy"], condition["partitions"]))
            self.assertEqual(condition["document_count"], 1000)
            self.assertEqual(condition["gpu_workers"], 3)
            self.assertEqual(
                (campaign / condition["manifest"]).read_bytes(),
                (self.root / f"configs/workloads/af/{workload}.json").read_bytes(),
            )

            expected = deepcopy(base)
            expected["spark"]["worker_python"] = self.settings["WORKER_PYTHON"]
            expected["cache"]["model_dir"] = self.settings["MODEL_CACHE"]
            expected["execution"]["partitions"] = condition["partitions"]
            expected["execution"]["partition_policy"] = condition["policy"]
            expected["batching"]["chunk_width"] = 4
            self.assertEqual(read_json(campaign / condition["config"]), expected)
            self.assertEqual(expected["execution"]["seed"], 42)

        self.assertEqual(
            cells,
            {
                (workload, policy, partitions)
                for workload in ("af01", "af02", "af03")
                for policy in ("equal_count", "token_balanced")
                for partitions in (3, 12, 48)
            },
        )
        requirements, _ = read_requirements(
            output / instance.requirements["natural-partition"], plan
        )
        self.assertEqual(len(requirements["comparisons"]), 63)
        self.assertEqual(
            {frozenset(pair) for pair in requirements["comparisons"]},
            self.expected_pairs(),
        )
        self.assertFalse((campaign / "attempts").exists())
        self.assertFalse((campaign / "reports").exists())
        self.assertFalse(
            read_json(output / "preparation.json")["gpu_readiness"]["ready"]
        )
        verify_bundle(archive, directory=output)

    def test_fresh_instances_do_not_replace_the_existing_af_selection(self):
        first_stamp = datetime(2026, 11, 4, 12, 0, 0, 100000, tzinfo=timezone.utc)
        second_stamp = first_stamp.replace(microsecond=200000)
        with (
            patch(RUNNER + ".ROOT", self.root),
            patch(PREPARATION + ".datetime") as clock,
        ):
            clock.now.side_effect = (first_stamp, first_stamp, second_stamp)
            first, first_archive = prepare_study(
                self.root, self.resolved, self.settings
            )
            first_output = self.resolved.local_study.parent / first.directory
            first_plan = first_output / "natural-partition/plan.json"
            checksum = file_sha256(first_plan)

            with self.assertRaises(FileExistsError):
                prepare_study(self.root, self.resolved, self.settings)

            self.assertEqual(file_sha256(first_plan), checksum)
            second, _ = prepare_study(self.root, self.resolved, self.settings)

        self.assertNotEqual(first.id, second.id)
        for instance in (first, second):
            register_instance(self.root, "af", instance.id, instance.requirements)

        registered = load_instances(self.root, self.catalog)
        self.assertIs(registered["af"], self.profile)
        self.assertEqual(self.profile.directory, "af-natural-20261103")
        self.assertEqual(
            self.profile.requirements,
            {"natural-partition": "checks/required-pairs.json"},
        )
        self.assertEqual(
            resolve_study(self.root, registered["af"], self.settings), self.resolved
        )
        for instance in (first, second):
            resolved = resolve_study(self.root, registered[instance.id], self.settings)
            self.assertEqual(
                resolved.remote_study, f"/shared/own-studies/{instance.id}"
            )
            self.assertEqual(resolved.local_study, self.root / "studies" / instance.id)
            self.assertFalse(registered[instance.id].prepare_enabled)

        self.assertFalse(self.resolved.local_study.exists())
        verify_bundle(first_archive, directory=first_output)
