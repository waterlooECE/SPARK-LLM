from collections import Counter
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import json_bytes, read_json
from spark_llm_summarization.config import QUANTIZATION_PACKAGES, load_config
from spark_llm_summarization.data.workloads import (
    build_natural_workload,
    build_workloads,
    text_hash,
)
from spark_llm_summarization.experiments.runner import freeze_campaign, run_command


ROOT = Path(__file__).resolve().parents[2]


class PrincipalCampaignTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        config = load_config(ROOT / "configs/default.toml")
        (self.root / "base.json").write_bytes(json_bytes(config))
        index = dict(
            format_version=1,
            metadata=dict(
                dataset={
                    key: config["dataset"][key]
                    for key in ("name", "config", "split", "revision")
                },
                tokenizer=dict(
                    name=config["model"]["name"],
                    revision=config["model"]["revision"],
                    packages={},
                ),
            ),
            records=[
                dict(
                    document_id=f"{source}-{i}",
                    source=source,
                    source_token_count=i * i + 100,
                    text_sha256=text_hash(f"{source}-{i}"),
                    reference_sha256=text_hash(f"reference-{source}-{i}"),
                )
                for source in ("GAO", "CRS")
                for i in range(1, 251)
            ],
        )
        manifests = build_workloads(index, document_count=24)
        manifests["natural"] = build_natural_workload(
            index, manifests["calibration"], document_count=24
        )

        for profile, manifest in manifests.items():
            (self.root / (profile + ".json")).write_bytes(json_bytes(manifest))

    def freeze_template(self, template):
        text = (ROOT / "configs/experiments" / (template + ".example.toml")).read_text()
        text = text.replace("../local.toml", str(self.root / "base.json"))
        text = text.replace("../local-quantization.toml", str(self.root / "base.json"))
        for profile in ("calibration", "low", "moderate", "high", "natural"):
            text = text.replace(
                f"../../data/processed/workloads-development/{profile}.json",
                str(self.root / (profile + ".json")),
            )

        spec = self.root / (template + ".toml")
        spec.write_text(text)
        directory = self.root / template

        return directory, freeze_campaign(spec, directory)

    def test_principal_template_preserves_proposal_counts_shared_baselines_and_scaling_assignments(
        self,
    ):
        directory, plan = self.freeze_template("principal")

        self.assertEqual(len(plan["conditions"]), 24)
        self.assertEqual(len(plan["order"]), 72)
        self.assertEqual(
            Counter(row["stage"] for row in plan["order"]),
            {"length-scaling": 54, "partition-control": 6, "batching": 12},
        )
        self.assertEqual(len({row["run_id"] for row in plan["order"]}), 72)
        conditions = {row["id"]: row for row in plan["conditions"]}

        self.assertEqual(
            Counter(group["kind"] for group in plan["comparisons"]),
            {"batching_interaction": 2, "partition_count": 1},
        )

        for condition in conditions.values():
            config = read_json(directory / condition["config"])

            self.assertEqual(config["model"]["precision"], "float16")
            self.assertEqual(config["generation"]["max_new_tokens"], 256)
            self.assertEqual(config["chunking"]["max_source_tokens"], 2048)
            self.assertEqual(config["execution"]["scheduling_mode"], "document_owned")
            self.assertEqual(config["startup"]["mode"], "warm")

        for profile in ("low", "moderate", "high"):
            for label in ("a", "b"):
                scalar = [
                    conditions[f"{profile}-{label}-p{workers}-b1"]
                    for workers in (1, 2, 3)
                ]

                self.assertEqual(len({row["assignments_sha256"] for row in scalar}), 1)

                if profile != "moderate":
                    higher = conditions[f"{profile}-{label}-p3-bhigh"]

                    self.assertEqual(
                        higher["assignments_sha256"], scalar[0]["assignments_sha256"]
                    )

        for group in plan["comparisons"]:
            for identifier in group["conditions"]:
                self.assertEqual(
                    sum(row["condition_id"] == identifier for row in plan["order"]), 3
                )

        argv = run_command(
            directory, plan, plan["order"][0], directory / "test-attempt"
        )

        self.assertIn("--expected-assignments", argv)
        self.assertNotIn("--assignments", argv)

    def test_natural_template_adds_only_selected_three_gpu_policy_batching_cells(self):
        directory, plan = self.freeze_template("natural")

        self.assertEqual(len(plan["conditions"]), 4)
        self.assertEqual(len(plan["order"]), 12)
        self.assertEqual({row["profile"] for row in plan["conditions"]}, {"natural"})
        self.assertEqual({row["gpu_workers"] for row in plan["conditions"]}, {3})
        self.assertEqual({row["partitions"] for row in plan["conditions"]}, {12})
        self.assertEqual(len({row["manifest_sha256"] for row in plan["conditions"]}), 1)
        self.assertEqual(plan["comparisons"][0]["kind"], "batching_interaction")
        self.assertEqual(
            {
                read_json(directory / row["config"])["batching"]["chunk_width"]
                for row in plan["conditions"]
            },
            {1, 2},
        )

    def test_quantization_template_freezes_common_widths_without_gpu_or_model_loading(
        self,
    ):
        base = read_json(self.root / "base.json")
        base["runtime"]["packages"].update(QUANTIZATION_PACKAGES)
        (self.root / "base.json").write_bytes(json_bytes(base))
        directory, plan = self.freeze_template("quantization")

        self.assertEqual(len(plan["conditions"]), 4)
        self.assertEqual(len(plan["order"]), 12)
        self.assertEqual(plan["comparisons"][0]["kind"], "quantization_batching")
        self.assertEqual(
            len({row["assignments_sha256"] for row in plan["conditions"]}), 1
        )
        configs = [read_json(directory / row["config"]) for row in plan["conditions"]]

        self.assertEqual(
            {
                (config["model"]["weight_format"], config["batching"]["chunk_width"])
                for config in configs
            },
            {("fp16", 1), ("nf4", 1), ("fp16", 2), ("nf4", 2)},
        )
        self.assertTrue(
            all(config["model"]["precision"] == "float16" for config in configs)
        )


if __name__ == "__main__":
    unittest.main()
