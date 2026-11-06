from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from spark_llm_summarization.artifacts import read_json
from spark_llm_summarization.experiments.chunk_sizes import input_volume_requirements
from spark_llm_summarization.experiments.required_comparisons import (
    required_comparisons,
)
from spark_llm_summarization.experiments.runner import freeze_campaign


ROOT = Path(__file__).resolve().parents[2]


class RequiredComparisonsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = TemporaryDirectory()
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.frozen = {}

        for name in (
            "principal",
            "execution-policy",
            "workload-scaling",
            "estimated-compute",
            "input-shape",
        ):
            campaign = Path(cls.temporary.name) / name
            platform = "nebula" if name == "input-shape" else "large"
            plan = freeze_campaign(
                ROOT / "configs/experiments" / platform / (name + ".toml"), campaign
            )
            cls.frozen[name] = campaign, plan

    def requirements(self, name):
        campaign, plan = self.frozen[name]

        return required_comparisons(
            plan, lambda relative: read_json(campaign / relative)
        )

    def test_actual_frozen_designs_declare_every_missing_partner_before_execution(self):
        expected = {
            "principal": (28, 84, 102),
            "execution-policy": (2, 6, 3),
            "workload-scaling": (10, 30, 15),
            "estimated-compute": (3, 9, 9),
            "input-shape": (11, 33, 45),
        }

        for name, counts in expected.items():
            with self.subTest(study=name):
                campaign, plan = self.frozen[name]
                declaration = self.requirements(name)
                order = {run["run_id"]: run for run in plan["order"]}
                conditions = {
                    condition["id"]: condition for condition in plan["conditions"]
                }
                pairs = declaration["comparisons"]

                self.assertFalse((campaign / "attempts").exists())
                self.assertEqual((len(conditions), len(order), len(pairs)), counts)
                self.assertEqual(len({frozenset(pair) for pair in pairs}), len(pairs))
                self.assertEqual(declaration["campaign_id"], plan["campaign_id"])
                self.assertEqual(declaration["policy"], "identical_summary_text")

                for left, right in pairs:
                    baseline, candidate = order[left], order[right]
                    self.assertEqual(baseline["repetition"], candidate["repetition"])
                    self.assertEqual(
                        conditions[baseline["condition_id"]]["manifest_sha256"],
                        conditions[candidate["condition_id"]]["manifest_sha256"],
                    )

    def test_principal_contrasts_include_own_policy_scaling_width_and_partition_controls(
        self,
    ):
        pairs = {tuple(pair) for pair in self.requirements("principal")["comparisons"]}

        for repetition in range(1, 4):
            run = lambda condition: f"r{repetition:03d}-{condition}"

            for profile in ("low", "moderate", "high"):
                for workers in (1, 2, 3):
                    self.assertIn(
                        (
                            run(f"{profile}-a-p{workers}-b1"),
                            run(f"{profile}-b-p{workers}-b1"),
                        ),
                        pairs,
                    )

                for policy in ("a", "b"):
                    for workers in (2, 3):
                        self.assertIn(
                            (
                                run(f"{profile}-{policy}-p1-b1"),
                                run(f"{profile}-{policy}-p{workers}-b1"),
                            ),
                            pairs,
                        )

            for profile in ("low", "high", "natural"):
                for policy in ("a", "b"):
                    self.assertIn(
                        (
                            run(f"{profile}-{policy}-p3-b1"),
                            run(f"{profile}-{policy}-p3-b4"),
                        ),
                        pairs,
                    )

            for policy in ("a", "b"):
                self.assertIn(
                    (run(f"high-{policy}-p3-k3"), run(f"high-{policy}-p3-b1")), pairs
                )

    def test_compute_pairs_include_both_existing_baselines_and_no_missing_policy_c(
        self,
    ):
        pairs = {
            tuple(pair)
            for pair in self.requirements("estimated-compute")["comparisons"]
        }

        for repetition in range(1, 4):
            for baseline in ("equal-count", "token-balanced"):
                self.assertIn(
                    (
                        f"r{repetition:03d}-{baseline}",
                        f"r{repetition:03d}-estimated-compute",
                    ),
                    pairs,
                )

    def test_combined_size_and_weak_scaling_require_same_workload_policy_partners(self):
        pairs = self.requirements("workload-scaling")["comparisons"]

        self.assertEqual(len(pairs), 15)
        for left, right in pairs:
            self.assertEqual(left.replace("-a-", "-b-"), right)

        self.assertEqual(sum("n500-" in left for left, _ in pairs), 6)
        self.assertEqual(sum("n1000-" in left for left, _ in pairs), 6)
        self.assertEqual(sum("n1500-" in left for left, _ in pairs), 3)

    def test_input_shape_reuses_the_existing_declared_contrasts(self):
        campaign, plan = self.frozen["input-shape"]
        read = lambda relative: read_json(campaign / relative)
        existing = input_volume_requirements(plan, read)

        current = required_comparisons(plan, read)

        self.assertEqual(current["comparisons"], existing["comparisons"])

    def test_pair_orientation_is_stable_when_frozen_lists_are_reordered(self):
        campaign, plan = self.frozen["principal"]
        reordered = deepcopy(plan)
        reordered["conditions"].reverse()
        reordered["order"].reverse()

        actual = required_comparisons(
            reordered, lambda relative: read_json(campaign / relative)
        )

        self.assertEqual(actual, self.requirements("principal"))

    def test_missing_or_duplicate_frozen_repetitions_cannot_shrink_required_evidence(
        self,
    ):
        campaign, original = self.frozen["principal"]

        for fault in ("missing", "duplicate"):
            with self.subTest(fault=fault):
                plan = deepcopy(original)

                if fault == "missing":
                    plan["order"].pop()
                else:
                    duplicate = dict(plan["order"][0], run_id="duplicate-run")
                    plan["order"].append(duplicate)

                with self.assertRaisesRegex(ValueError, "condition/repetition"):
                    required_comparisons(
                        plan, lambda relative: read_json(campaign / relative)
                    )

    def test_changed_controls_source_condition_and_condition_metadata_are_rejected(
        self,
    ):
        campaign, original = self.frozen["principal"]

        for fault in ("generation", "source", "metadata"):
            with self.subTest(fault=fault):
                plan = deepcopy(original)
                first = plan["conditions"][0]
                changed_path = first["config"]

                if fault == "source":
                    first["manifest_sha256"] = "f" * 64
                elif fault == "metadata":
                    first["gpu_workers"] = 2

                def read(relative):
                    value = read_json(campaign / relative)

                    if fault == "generation" and relative == changed_path:
                        value["generation"]["max_new_tokens"] = 128

                    return value

                with self.assertRaises(ValueError):
                    required_comparisons(plan, read)


if __name__ == "__main__":
    unittest.main()
