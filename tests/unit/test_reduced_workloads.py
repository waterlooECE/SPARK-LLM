"""Reduced inputs preserve complete sources and the declared workload controls."""

from collections import Counter
from copy import deepcopy
import json
from pathlib import Path
import unittest

from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.data.reduced_workloads import (
    build_reduced_workloads,
    check_weak_blocks,
    paired_half,
)
from spark_llm_summarization.data.workload_manifest import validate_workload_manifest


ROOT = Path(__file__).resolve().parents[2]
REDUCED = ROOT / "configs/workloads/reduced-500"


class ReducedWorkloadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.parents = {
            name: (ROOT / f"configs/workloads/large/{name}-1000.json").read_bytes()
            for name in ("low", "moderate", "high")
        }
        cls.parents.update(
            natural=(ROOT / "configs/workloads/af/af01.json").read_bytes(),
            weak=(ROOT / "configs/workloads/large/weak-3000.json").read_bytes(),
        )
        cls.manifests, cls.report = build_reduced_workloads(cls.parents)

    def test_replay_matches_every_tracked_manifest_without_changing_parents(self):
        before = dict(self.parents)
        replayed, report = build_reduced_workloads(self.parents)

        self.assertEqual(self.parents, before)
        self.assertEqual(report, self.report)
        self.assertEqual(replayed, self.manifests)
        self.assertEqual(len(replayed), 7)
        for name, manifest in replayed.items():
            with self.subTest(manifest=name):
                self.assertEqual(json_bytes(manifest), (REDUCED / name).read_bytes())
                validate_workload_manifest(manifest)

    def test_profiles_keep_complete_disjoint_sources_and_matched_volume(self):
        seen, totals = set(), []
        for name, target in (("low", 0.1), ("moderate", 0.5), ("high", 1.0)):
            parent = json.loads(self.parents[name])
            originals = {row["document_id"]: row for row in parent["documents"]}
            manifest = self.manifests[f"{name}-500.json"]
            rows, stats = manifest["documents"], manifest["statistics"]
            self.assertEqual(len(rows), 500)
            self.assertEqual(stats["source_counts"], {"GAO": 314, "CRS": 186})
            self.assertLessEqual(abs(stats["length_cv"] - target), 0.05)
            self.assertLessEqual(
                abs(
                    stats["total_source_tokens"]
                    / (parent["statistics"]["total_source_tokens"] / 2)
                    - 1
                ),
                0.01,
            )
            identities = {row["text_sha256"] for row in rows}
            self.assertFalse(seen & identities)
            seen.update(identities)
            totals.append(stats["total_source_tokens"])
            for row in rows:
                self.assertEqual(row, originals[row["document_id"]])

        self.assertLessEqual(max(totals) / min(totals) - 1, 0.02)

    def test_natural_subset_keeps_uniform_selection_and_original_af_records(self):
        parent = json.loads(self.parents["natural"])
        originals = {row["document_id"]: row for row in parent["documents"]}
        manifest = self.manifests["natural-500.json"]

        self.assertEqual(len(parent["documents"]), 1000)
        self.assertEqual(len(manifest["documents"]), 500)
        self.assertEqual(manifest["selection"]["method"], "uniform_without_replacement")
        self.assertEqual(manifest["selection"]["eligible_document_count"], 1000)
        self.assertNotIn("source_quotas", manifest["selection"])
        self.assertNotIn("source_pool_verification", manifest["selection"])
        self.assertEqual(
            manifest["reduction"]["sampling_population"], "parent_manifest"
        )
        for row in manifest["documents"]:
            self.assertEqual(row, originals[row["document_id"]])

    def test_weak_family_keeps_nested_prefixes_and_500_reports_per_gpu(self):
        full = self.manifests["weak-1500.json"]
        blocks = [full["documents"][start : start + 500] for start in (0, 500, 1000)]
        for size in (500, 1000, 1500):
            member = self.manifests[f"weak-{size}.json"]
            self.assertEqual(member["documents"], full["documents"][:size])
            self.assertEqual(member["workload_family"], full["workload_family"])

        self.assertEqual(blocks[0], self.manifests["high-500.json"]["documents"])
        self.assertEqual(
            [Counter(row["source"] for row in block) for block in blocks],
            [Counter(GAO=314, CRS=186)] * 3,
        )
        checks = check_weak_blocks(blocks, self.manifests["high-500.json"])
        self.assertTrue(checks["accepted"])
        self.assertEqual(checks["unique_sources"], 1500)

        wrong = deepcopy(blocks)
        wrong[1][0]["source_token_count"] *= 1000
        self.assertFalse(
            check_weak_blocks(wrong, self.manifests["high-500.json"])["accepted"]
        )
        duplicated = [blocks[0], blocks[0], blocks[2]]
        self.assertFalse(
            check_weak_blocks(duplicated, self.manifests["high-500.json"])["accepted"]
        )

    def test_pair_halving_rejects_odd_source_counts(self):
        rows = self.manifests["high-500.json"]["documents"]
        odd_source = [row for row in rows if row["source"] == "GAO"][:3]

        with self.assertRaisesRegex(ValueError, "even document counts per source"):
            paired_half(odd_source, seed=1, label="invalid")

    def test_parent_exclusions_cannot_be_lost_during_reduction(self):
        parents = dict(self.parents)
        changed = json.loads(parents["high"])
        changed["selection"]["previous_benchmark_text_hashes"].append(
            changed["documents"][0]["text_sha256"]
        )
        parents["high"] = json_bytes(changed)

        with self.assertRaises(ValueError):
            build_reduced_workloads(parents)


if __name__ == "__main__":
    unittest.main()
