from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.workloads import (
    build_workloads,
    text_hash,
    validate_workload_manifest,
    workload_statistics,
)
from spark_llm_summarization.data.size_workloads import build_size_family
from spark_llm_summarization.artifacts import json_bytes
from spark_llm_summarization.experiments.runner import freeze_campaign
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.comparisons import (
    validate_comparisons,
    supporting_reports,
)

ROOT = Path(__file__).resolve().parents[2]


class SizeWorkloadsTests(unittest.TestCase):
    def setUp(self):
        self.config = load_config(ROOT / "configs/default.toml")
        self.index = {
            "format_version": 1,
            "metadata": {
                "dataset": {
                    k: self.config["dataset"][k]
                    for k in ("name", "config", "split", "revision")
                },
                "tokenizer": {
                    "name": self.config["model"]["name"],
                    "revision": self.config["model"]["revision"],
                    "packages": {},
                },
            },
            "records": [
                dict(
                    document_id=f"{s}_{i}",
                    source=s,
                    source_token_count=i * i + 100,
                    text_sha256=text_hash(f"{s}-{i}"),
                    reference_sha256=text_hash(f"ref-{s}-{i}"),
                )
                for s in ("GAO", "CRS")
                for i in range(1, 251)
            ],
        }
        selected = build_workloads(self.index, document_count=24)
        self.reference = selected["moderate"]
        self.calibration = selected["calibration"]
        self.family = build_size_family(
            self.index, self.reference, self.calibration, [12, 24, 36]
        )

    def test_family_is_source_only_seeded_disjoint_and_distribution_checked(self):
        self.assertEqual(
            self.family,
            build_size_family(
                self.index, self.reference, self.calibration, [36, 12, 24]
            ),
        )
        originals = {r["document_id"]: r for r in self.index["records"]}
        excluded = {r["text_sha256"] for r in self.calibration["documents"]}

        for n, manifest in self.family.items():
            validate_workload_manifest(manifest)

            self.assertEqual(len(manifest["documents"]), n)
            self.assertTrue(
                all(originals[r["document_id"]] == r for r in manifest["documents"])
            )
            self.assertFalse(
                excluded & {r["text_sha256"] for r in manifest["documents"]}
            )
            self.assertEqual(len({r["text_sha256"] for r in manifest["documents"]}), n)

        other = build_size_family(
            self.index, self.reference, self.calibration, [12, 24, 36], seed=7
        )

        self.assertNotEqual(
            self.family[12]["workload_family"]["id"], other[12]["workload_family"]["id"]
        )

    def test_invalid_sizes_changed_membership_and_calibration_leak_are_rejected(self):
        for sizes in ([1, 12], [12, 12], []):
            with self.assertRaises(ValueError):
                build_size_family(self.index, self.reference, self.calibration, sizes)

        changed = deepcopy(self.family[12])
        changed["documents"].reverse()

        with self.assertRaises(ValueError):
            validate_workload_manifest(changed)

        changed = deepcopy(self.reference)
        row = self.calibration["documents"][0]
        i = next(
            i
            for i, r in enumerate(changed["documents"])
            if r["source"] == row["source"]
        )
        changed["documents"][i] = row
        changed["statistics"] = workload_statistics(changed["documents"])

        with self.assertRaises(ValueError):
            build_size_family(self.index, changed, self.calibration, [12, 24])

    def make_group(self, kind):
        storage = {}
        conditions = []

        for n in (12, 24):
            p = n // 12 if kind == "weak_scaling" else 2
            for policy in ("equal_count", "token_balanced"):
                identifier = f"{policy}-{n}"
                cfg = deepcopy(self.config)
                cfg["execution"].update(
                    gpu_workers=p,
                    partitions=3 * p if kind == "weak_scaling" else 6,
                    partition_policy=policy,
                )
                storage[identifier + "-cfg"] = cfg
                storage[identifier + "-manifest"] = self.family[n]
                conditions.append(
                    dict(
                        id=identifier,
                        policy=policy,
                        gpu_workers=p,
                        partitions=cfg["execution"]["partitions"],
                        document_count=n,
                        source_tokens=self.family[n]["statistics"][
                            "total_source_tokens"
                        ],
                        manifest_sha256=f"member-{n}",
                        config=identifier + "-cfg",
                        manifest=identifier + "-manifest",
                    )
                )

        group = dict(id="example", kind=kind, conditions=[c["id"] for c in conditions])

        return storage, conditions, group

    def test_comparison_guards_keep_weak_scaling_separate_from_size_sweeps(self):
        for kind in ("weak_scaling", "workload_size"):
            store, conditions, group = self.make_group(kind)

            self.assertEqual(
                validate_comparisons([group], conditions, store.__getitem__), [group]
            )
            changed = deepcopy(conditions)
            changed[-1]["document_count"] += 1

            with self.assertRaises(ValueError):
                validate_comparisons([group], changed, store.__getitem__)

        store, conditions, group = self.make_group("weak_scaling")
        store[conditions[-1]["config"]]["batching"]["chunk_width"] = 2

        with self.assertRaises(ValueError):
            validate_comparisons([group], conditions, store.__getitem__)

    def test_weak_efficiency_uses_own_policy_baseline_and_partial_repeats_stay_partial(
        self,
    ):
        _, conditions, group = self.make_group("weak_scaling")
        rows = []

        for condition in conditions:
            duration = {
                ("equal_count", 1): 10,
                ("equal_count", 2): 12,
                ("token_balanced", 1): 8,
                ("token_balanced", 2): 8,
            }[condition["policy"], condition["gpu_workers"]]
            rows.append(
                dict(
                    condition_id=condition["id"],
                    policy=condition["policy"],
                    repetition=1,
                    state="success",
                    run_id=condition["id"],
                    complete_job_seconds=duration,
                    work={"generated_tokens": 20},
                    rouge_l_f1=0.3,
                )
            )

        plan = dict(conditions=conditions, comparisons=[group], repetitions=1)
        weak, _ = supporting_reports(plan, rows)

        self.assertTrue(weak[0]["complete"])
        self.assertTrue(
            all(
                r["documents_per_worker"] == 12 and r["partitions_per_worker"] == 3
                for series in weak[0]["series"]
                for r in series["repetitions"]
            )
        )
        self.assertEqual(weak[0]["series"][0]["by_gpu_count"]["2"]["median"], 10 / 12)
        self.assertEqual(weak[0]["series"][1]["by_gpu_count"]["2"]["median"], 1)
        weak, _ = supporting_reports(plan, rows[:-1])

        self.assertFalse(weak[0]["complete"])

    def test_size_net_effect_does_not_subtract_planning_twice(self):
        _, conditions, group = self.make_group("workload_size")
        rows = [
            dict(
                condition_id=c["id"],
                policy=c["policy"],
                repetition=1,
                state="success",
                run_id=c["id"],
                complete_job_seconds=10 if c["policy"] == "equal_count" else 9,
                work={"generated_tokens": 20},
                rouge_l_f1=0.3,
                driver_phases={
                    "partition_assignment": {
                        "seconds": 0.1 if c["policy"] == "equal_count" else 0.3,
                        "components_seconds": {
                            "sort_seconds": 0.1,
                            "greedy_assignment_seconds": 0.1,
                        },
                    }
                },
            )
            for c in conditions
        ]
        _, sizes = supporting_reports(
            dict(conditions=conditions, comparisons=[group], repetitions=1), rows
        )

        self.assertEqual(sizes[0]["points"][0]["net_seconds_saved"]["median"], 1)
        self.assertAlmostEqual(
            sizes[0]["points"][0]["repetitions"][0][
                "assignment_phase_difference_seconds"
            ],
            0.2,
        )

    def test_freeze_accepts_and_seals_typed_comparisons(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for n, manifest in self.family.items():
                (root / f"n{n}.json").write_bytes(json_bytes(manifest))

            (root / "calibration.json").write_bytes(json_bytes(self.calibration))
            lines = [
                "format_version=1",
                f'base_config="{ROOT / "configs/default.toml"}"',
                'purpose="benchmark"',
                "repetitions=3",
                "run_order_seed=42",
                'calibration_manifest="calibration.json"',
                "[exclusion_rules]",
                'external="Documented unrelated activity"',
            ]
            ids = []
            for n in (12, 24):
                for policy in ("equal_count", "token_balanced"):
                    identifier = f"{policy}-{n}"
                    ids.append(identifier)
                    lines += [
                        "[[conditions]]",
                        f'id="{identifier}"',
                        f'manifest="n{n}.json"',
                        f"gpu_workers={n//12}",
                        f"partitions={3*n//12}",
                        f'partition_policy="{policy}"',
                    ]

            lines += [
                "[[comparisons]]",
                'id="weak"',
                'kind="weak_scaling"',
                "conditions=" + str(ids).replace("'", '"'),
            ]
            (root / "spec.toml").write_text("\n".join(lines))
            plan = freeze_campaign(root / "spec.toml", root / "frozen")

            self.assertEqual(plan["comparisons"][0]["kind"], "weak_scaling")
            self.assertEqual(len(plan["order"]), 12)

    def test_checked_in_scaling_spec_shares_cells_and_freezes_reproducibly(self):
        family = build_size_family(
            self.index, self.reference, self.calibration, [16, 32, 48]
        )
        template = ROOT / "configs/experiments/workload-scaling.example.toml"

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            spec = root / "configs/experiments/workload-scaling.example.toml"
            spec.parent.mkdir(parents=True)
            spec.write_bytes(template.read_bytes())
            (root / "configs/local.toml").write_bytes(
                (ROOT / "configs/default.toml").read_bytes()
            )
            inputs = root / "data/processed"
            members = inputs / "workload-size-family"
            members.mkdir(parents=True)
            calibration = inputs / "workloads-development/calibration.json"
            calibration.parent.mkdir()
            calibration.write_bytes(json_bytes(self.calibration))
            for count, manifest in family.items():
                (members / f"n{count}.json").write_bytes(json_bytes(manifest))

            first = freeze_campaign(spec, root / "campaign")
            second = freeze_campaign(spec, root / "reproduced")

            self.assertEqual(first["campaign_id"], second["campaign_id"])
            self.assertEqual(first["files"], second["files"])
            self.assertEqual(first["order"], second["order"])
            self.assertEqual(len(first["conditions"]), 10)
            self.assertEqual(len(first["order"]), 30)
            conditions = {row["id"]: row for row in first["conditions"]}
            groups = {
                group["kind"]: set(group["conditions"])
                for group in first["comparisons"]
            }
            self.assertEqual(
                groups["workload_size"] & groups["weak_scaling"],
                {"n48-a-p3-b1", "n48-b-p3-b1"},
            )

            for identifier in groups["workload_size"]:
                condition = conditions[identifier]
                self.assertEqual(condition["gpu_workers"], 3)
                self.assertEqual(condition["partitions"], 12)

            for identifier in groups["weak_scaling"]:
                condition = conditions[identifier]
                workers = condition["gpu_workers"]
                self.assertEqual(condition["document_count"] / workers, 16)
                self.assertEqual(condition["partitions"] / workers, 4)

            report = summarize_campaign(root / "campaign")

            self.assertEqual(report["run_states"], dict(pending=30))
            self.assertEqual(report["strong_scaling"], [])
            self.assertFalse(report["weak_scaling"][0]["complete"])
            points = report["workload_size"][0]["points"]
            self.assertEqual(
                [point["document_count"] for point in points], [16, 32, 48]
            )
            self.assertTrue(
                all(point["net_seconds_saved"]["n"] == 0 for point in points)
            )
