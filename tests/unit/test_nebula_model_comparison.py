"""Test comparison gates with synthetic timings, without models or servers."""

import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.measurement.nebula_comparison import (
    driver_phases,
    frozen_cohort,
    prepare_comparison,
    require_completed,
)
from spark_llm_summarization.publication.nebula import SHAPES

ROOT = Path(__file__).resolve().parents[2]
MODULE = "spark_llm_summarization.measurement.nebula_comparison"


def write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, sort_keys=True) + "\n")


def frozen_fixture(root: Path, label: str, model: dict) -> Path:
    study = root / "studies" / label
    campaign = study / "input-shape"
    base = json.loads(
        (ROOT / "evidence/nebula-input-shape-1024/receipts.json").read_text()
    )
    template = base["r001-s2048-b1"]["config"]
    documents = [
        dict(
            document_id=f"report-{index}",
            source="synthetic-test",
            text_sha256=hashlib.sha256(f"source-{index}".encode()).hexdigest(),
            reference_sha256=hashlib.sha256(f"reference-{index}".encode()).hexdigest(),
            source_token_count=10553 + (217 if index == 0 else 0),
        )
        for index in range(500)
    ]
    manifest = campaign / "inputs/workload.json"
    write(manifest, dict(documents=documents))
    files = {"inputs/workload.json": file_sha256(manifest)}
    conditions, order = [], []
    for size, width in SHAPES:
        identifier = f"s{size}-b{width}"
        config = copy.deepcopy(template)
        config["model"].update(name=model["name"], revision=model["revision"])
        config["chunking"]["max_source_tokens"] = size
        config["batching"]["chunk_width"] = width
        name = f"inputs/{identifier}.json"
        write(campaign / name, config)
        files[name] = file_sha256(campaign / name)
        conditions.append(
            dict(
                id=identifier,
                config=name,
                config_sha256=files[name],
                manifest="inputs/workload.json",
                manifest_sha256=files["inputs/workload.json"],
            )
        )
        order.extend(
            dict(
                run_id=f"r{rep:03d}-{identifier}",
                condition_id=identifier,
                repetition=rep,
                order_index=len(order) + rep - 1,
            )
            for rep in (1, 2, 3)
        )

    write(
        campaign / "plan.json",
        dict(
            campaign_id=model["campaign_id"],
            purpose="benchmark",
            repetitions=3,
            order=order,
            conditions=conditions,
            files=files,
        ),
    )
    model["plan_sha256"] = file_sha256(campaign / "plan.json")
    return study


def measured_fixture(label: str, *_args) -> dict:
    rows = []
    for size, width in SHAPES:
        condition = f"s{size}-b{width}"
        baseline = condition == "s2048-b1"
        seconds = (
            (10 if baseline else 5) if label == "1.5B" else (100 if baseline else 20)
        )
        for rep in (1, 2, 3):
            rows.append(
                dict(
                    model=label,
                    run_id=f"r{rep:03d}-{condition}",
                    condition_id=condition,
                    repetition=rep,
                    complete_job_seconds=seconds,
                    summary_set_sha256=f"synthetic-{label}-{condition}",
                    rouge_l_f1=0.2,
                )
            )
    return dict(
        rows=rows,
        phases=[],
        quality=[],
        attempt_states={"success": 33},
        quality_verdict="inconclusive",
    )


class NebulaModelComparisonTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.protocol = json.loads(
            (ROOT / "configs/experiments/nebula/model-comparison.json").read_text()
        )
        self.small = frozen_fixture(self.root, "1.5B", self.protocol["models"]["1.5B"])
        self.large = frozen_fixture(self.root, "7B", self.protocol["models"]["7B"])
        self.protocol_path = self.root / "protocol.json"
        write(self.protocol_path, self.protocol)
        self.output = self.root / "results/comparison"

    def prepare(self, **kwargs):
        return prepare_comparison(
            self.root,
            self.protocol_path,
            self.small,
            self.root / "analysis-small",
            self.large,
            self.output,
            **kwargs,
        )

    def rebind_large(self, mutate):
        campaign = self.large / "input-shape"
        plan = json.loads((campaign / "plan.json").read_text())
        mutate(campaign, plan)
        write(campaign / "plan.json", plan)
        self.protocol["models"]["7B"]["plan_sha256"] = file_sha256(
            campaign / "plan.json"
        )
        write(self.protocol_path, self.protocol)

    @mock.patch(MODULE + ".completed_cohort", side_effect=measured_fixture)
    def test_completed_models_use_their_own_baselines(self, _completed):
        report = self.prepare(large_analysis=self.root / "analysis-large")
        wide = {
            row["model"]: row
            for row in report["runs"]
            if row["run_id"] == "r001-s2048-b15"
        }

        self.assertEqual(report["state"], "comparison_ready")
        self.assertEqual(report["accepted_timings"], 66)
        self.assertEqual(wide["1.5B"]["paired_speedup"], 2)
        self.assertEqual(wide["7B"]["paired_speedup"], 5)
        ratio = next(
            row
            for row in report["cross_model_ratios"]
            if row["condition_id"] == "s2048-b15"
        )
        self.assertEqual(ratio["large_to_small_median_job_ratio"], 4)
        self.assertEqual(
            report["quality_verdicts"], {"1.5B": "inconclusive", "7B": "inconclusive"}
        )

    @mock.patch(MODULE + ".completed_cohort", side_effect=measured_fixture)
    def test_preparation_does_not_read_or_publish_partial_large_results(
        self, completed
    ):
        write(
            self.large / "input-shape/attempts/partial/status.json", dict(success=False)
        )
        report = self.prepare()

        self.assertEqual(report["state"], "waiting_for_completed_7b_analysis")
        self.assertEqual(report["measured_models"], ["1.5B"])
        self.assertEqual(report["accepted_timings"], 33)
        self.assertEqual(report["cross_model_ratios"], [])
        self.assertFalse((self.output / "cross-model-ratios.csv").exists())
        self.assertEqual(completed.call_count, 1)

    def test_incomplete_or_structurally_failed_analysis_cannot_pass(self):
        cohort = frozen_cohort(
            self.small, self.protocol["models"]["1.5B"], self.protocol, {}
        )
        data = json.loads(
            (ROOT / "evidence/nebula-input-shape-1024/analysis.json").read_text()
        )
        runs = [dict(run_id=key) for key in cohort["runs"]]
        summary = dict(
            campaign_id=data["campaign_id"],
            complete=True,
            run_states={"success": 33},
            runs=runs,
        )
        plot = dict(campaign_id=data["campaign_id"], complete=True, runs=runs)
        quality = dict(
            campaign_id=data["campaign_id"],
            campaign_complete=True,
            unscored_runs=[],
            acceptance=data["acceptance"],
        )
        require_completed(summary, plot, quality, cohort, self.protocol)

        for fault in ("missing-run", "missing-pair", "failed-pair", "unscored"):
            with self.subTest(fault=fault):
                changed_plot, changed_quality = (
                    copy.deepcopy(plot),
                    copy.deepcopy(quality),
                )
                if fault == "missing-run":
                    changed_plot["runs"].pop()
                elif fault == "missing-pair":
                    changed_quality["acceptance"]["comparisons"].pop()
                elif fault == "failed-pair":
                    changed_quality["acceptance"]["comparisons"][0][
                        "structural_validation"
                    ] = "failed"
                else:
                    changed_quality["unscored_runs"] = ["r001-s2048-b1"]

                with self.assertRaisesRegex(ValueError, "full 33-run analysis"):
                    require_completed(
                        summary, changed_plot, changed_quality, cohort, self.protocol
                    )

    def test_rebound_execution_control_change_still_fails_matching(self):
        def mutate(campaign, plan):
            condition = plan["conditions"][0]
            path = campaign / condition["config"]
            config = json.loads(path.read_text())
            config["execution"]["cpu_threads"] = 2
            write(path, config)
            digest = file_sha256(path)
            plan["files"][condition["config"]] = digest
            condition["config_sha256"] = digest

        self.rebind_large(mutate)
        with self.assertRaisesRegex(ValueError, "execution controls differ"):
            self.prepare()
        self.assertFalse(self.output.exists())

    def test_rebound_reference_change_cannot_masquerade_as_matched_inputs(self):
        def mutate(campaign, plan):
            path = campaign / "inputs/workload.json"
            manifest = json.loads(path.read_text())
            manifest["documents"][0]["reference_sha256"] = "f" * 64
            write(path, manifest)
            digest = file_sha256(path)
            plan["files"]["inputs/workload.json"] = digest
            for condition in plan["conditions"]:
                condition["manifest_sha256"] = digest

        self.rebind_large(mutate)
        with self.assertRaisesRegex(ValueError, "Ordered sources, references"):
            self.prepare()

    def test_nested_driver_components_are_not_added_and_overlap_is_rejected(self):
        timing = dict(
            start_monotonic_ns=0,
            finish_monotonic_ns=5_000_000_000,
            complete_job_seconds=5,
            phases=dict(
                preparation=dict(
                    start_monotonic_ns=0,
                    finish_monotonic_ns=1_000_000_000,
                    seconds=1,
                    components_seconds=dict(nested=0.5),
                ),
                execution=dict(
                    start_monotonic_ns=1_000_000_000,
                    finish_monotonic_ns=5_000_000_000,
                    seconds=4,
                ),
            ),
        )
        self.assertEqual(sum(row["seconds"] for row in driver_phases(timing)), 5)

        timing["phases"]["execution"]["start_monotonic_ns"] = 0
        with self.assertRaisesRegex(ValueError, "overlap"):
            driver_phases(timing)

    def test_original_inputs_and_existing_outputs_cannot_be_overwritten(self):
        for output in (self.small / "new-output", self.root / "results/existing"):
            if output.name == "existing":
                output.mkdir(parents=True)
            with (
                self.subTest(output=output),
                self.assertRaisesRegex(ValueError, "new results directory"),
            ):
                prepare_comparison(
                    self.root,
                    self.protocol_path,
                    self.small,
                    self.root / "analysis-small",
                    self.large,
                    output,
                )

    def test_changed_frozen_input_bytes_are_rejected(self):
        path = self.large / "input-shape/inputs/s2048-b1.json"
        path.write_text(path.read_text() + " ")
        with self.assertRaisesRegex(ValueError, "Changed saved input"):
            self.prepare()
