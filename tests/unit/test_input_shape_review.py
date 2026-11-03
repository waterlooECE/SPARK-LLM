"""Keep input-shape review bounded and preserve calibration and benchmark schemas."""

import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.input_volume_review import (
    analyze_input_volume,
    analyze_input_volume_calibration,
)


MODULE = "spark_llm_summarization.experiments.input_volume_review"


def review_fixture(purpose="benchmark", kind="input_volume"):
    """Build small receipts while leaving physical run diagnostics to their own tests."""
    short_size, widths, repetitions, documents = 2000, (1, 16), 3, 48
    if purpose == "calibration":
        short_size, widths, repetitions, documents = 2048, (1, 2, 4, 6, 8), 1, 16

    shapes = {(short_size, width) for width in widths}
    shapes.update((short_size * width, 1) for width in widths)
    if kind == "scalar_chunk_size":
        shapes = {(size, 1) for size in (16384, 18000, 20000, 24000)}

    campaign_id = "fixture-input-shapes"
    runs, observations, configs = [], {}, {}
    for repetition in range(1, repetitions + 1):
        for size, width in sorted(shapes):
            identifier = f"r{repetition:03}-s{size}-b{width}"
            result = f"attempts/{identifier}/result"
            runs.append(
                dict(
                    run_id=identifier,
                    result=result,
                    worker_memory_peaks={
                        "worker-a": dict(
                            pytorch_peak_allocated_bytes=100,
                            pytorch_peak_reserved_bytes=200,
                        ),
                        "worker-b": dict(
                            pytorch_peak_allocated_bytes=150,
                            pytorch_peak_reserved_bytes=300,
                        ),
                    },
                )
            )
            observations[identifier] = dict(
                run_id=identifier,
                document_count=documents,
                gpu_workers=3,
                partitions=12,
                policy="token_balanced",
                repetition=repetition,
                chunk_width=width,
            )
            configs[f"{result}/resolved-config.json"] = dict(
                chunking=dict(max_source_tokens=size)
            )

    declarations = []
    for width in widths[1:]:
        declarations.extend(
            [
                (
                    "longer_input",
                    short_size * width,
                    (short_size, 1),
                    (short_size * width, 1),
                ),
                ("wider_batch", width, (short_size, 1), (short_size, width)),
                (
                    "equal_source_tokens",
                    short_size * width,
                    (short_size * width, 1),
                    (short_size, width),
                ),
            ]
        )

    if kind == "scalar_chunk_size":
        declarations = [
            ("longer_scalar_input", size, (16384, 1), (size, 1))
            for size in (18000, 20000, 24000)
        ]

    groups, comparisons = [], []
    for contrast_kind, level, baseline_shape, candidate_shape in declarations:
        pairs = []
        for repetition in range(1, repetitions + 1):
            baseline = f"r{repetition:03}-s{baseline_shape[0]}-b{baseline_shape[1]}"
            candidate = f"r{repetition:03}-s{candidate_shape[0]}-b{candidate_shape[1]}"
            pairs.append(
                dict(
                    repetition=repetition,
                    baseline=dict(run_id=baseline),
                    candidate=dict(run_id=candidate),
                    seconds_saved=10,
                    speedup=1.5,
                    processing_graph_equal=baseline_shape[0] == candidate_shape[0],
                )
            )
            comparisons.append(
                dict(
                    baseline_run=baseline,
                    candidate_run=candidate,
                    per_document=[dict(document_id="fixture-document")],
                )
            )

        group = dict(complete=True, repetitions=pairs)
        if kind == "scalar_chunk_size":
            group["source_tokens"] = level
        else:
            group.update(kind=contrast_kind, level=level)
        groups.append(group)

    report = dict(
        campaign_id=campaign_id,
        purpose=purpose,
        complete=True,
        run_states={"success": len(runs)},
        attempt_states={"success": len(runs)},
        runs=runs,
        attempts=[dict(run_id=run["run_id"]) for run in runs],
        **{kind: [dict(contrasts=groups)]},
    )
    quality = dict(
        campaign_id=campaign_id,
        purpose=purpose,
        runs=[dict(run_id=run["run_id"]) for run in runs],
        comparisons=comparisons,
        acceptance=dict(
            status="inconclusive",
            structural_validation="pass",
            required_comparisons=len(comparisons),
            assessed_comparisons=len(comparisons),
            comparisons=[
                {key: value for key, value in pair.items() if key != "per_document"}
                for pair in comparisons
            ],
        ),
    )
    plan = dict(campaign_id=campaign_id, purpose=purpose, repetitions=repetitions)
    return report, quality, plan, configs, observations


def write_fixture(root, fixture, directory="benchmark"):
    report, quality, plan, configs, _ = fixture
    campaign = root / "evidence" / directory
    raw_inputs = dict(configs, **{"plan.json": plan})
    for name, data in raw_inputs.items():
        path = campaign / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data))

    inputs = {name: file_sha256(campaign / name) for name in raw_inputs}
    for suffix, name, data in (
        ("export", "campaign-summary.json", report),
        ("quality", "quality-report.json", quality),
    ):
        output = root / f"{directory}-{suffix}"
        output.mkdir(exist_ok=True)
        (output / name).write_text(json.dumps(data))
        provenance = dict(
            purpose=report["purpose"],
            campaign_id=report["campaign_id"],
            complete=True,
            input_files=inputs,
            output_files={name: file_sha256(output / name)},
        )
        (output / "provenance.json").write_text(json.dumps(provenance))


class InputShapeReviewTests(unittest.TestCase):
    def review(self, root, fixture, purpose="benchmark", output=None):
        observations = fixture[-1]
        with mock.patch(
            f"{MODULE}.run_observation",
            side_effect=lambda _, run, __: dict(observations[run["run_id"]]),
        ):
            return analyze_input_volume(
                root, output or root / "review", purpose=purpose
            )

    def test_benchmark_keeps_groups_repetitions_quality_and_memory_maxima(self):
        fixture = review_fixture()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)

            data = self.review(root, fixture)

            self.assertEqual(data["purpose"], "benchmark")
            self.assertEqual(data["accepted_runs"], 9)
            self.assertEqual(data["document_count"], 48)
            self.assertEqual(data["repetitions_per_condition"], 3)
            self.assertEqual(
                data["contrasts"], fixture[0]["input_volume"][0]["contrasts"]
            )
            self.assertEqual(data["acceptance"], fixture[1]["acceptance"])
            self.assertEqual(data["acceptance"]["status"], "inconclusive")
            self.assertEqual(len(data["quality_comparisons"]), 9)
            self.assertTrue(
                all("per_document" not in pair for pair in data["quality_comparisons"])
            )
            self.assertTrue(
                all(
                    run["pytorch_peak_allocated_bytes"] == 150
                    for run in data["observations"]
                )
            )
            self.assertTrue(
                all(
                    run["pytorch_peak_reserved_bytes"] == 300
                    for run in data["observations"]
                )
            )

            output = root / "review"
            with (output / "runs.csv").open(newline="") as stream:
                self.assertEqual(len(list(csv.DictReader(stream))), 9)
            provenance = json.loads((output / "provenance.json").read_text())
            for name, digest in provenance["output_files"].items():
                self.assertEqual(file_sha256(output / name), digest)
            self.assertTrue(
                (output / "source/scripts/analyze_input_volume.py").is_file()
            )

    def test_calibration_entry_point_keeps_flattened_input_and_scalar_schemas(self):
        for kind, count, pairs in (
            ("input_volume", 9, 12),
            ("scalar_chunk_size", 4, 3),
        ):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture("calibration", kind)
                root = Path(temporary)
                write_fixture(root, fixture, "calibration")
                observations = fixture[-1]

                with mock.patch(
                    f"{MODULE}.run_observation",
                    side_effect=lambda _, run, __: dict(observations[run["run_id"]]),
                ):
                    data = analyze_input_volume_calibration(root, root / "review")

                self.assertEqual(data["purpose"], "calibration")
                self.assertEqual(data["accepted_runs"], count)
                self.assertEqual(data["repetitions_per_condition"], 1)
                self.assertEqual(len(data["contrasts"]), pairs)
                self.assertTrue(
                    all("baseline_run" in pair for pair in data["contrasts"])
                )
                self.assertTrue(
                    all("repetitions" not in pair for pair in data["contrasts"])
                )

    def test_rejects_incomplete_runs_contrasts_and_quality_coverage(self):
        for fault in (
            "complete",
            "run",
            "attempt",
            "contrast",
            "scored_pair",
            "decision",
            "score",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture()
                report, quality, _, _, _ = fixture
                if fault == "complete":
                    report["complete"] = False
                elif fault == "run":
                    report["runs"].pop()
                elif fault == "attempt":
                    report["attempts"].append(dict(run_id="extra-attempt"))
                elif fault == "contrast":
                    report["input_volume"][0]["contrasts"][0]["repetitions"].pop()
                elif fault == "scored_pair":
                    quality["comparisons"].pop()
                elif fault == "decision":
                    quality["acceptance"]["comparisons"].pop()
                else:
                    quality["runs"].pop()

                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaises(ValueError):
                    self.review(root, fixture)
                self.assertFalse((root / "review").exists())

    def test_rejects_wrong_purpose_and_unsupported_benchmark_scope(self):
        for fault in (
            "plan_purpose",
            "report_purpose",
            "quality_purpose",
            "repetitions",
            "scalar",
            "shape",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture()
                report, quality, plan, configs, _ = fixture
                if fault == "plan_purpose":
                    plan["purpose"] = "calibration"
                elif fault == "report_purpose":
                    report["purpose"] = "calibration"
                elif fault == "quality_purpose":
                    quality["purpose"] = "calibration"
                elif fault == "repetitions":
                    plan["repetitions"] = 1
                elif fault == "scalar":
                    report["scalar_chunk_size"] = report.pop("input_volume")
                else:
                    next(iter(configs.values()))["chunking"]["max_source_tokens"] = 2048

                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaises(ValueError):
                    self.review(root, fixture)

    def test_rejects_mismatched_execution_controls_or_repetition_partners(self):
        for field, value in (
            ("document_count", 16),
            ("gpu_workers", 2),
            ("partitions", 16),
            ("policy", "equal_count"),
            ("repetition", 2),
        ):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture()
                next(iter(fixture[-1].values()))[field] = value
                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaisesRegex(ValueError, "fixed execution controls"):
                    self.review(root, fixture)

        with tempfile.TemporaryDirectory() as temporary:
            fixture = review_fixture()
            pair = fixture[0]["input_volume"][0]["contrasts"][0]["repetitions"][0]
            pair["candidate"]["run_id"] = pair["candidate"]["run_id"].replace(
                "r001", "r002"
            )
            root = Path(temporary)
            write_fixture(root, fixture)

            with self.assertRaisesRegex(ValueError, "mismatched repetition partners"):
                self.review(root, fixture)

    def test_raw_inputs_are_checked_before_and_after_review(self):
        for during_review in (False, True):
            with (
                self.subTest(during_review=during_review),
                tempfile.TemporaryDirectory() as temporary,
            ):
                fixture = review_fixture()
                root = Path(temporary)
                write_fixture(root, fixture)
                raw_input = root / "evidence/benchmark/plan.json"

                def alter_input(*args):
                    raw_input.write_text(raw_input.read_text() + "\n")
                    return dict(fixture[-1][args[1]["run_id"]])

                if not during_review:
                    alter_input(None, fixture[0]["runs"][0])

                with mock.patch(f"{MODULE}.run_observation", side_effect=alter_input):
                    with self.assertRaisesRegex(
                        ValueError, "Altered raw input|Input changed during"
                    ):
                        analyze_input_volume(root, root / "review", purpose="benchmark")

    def test_refuses_output_under_retained_evidence_or_existing_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            fixture = review_fixture()
            root = Path(temporary)
            write_fixture(root, fixture)

            for output in (root / "benchmark-export", root / "evidence/new-review"):
                with (
                    self.subTest(output=output),
                    self.assertRaisesRegex(ValueError, "new review directory"),
                ):
                    self.review(root, fixture, output=output)

            with self.assertRaisesRegex(ValueError, "calibration or benchmark"):
                analyze_input_volume(root, root / "review", purpose="pilot")
