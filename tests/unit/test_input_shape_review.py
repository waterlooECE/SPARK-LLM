"""Keep input-shape review bounded and preserve calibration and benchmark schemas."""

import csv
from collections import Counter
from copy import deepcopy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.experiments.input_volume_review import (
    analyze_input_volume,
    analyze_input_volume_calibration,
)
from spark_llm_summarization.experiments.study_diagnostics import checked_inputs
from tests.fixtures.input_shapes import add_retry, review_fixture, write_fixture


MODULE = "spark_llm_summarization.experiments.input_volume_review"


class InputShapeReviewTests(unittest.TestCase):
    def review(
        self,
        root,
        fixture,
        purpose="benchmark",
        output=None,
        *,
        benchmark_scope="retained",
    ):
        observations = fixture[-1]
        with mock.patch(
            f"{MODULE}.run_observation",
            side_effect=lambda _, run, __: dict(observations[run["run_id"]]),
        ):
            return analyze_input_volume(
                root,
                output or root / "review",
                purpose=purpose,
                benchmark_scope=benchmark_scope,
            )

    def test_retries_preserve_history_and_select_only_the_final_successful_result(self):
        cases = [
            ("benchmark", "input_volume", "retained", state)
            for state in ("failed", "interrupted", "excluded", "unfinished")
        ]
        cases.extend(
            [
                ("benchmark", "input_volume", "large-ladder", "failed"),
                ("calibration", "input_volume", "retained", "interrupted"),
                ("calibration", "scalar_chunk_size", "retained", "unfinished"),
            ]
        )
        for purpose, kind, scope, state in cases:
            with self.subTest(purpose=purpose, scope=scope, state=state):
                fixture = review_fixture(purpose, kind, benchmark_scope=scope)
                selected = add_retry(fixture, state)
                with tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    write_fixture(root, fixture, purpose)
                    campaign = root / "evidence" / purpose
                    before = {
                        path: file_sha256(path)
                        for path in campaign.rglob("*")
                        if path.is_file()
                    }

                    with self.assertRaises(ValueError):
                        checked_inputs(root, purpose, purpose=purpose)

                    data = self.review(
                        root, fixture, purpose=purpose, benchmark_scope=scope
                    )

                    observation = next(
                        run
                        for run in data["observations"]
                        if run["run_id"] == selected["run_id"]
                    )
                    self.assertEqual(observation["attempt_count"], 2)
                    self.assertEqual(observation["selected_result"], selected["result"])
                    self.assertEqual(data["accepted_runs"], len(fixture[0]["runs"]))
                    self.assertEqual(data["attempts"], fixture[0]["attempts"])
                    self.assertEqual(data["acceptance"], fixture[1]["acceptance"])
                    self.assertEqual(data["acceptance"]["status"], "inconclusive")
                    self.assertEqual(
                        data["retry_disclosures"],
                        [
                            dict(
                                run_id=selected["run_id"],
                                attempt="attempt-0002",
                                retried_outside_original_order=True,
                            )
                        ],
                    )
                    self.assertIn(
                        "outside the original randomized position",
                        data["interpretation"],
                    )
                    self.assertEqual(
                        {path: file_sha256(path) for path in before}, before
                    )
                    with (root / "review/runs.csv").open() as stream:
                        rows = list(csv.DictReader(stream))
                    row = next(
                        row for row in rows if row["run_id"] == selected["run_id"]
                    )
                    self.assertEqual(row["selected_result"], selected["result"])
                    self.assertEqual(row["attempt_count"], "2")

    def test_multiple_retries_keep_each_explicit_request_and_earlier_attempt(self):
        fixture = review_fixture()
        add_retry(fixture, "unfinished")
        selected = add_retry(fixture, "failed")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)

            data = self.review(root, fixture)

            self.assertEqual(data["attempts"], fixture[0]["attempts"])
            self.assertEqual(
                [row["attempt"] for row in data["retry_disclosures"]],
                ["attempt-0002", "attempt-0003"],
            )
            self.assertEqual(
                data["observations"][0]["selected_result"], selected["result"]
            )

    def test_retry_of_an_invalid_success_retains_the_revalidation_failure(self):
        fixture = review_fixture()
        selected = add_retry(fixture, "success")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)

            data = self.review(root, fixture)

            self.assertEqual(
                data["observations"][0]["selected_result"], selected["result"]
            )
            self.assertEqual(
                data["retry_disclosures"][0]["previous_attempt_revalidation_failure"],
                dict(
                    attempt="attempt-0001",
                    error="Previously accepted artifact was invalid",
                ),
            )

    def test_retry_review_rejects_hidden_history_and_mismatched_selections(self):
        for fault in (
            "not_explicit",
            "wrong_quality_result",
            "different_history",
            "missing_earlier_record",
            "missing_earlier_files",
            "unfinished_latest",
            "excluded_latest",
            "unexplained_success",
            "wrong_request",
            "duplicate_record",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture()
                selected = add_retry(
                    fixture, "success" if fault == "unexplained_success" else "failed"
                )
                report, quality, _, raw_inputs, _ = fixture
                latest = str(Path(selected["result"]).parent)
                request = raw_inputs[latest + "/request.json"]
                if fault == "not_explicit":
                    request["retried_outside_original_order"] = False
                elif fault == "wrong_quality_result":
                    quality["runs"][0]["result"] = (
                        report["attempts"][0]["path"] + "/result"
                    )
                elif fault == "different_history":
                    quality["attempts"].pop(0)
                elif fault in {"missing_earlier_record", "missing_earlier_files"}:
                    earlier = report["attempts"].pop(0)
                    quality["attempts"] = deepcopy(report["attempts"])
                    report["attempt_states"] = dict(
                        Counter(row["state"] for row in report["attempts"])
                    )
                    selected["attempt_count"] = 1
                    if fault == "missing_earlier_files":
                        for name in list(raw_inputs):
                            if name.startswith(earlier["path"] + "/"):
                                del raw_inputs[name]
                elif fault == "unfinished_latest":
                    del raw_inputs[latest + "/status.json"]
                elif fault == "excluded_latest":
                    raw_inputs[latest + "/exclusion.json"] = dict(reason="Excluded")
                elif fault == "unexplained_success":
                    del request["previous_attempt_revalidation_failure"]
                elif fault == "wrong_request":
                    request["campaign_id"] = "another-campaign"
                else:
                    report["attempts"].insert(0, deepcopy(report["attempts"][0]))
                    quality["attempts"] = deepcopy(report["attempts"])
                    report["attempt_states"] = dict(
                        Counter(row["state"] for row in report["attempts"])
                    )
                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaises(ValueError):
                    self.review(root, fixture)

                self.assertFalse((root / "review").exists())

    def test_a_new_attempt_during_review_invalidates_the_output(self):
        fixture = review_fixture()
        selected = add_retry(fixture)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)
            campaign = root / "evidence/benchmark"

            def add_unreported_attempt(_, run, __):
                path = (
                    campaign
                    / "attempts"
                    / selected["run_id"]
                    / "attempt-0003/request.json"
                )
                path.parent.mkdir(exist_ok=True)
                path.write_text("{}")
                return dict(fixture[-1][run["run_id"]])

            with (
                mock.patch(
                    f"{MODULE}.run_observation", side_effect=add_unreported_attempt
                ),
                self.assertRaisesRegex(ValueError, "Input changed during"),
            ):
                analyze_input_volume(root, root / "review", purpose="benchmark")

            self.assertFalse((root / "review/provenance.json").exists())

    def test_retry_inputs_cannot_be_altered_or_omitted_from_provenance(self):
        for fault in ("altered", "unreported_attempt", "omitted_history"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture()
                add_retry(fixture)
                root = Path(temporary)
                write_fixture(root, fixture)
                campaign = root / "evidence/benchmark"
                earlier = fixture[0]["attempts"][0]["path"]
                if fault == "altered":
                    path = campaign / earlier / "status.json"
                    path.write_text(path.read_text() + "\n")
                elif fault == "unreported_attempt":
                    path = (
                        campaign
                        / earlier.replace("attempt-0001", "attempt-0003")
                        / "request.json"
                    )
                    path.parent.mkdir()
                    path.write_text("{}")
                else:
                    for directory in ("benchmark-export", "benchmark-quality"):
                        path = root / directory / "provenance.json"
                        data = json.loads(path.read_text())
                        del data["input_files"][earlier + "/status.json"]
                        path.write_text(json.dumps(data))

                with self.assertRaises(ValueError):
                    self.review(root, fixture)

                self.assertFalse((root / "review").exists())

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

    def test_larger_ladder_requires_explicit_scope_and_keeps_all_declared_pairs(self):
        fixture = review_fixture(benchmark_scope="large-ladder")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)

            with self.assertRaises(ValueError):
                self.review(root, fixture)

            data = self.review(root, fixture, benchmark_scope="large-ladder")

            self.assertEqual(data["benchmark_scope"], "large-ladder")
            self.assertEqual(data["document_count"], 500)
            self.assertEqual(data["accepted_runs"], 33)
            self.assertEqual(len(data["quality_comparisons"]), 45)
            self.assertEqual(data["acceptance"]["status"], "inconclusive")
            self.assertEqual(len(data["contrasts"]), 15)
            self.assertNotIn("unmatched_batch_widths", data)
            self.assertFalse(
                any(
                    contrast["kind"] == "equal_source_tokens"
                    and contrast["level"] == 32768
                    for contrast in data["contrasts"]
                )
            )

    def test_nebula_ladder_requires_one_gpu_and_keeps_the_full_comparison_design(self):
        fixture = review_fixture(benchmark_scope="nebula-ladder")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)
            with self.assertRaises(ValueError):
                self.review(root, fixture, benchmark_scope="large-ladder")

            data = self.review(root, fixture, benchmark_scope="nebula-ladder")
            self.assertEqual(data["benchmark_scope"], "nebula-ladder")
            self.assertEqual(data["document_count"], 500)
            self.assertEqual(data["accepted_runs"], 33)
            self.assertEqual(len(data["quality_comparisons"]), 45)
            self.assertTrue(
                all(row["gpu_workers"] == 1 for row in data["observations"])
            )
            self.assertEqual(data["acceptance"]["status"], "inconclusive")

            next(iter(fixture[-1].values()))["gpu_workers"] = 3
            with self.assertRaisesRegex(ValueError, "fixed execution controls"):
                self.review(
                    root,
                    fixture,
                    output=root / "mixed",
                    benchmark_scope="nebula-ladder",
                )

    def test_main_ladder_rejects_unmatched_widths_and_wrong_shape_declarations(self):
        for fault in (
            "unmatched_plan",
            "unmatched_report",
            "wrong_width",
            "wrong_shapes",
            "float_width",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture(benchmark_scope="large-ladder")
                report, _, plan, _, _ = fixture
                if fault == "unmatched_plan":
                    plan["comparisons"][0]["unmatched_batch_widths"] = [16]
                elif fault == "unmatched_report":
                    report["input_volume"][0]["unmatched_batch_widths"] = [16]
                elif fault == "wrong_width":
                    report["input_volume"][0]["unmatched_batch_widths"] = [15]
                elif fault == "float_width":
                    plan["comparisons"][0]["unmatched_batch_widths"] = [16.0]
                else:
                    report["input_volume"][0]["chunk_widths"].remove(15)
                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaisesRegex(ValueError, "unmatched-width declarations"):
                    self.review(root, fixture, benchmark_scope="large-ladder")

    def test_larger_ladder_rejects_wrong_shape_partners_even_if_quality_matches(self):
        fixture = review_fixture(benchmark_scope="large-ladder")
        report, quality, _, _, _ = fixture
        extra = next(
            contrast
            for contrast in report["input_volume"][0]["contrasts"]
            if contrast["kind"] == "wider_batch" and contrast["level"] == 15
        )
        extra["repetitions"][0]["baseline"]["run_id"] = "r001-s2048-b8"
        for decisions in (quality["comparisons"], quality["acceptance"]["comparisons"]):
            next(
                pair for pair in decisions if pair["candidate_run"] == "r001-s2048-b15"
            )["baseline_run"] = "r001-s2048-b8"

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture)

            with self.assertRaisesRegex(ValueError, "declared shape partners"):
                self.review(root, fixture, benchmark_scope="large-ladder")

    def test_larger_ladder_rejects_changed_graphs_and_observation_counts(self):
        for fault in (
            "graph",
            "documents",
            "old_document_count",
            "run",
            "fake_scalar_contrast",
            "width_sixteen",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                fixture = review_fixture(benchmark_scope="large-ladder")
                if fault == "graph":
                    extra = next(
                        contrast
                        for contrast in fixture[0]["input_volume"][0]["contrasts"]
                        if contrast["kind"] == "wider_batch" and contrast["level"] == 15
                    )
                    extra["repetitions"][0]["processing_graph_equal"] = False
                elif fault == "documents":
                    next(iter(fixture[-1].values()))["document_count"] = 48
                elif fault == "old_document_count":
                    next(iter(fixture[-1].values()))["document_count"] = 1000
                elif fault == "fake_scalar_contrast":
                    extra = next(
                        contrast
                        for contrast in fixture[0]["input_volume"][0]["contrasts"]
                        if contrast["kind"] == "wider_batch" and contrast["level"] == 15
                    )
                    extra.update(kind="equal_source_tokens", level=32768)
                elif fault == "width_sixteen":
                    fixture[-1]["r001-s2048-b15"]["chunk_width"] = 16
                else:
                    fixture[0]["runs"].pop()
                root = Path(temporary)
                write_fixture(root, fixture)

                with self.assertRaises(ValueError):
                    self.review(root, fixture, benchmark_scope="large-ladder")

    def test_benchmark_scope_rejects_unknown_names_and_calibration_use(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for purpose, scope in (
                ("benchmark", "unknown"),
                ("benchmark", "large-endpoint"),
                ("calibration", "large-ladder"),
            ):
                with self.subTest(purpose=purpose, scope=scope):
                    with self.assertRaisesRegex(
                        ValueError, "supported benchmark scope"
                    ):
                        analyze_input_volume(
                            root,
                            root / "review",
                            purpose=purpose,
                            benchmark_scope=scope,
                        )

    def test_cli_forwards_the_explicit_benchmark_scope(self):
        script = Path(__file__).resolve().parents[2] / "scripts/analyze_input_volume.py"
        argv = [
            str(script),
            "--analysis-root",
            "input",
            "--output",
            "output",
            "--purpose",
            "benchmark",
            "--benchmark-scope",
            "large-ladder",
        ]
        with (
            mock.patch("sys.argv", argv),
            mock.patch(
                f"{MODULE}.analyze_input_volume", return_value={"accepted_runs": 33}
            ) as analyze,
            redirect_stdout(io.StringIO()),
        ):
            runpy.run_path(str(script), run_name="__main__")

        analyze.assert_called_once_with(
            Path("input"),
            Path("output"),
            purpose="benchmark",
            benchmark_scope="large-ladder",
            campaign=None,
            export=None,
            quality=None,
        )

    def test_cli_reviews_the_prepared_input_shape_layout_without_rearranging_files(self):
        fixture = review_fixture(benchmark_scope="large-ladder")
        script = Path(__file__).resolve().parents[2] / "scripts/analyze_input_volume.py"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_fixture(root, fixture, "input-shape")
            campaign = root / "prepared-instance/input-shape"
            campaign.parent.mkdir()
            (root / "evidence/input-shape").rename(campaign)
            analysis = root / "study-analysis/instance/exported"
            analysis.mkdir(parents=True)
            export = analysis / "input-shape-export"
            quality = analysis / "input-shape-quality"
            (root / "input-shape-export").rename(export)
            (root / "input-shape-quality").rename(quality)
            before = {
                path: file_sha256(path)
                for directory in (campaign, export, quality)
                for path in directory.rglob("*")
                if path.is_file()
            }
            output = root / "shape-review"
            argv = [
                str(script),
                "--campaign", str(campaign),
                "--export", str(export),
                "--quality", str(quality),
                "--output", str(output),
                "--purpose", "benchmark",
                "--benchmark-scope", "large-ladder",
            ]

            with (
                mock.patch("sys.argv", argv),
                mock.patch(
                    f"{MODULE}.run_observation",
                    side_effect=lambda selected, run, _: dict(
                        fixture[-1][run["run_id"]]
                    ),
                ) as observe,
                redirect_stdout(io.StringIO()),
            ):
                runpy.run_path(str(script), run_name="__main__")

            data = json.loads((output / "analysis.json").read_text())
            self.assertEqual(data["accepted_runs"], 33)
            self.assertEqual(len(data["quality_comparisons"]), 45)
            self.assertEqual(data["acceptance"]["status"], "inconclusive")
            self.assertTrue(
                all(
                    call.args[0] == campaign.resolve()
                    for call in observe.call_args_list
                )
            )
            self.assertEqual(
                {path: file_sha256(path) for path in before}, before
            )
            provenance = json.loads((output / "provenance.json").read_text())
            self.assertEqual(
                provenance["quality_report_sha256"],
                file_sha256(quality / "quality-report.json"),
            )

    def test_explicit_inputs_reject_mixed_evidence_and_outputs_inside_inputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            fixture = review_fixture()
            write_fixture(root, fixture, "input-shape")
            inputs = dict(
                campaign=root / "evidence/input-shape",
                export=root / "input-shape-export",
                quality=root / "input-shape-quality",
            )

            for directory in inputs.values():
                with self.subTest(directory=directory), self.assertRaisesRegex(
                    ValueError, "new review directory"
                ):
                    analyze_input_volume(
                        None, directory / "review", purpose="benchmark", **inputs
                    )

            provenance_path = inputs["quality"] / "provenance.json"
            provenance = json.loads(provenance_path.read_text())
            provenance["input_files"]["plan.json"] = "0" * 64
            provenance_path.write_text(json.dumps(provenance))

            with self.assertRaisesRegex(ValueError, "different raw evidence"):
                analyze_input_volume(
                    None, root / "review", purpose="benchmark", **inputs
                )
            self.assertFalse((root / "review").exists())

    def test_explicit_inputs_must_be_supplied_together(self):
        with self.assertRaisesRegex(ValueError, "directories together"):
            analyze_input_volume(None, Path("review"), campaign=Path("campaign"))

        with self.assertRaisesRegex(ValueError, "analysis root or explicit"):
            analyze_input_volume(None, Path("review"))

        script = Path(__file__).resolve().parents[2] / "scripts/analyze_input_volume.py"
        argv = [str(script), "--campaign", "input", "--output", "output"]
        with (
            mock.patch("sys.argv", argv),
            mock.patch(f"{MODULE}.analyze_input_volume") as analyze,
            mock.patch("sys.stderr", io.StringIO()),
            self.assertRaises(SystemExit) as error,
        ):
            runpy.run_path(str(script), run_name="__main__")

        self.assertEqual(error.exception.code, 2)
        analyze.assert_not_called()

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
                report, quality, plan, raw_inputs, _ = fixture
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
                    next(iter(raw_inputs.values()))["chunking"]["max_source_tokens"] = (
                        2048
                    )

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
