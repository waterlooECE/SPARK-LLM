"""Check the offline layer; existing campaign tests cover raw-trace validation."""

from copy import deepcopy
from contextlib import redirect_stderr, redirect_stdout
import csv
import fcntl
import io
import json
import math
from pathlib import Path
import runpy
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

from rouge_score.rouge_scorer import RougeScorer
from rouge_score.scoring import Score

from spark_llm_summarization.artifacts import digest, file_sha256, json_bytes, read_json
from spark_llm_summarization.config import load_config
from spark_llm_summarization.measurement.quality import score_summaries
from spark_llm_summarization.measurement.summary_validation import validate_summaries


MODULE = "spark_llm_summarization.measurement.summary_validation"
ROOT = Path(__file__).resolve().parents[2]


class SummaryValidationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.campaign = self.root / "study" / "principal"
        self.campaign.mkdir(parents=True)
        self.output = self.root / "quality"
        self.plan = dict(
            campaign_id="a" * 20,
            purpose="benchmark",
            files={},
            conditions=[
                dict(
                    id=name, pair_key="matched", scaling_key=name,
                    config=name + ".json",
                )
                for name in ("a", "b")
            ],
            order=[dict(run_id="run-" + name) for name in ("a", "b")],
        )
        self.save_plan()
        self.report = dict(
            complete=True,
            run_states={"success": 2},
            attempts=[],
            runs=[],
            policy_comparisons=[
                dict(repetitions=[
                    dict(equal_count_run="run-a", token_balanced_run="run-b")
                ])
            ],
            strong_scaling=[],
        )

        for name in ("a", "b"):
            config = load_config(ROOT / "configs/default.toml")
            config["execution"]["partition_policy"] = (
                "equal_count" if name == "a" else "token_balanced"
            )
            self.save(self.campaign / (name + ".json"), config)
            result = self.campaign / "attempts" / name / "result"
            result.mkdir(parents=True)
            documents = [
                dict(
                    document_id=identifier,
                    text="Source " + identifier,
                    reference_summary="The agency reports lower costs.",
                )
                for identifier in ("one", "two")
            ]
            summaries = [
                dict(document_id=row["document_id"], summary=row["reference_summary"])
                for row in documents
            ]
            manifest = dict(
                documents=[
                    dict(
                        document_id=row["document_id"],
                        source_token_count=10,
                        text_sha256=digest(row["text"].encode()),
                        reference_sha256=digest(row["reference_summary"].encode()),
                    )
                    for row in documents
                ]
            )
            for filename, value in (
                ("corpus.json", documents),
                ("summaries.json", summaries),
                ("input-manifest.json", manifest),
            ):
                self.save(result / filename, value)

            self.save_scores(name)
            self.report["runs"].append(
                dict(
                    run_id="run-" + name,
                    condition_id=name,
                    repetition=1,
                    state="success",
                    result=str(result.relative_to(self.campaign)),
                    work=dict(generated_tokens=20, chunk_calls=2),
                )
            )

        validator = patch(MODULE + ".summarize_campaign", return_value=self.report)
        self.validator = validator.start()
        self.addCleanup(validator.stop)

    def save(self, path, value):
        path.write_bytes(json_bytes(value))

    def save_plan(self):
        content = json_bytes(self.plan)
        (self.campaign / "plan.json").write_bytes(content)
        (self.campaign / "plan.sha256").write_text(digest(content))

    def result(self, name):
        return self.campaign / "attempts" / name / "result"

    def save_scores(self, name):
        result = self.result(name)
        documents = read_json(result / "corpus.json")
        summaries = read_json(result / "summaries.json")
        self.save(result / "quality.json", score_summaries(documents, summaries))
        self.save(
            result / "accepted.json",
            dict(summaries={
                row["document_id"]: digest(row["summary"].encode())
                for row in summaries
            }),
        )

    def save_requirements(self, pairs=None):
        path = self.root / "requirements.json"
        self.save(path, dict(
            format_version=1,
            name="matched-output-preservation",
            campaign_id=self.plan["campaign_id"],
            policy="identical_summary_text",
            comparisons=pairs if pairs is not None else [["run-a", "run-b"]],
        ))

        return path

    def test_identical_outputs_reuse_scores_and_preserve_every_input_byte_offline(self):
        before = {
            str(path): file_sha256(path)
            for path in self.campaign.rglob("*") if path.is_file()
        }
        with patch.object(
            socket.socket, "connect", side_effect=AssertionError("network")
        ):
            report = validate_summaries(self.campaign, self.output)

        self.validator.assert_called_once_with(self.campaign)
        metric_metadata = report["metrics"]
        self.assertEqual(metric_metadata["unique_source_reference_summary_triples"], 2)
        comparison = report["comparisons"][0]
        self.assertEqual(comparison["output_preservation"], "identical_text")
        self.assertEqual(report["comparisons"][0]["changed_documents"], 0)
        self.assertEqual(report["runs"][0]["mean"]["rouge2"]["fmeasure"], 1)
        self.assertEqual(report["factual_consistency"], "not_assessed")
        self.assertNotIn("acceptance", report)
        after = {
            str(path): file_sha256(path)
            for path in self.campaign.rglob("*") if path.is_file()
        }
        self.assertEqual(before, after)
        with (self.output / "documents.csv").open(newline="") as stream:
            self.assertEqual(len(list(csv.DictReader(stream))), 4)

        provenance = read_json(self.output / "provenance.json")
        for name, checksum in provenance["output_files"].items():
            self.assertEqual(file_sha256(self.output / name), checksum)

        saved_command = self.output / "source/scripts/validate_summaries.py"
        self.assertTrue(saved_command.is_file())

    def test_policy_c_placement_evidence_preserves_matched_summary_controls(self):
        candidate = read_json(self.campaign / "b.json")
        candidate["execution"]["partition_policy"] = "estimated_compute"
        candidate["compute_cost"] = dict(model={"placement": "model"}, screen={})
        self.save(self.campaign / "b.json", candidate)
        requirements = self.save_requirements()

        for policy in ("equal_count", "token_balanced"):
            with self.subTest(baseline=policy):
                baseline = read_json(self.campaign / "a.json")
                baseline["execution"]["partition_policy"] = policy
                self.save(self.campaign / "a.json", baseline)

                report = validate_summaries(
                    self.campaign, self.root / policy, requirements=requirements
                )

                self.assertEqual(report["acceptance"]["status"], "pass")
                self.assertEqual(
                    report["acceptance"]["comparisons"][0]["controls_basis"],
                    "pair_key",
                )

    def test_policy_c_still_rejects_changed_inference_controls(self):
        requirements = self.save_requirements()
        original = read_json(self.campaign / "b.json")

        for section, field, value in (
            ("prompts", "chunk", "Changed prompt"),
            ("generation", "max_new_tokens", 128),
            ("chunking", "max_source_tokens", 4096),
            ("batching", "chunk_width", 2),
        ):
            with self.subTest(section=section):
                candidate = deepcopy(original)
                candidate["execution"]["partition_policy"] = "estimated_compute"
                candidate["compute_cost"] = dict(model={}, screen={})
                candidate[section][field] = value
                self.save(self.campaign / "b.json", candidate)

                report = validate_summaries(
                    self.campaign, self.root / section, requirements=requirements
                )

                decision = report["acceptance"]["comparisons"][0]
                self.assertEqual(decision["structural_validation"], "fail")
                self.assertIn("fixed summarization controls", decision["reason"])

    def test_changed_outputs_report_paired_declines_without_a_quality_pass_claim(self):
        path = self.result("b") / "summaries.json"
        summaries = read_json(path)
        summaries[0]["summary"] = "Unrelated bananas."
        self.save(path, summaries)
        self.save_scores("b")
        self.report["runs"][1]["work"]["generated_tokens"] = 18

        report = validate_summaries(self.campaign, self.output)
        comparison = report["comparisons"][0]

        self.assertEqual(comparison["changed_documents"], 1)
        self.assertEqual(comparison["output_preservation"], "changed_text")
        self.assertEqual(comparison["f1_differences"]["rouge2"]["mean"], -0.5)
        self.assertEqual(comparison["work_difference"]["generated_tokens"], -2)
        self.assertEqual(comparison["work_difference"]["merge_calls"], 0)
        self.assertNotIn("quality_pass", comparison)

    def test_duplicate_or_missing_records_are_rejected_before_scoring(self):
        for filename, key in (
            ("corpus.json", None),
            ("summaries.json", None),
            ("input-manifest.json", "documents"),
            ("quality.json", "per_document"),
        ):
            path = self.result("a") / filename
            original = read_json(path)
            for duplicate in (False, True):
                with self.subTest(filename=filename, duplicate=duplicate):
                    altered = deepcopy(original)
                    rows = altered[key] if key else altered
                    if duplicate:
                        rows.append(deepcopy(rows[0]))
                    else:
                        rows.pop()

                    self.save(path, altered)

                    with self.assertRaises(ValueError):
                        validate_summaries(self.campaign, self.output)

                    self.assertFalse(self.output.exists())
            self.save(path, original)

    def test_altered_summary_hashes_and_invalid_campaign_evidence_are_rejected(self):
        path = self.result("a") / "summaries.json"
        original = read_json(path)
        changed = deepcopy(original)
        changed[0]["summary"] = "Changed text"
        self.save(path, changed)

        with self.assertRaisesRegex(ValueError, "accepted output hashes"):
            validate_summaries(self.campaign, self.output)

        self.save(path, original)
        self.report["runs"][0]["state"] = "invalid"

        with self.assertRaisesRegex(ValueError, "invalid accepted evidence"):
            validate_summaries(self.campaign, self.output)

        self.assertFalse(self.output.exists())

    def test_declared_execution_pairs_receive_per_document_rouge_comparisons(self):
        self.report["policy_comparisons"] = []
        self.report["execution_policy_comparisons"] = [
            dict(repetitions=[dict(
                baseline=dict(run_id="run-a"), candidate=dict(run_id="run-b")
            )])
        ]
        self.plan["comparisons"] = [dict(
            id="execution", kind="execution_policy", conditions=["a", "b"]
        )]
        self.save_plan()

        report = validate_summaries(self.campaign, self.output)

        self.assertEqual(len(report["comparisons"]), 1)
        self.assertEqual(report["comparisons"][0]["output_preservation"], "identical_text")

    def test_unscored_states_remain_explicit_and_cannot_supply_comparisons(self):
        self.report["policy_comparisons"] = []
        self.report["complete"] = False
        self.report["runs"][1]["state"] = "excluded"
        self.report["run_states"] = dict(success=1, excluded=1)

        with self.assertRaisesRegex(ValueError, "unaccepted or unknown"):
            validate_summaries(
                self.campaign, self.output, comparisons=[("run-a", "run-b")]
            )

        report = validate_summaries(self.campaign, self.output)

        self.assertFalse(report["campaign_complete"])
        self.assertEqual(len(report["runs"]), 1)
        self.assertEqual(report["unscored_runs"][0]["state"], "excluded")

    def test_declared_extension_pair_requires_matching_repetition_and_content(self):
        self.report["policy_comparisons"] = []
        self.plan["conditions"][1]["pair_key"] = "different"
        self.save_plan()
        pair = [("run-a", "run-b")]

        with self.assertRaisesRegex(ValueError, "frozen matched comparison"):
            validate_summaries(self.campaign, self.output, comparisons=pair)

        self.plan["comparisons"] = [dict(conditions=["a", "b"])]
        self.save_plan()
        report = validate_summaries(self.campaign, self.output, comparisons=pair)

        self.assertEqual(len(report["comparisons"]), 1)
        self.output = self.root / "quality-after-change"
        self.report["runs"][1]["repetition"] = 2

        with self.assertRaisesRegex(ValueError, "same paired repetition"):
            validate_summaries(self.campaign, self.output, comparisons=pair)

        self.report["runs"][1]["repetition"] = 1
        path = self.result("b") / "corpus.json"
        documents = read_json(path)
        documents[0]["text"] = "A different source"
        self.save(path, documents)
        path = self.result("b") / "input-manifest.json"
        manifest = read_json(path)
        manifest["documents"][0]["text_sha256"] = digest(documents[0]["text"].encode())
        self.save(path, manifest)

        with self.assertRaisesRegex(ValueError, "source/reference content differs"):
            validate_summaries(self.campaign, self.output, comparisons=pair)

    def test_active_writers_and_unsafe_outputs_are_rejected(self):
        status = self.campaign.parent / "status.json"
        self.save(status, dict(state="running"))

        with self.assertRaisesRegex(ValueError, "running study"):
            validate_summaries(self.campaign, self.output)

        status.unlink()
        with (self.campaign / ".runner.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaisesRegex(ValueError, "Another runner"):
                validate_summaries(self.campaign, self.output)

        for output in (self.campaign / "derived", self.root):
            with (
                self.subTest(output=output),
                self.assertRaises((ValueError, FileExistsError)),
            ):
                validate_summaries(self.campaign, output)

        self.validator.assert_not_called()

    def test_invalid_metric_results_or_changes_during_scoring_are_not_published(self):
        bad = {name: Score(math.nan, 1, 1) for name in ("rouge1", "rouge2")}
        with patch.object(RougeScorer, "score", return_value=bad):
            with self.assertRaisesRegex(ValueError, "nonfinite"):
                validate_summaries(self.campaign, self.output)

        real_score = RougeScorer.score

        def changing_score(scorer, reference, summary):
            (self.campaign / "writer-change.txt").write_text("changed")
            return real_score(scorer, reference, summary)

        with patch.object(RougeScorer, "score", changing_score):
            with self.assertRaisesRegex(ValueError, "changed during validation"):
                validate_summaries(self.campaign, self.output)

        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".summary-validation-*")), [])

    def test_required_identical_pairs_pass_without_claiming_campaign_completion(self):
        requirements = self.save_requirements()
        self.report["complete"] = False
        self.report["run_states"]["pending"] = 1
        self.report["runs"].append(dict(run_id="later", state="pending"))
        self.plan["order"].append(dict(run_id="later"))
        self.save_plan()

        report = validate_summaries(
            self.campaign, self.output, requirements=requirements
        )

        check = report["acceptance"]
        self.assertEqual(check["status"], "pass")
        self.assertEqual(check["structural_validation"], "pass")
        self.assertEqual(check["relative_output_preservation"], "pass")
        self.assertEqual(check["assessed_comparisons"], 1)
        self.assertFalse(report["campaign_complete"])
        self.assertEqual(report["factual_consistency"], "not_assessed")
        self.assertEqual(
            (self.output / "requirements.json").read_bytes(), requirements.read_bytes()
        )
        self.assertEqual(check["requirements_sha256"], file_sha256(requirements))

        reproduced = self.root / "reproduced"
        validate_summaries(
            self.campaign, reproduced, requirements=self.output / "requirements.json"
        )
        for name in ("quality-report.json", "quality-report.md", "documents.csv"):
            self.assertEqual(
                (self.output / name).read_bytes(), (reproduced / name).read_bytes()
            )

    def test_changed_text_is_inconclusive_even_when_all_rouge_scores_match(self):
        summaries = read_json(self.result("b") / "summaries.json")
        summaries[0]["summary"] = summaries[0]["summary"].replace(".", "!")
        self.save(self.result("b") / "summaries.json", summaries)
        self.save_scores("b")

        report = validate_summaries(
            self.campaign, self.output, requirements=self.save_requirements()
        )

        self.assertEqual(report["acceptance"]["status"], "inconclusive")
        self.assertEqual(report["acceptance"]["structural_validation"], "pass")
        self.assertEqual(report["comparisons"][0]["changed_documents"], 1)
        for values in report["comparisons"][0]["f1_differences"].values():
            self.assertEqual(values["mean"], 0)

    def test_missing_required_partners_and_empty_completed_sets_cannot_pass(self):
        requirements = self.save_requirements()
        self.report["policy_comparisons"] = []
        self.report["complete"] = False

        for state in ("pending", "failed", "excluded", "unfinished"):
            self.report["runs"][1]["state"] = state
            self.report["run_states"] = dict(success=1, **{state: 1})
            output = self.root / state

            with self.subTest(state=state):
                report = validate_summaries(
                    self.campaign, output, requirements=requirements
                )
                check = report["acceptance"]
                self.assertEqual(check["status"], "fail")
                self.assertEqual(check["assessed_comparisons"], 0)
                self.assertEqual(check["comparisons"][0]["candidate_state"], state)

        self.report["runs"][0]["state"] = "pending"
        self.report["runs"][1]["state"] = "pending"
        self.report["run_states"] = dict(pending=2)
        report = validate_summaries(
            self.campaign, self.output, requirements=requirements
        )
        self.assertEqual(report["acceptance"]["status"], "fail")
        self.assertEqual(report["runs"], [])

    def test_required_pairs_recheck_fixed_controls_and_scaling_treatment(self):
        requirements = self.save_requirements()
        config = read_json(self.campaign / "b.json")
        config["generation"]["max_new_tokens"] //= 2
        self.save(self.campaign / "b.json", config)

        report = validate_summaries(
            self.campaign, self.output, requirements=requirements
        )

        check = report["acceptance"]
        self.assertEqual(check["status"], "fail")
        self.assertEqual(
            check["comparisons"][0]["relative_output_preservation"], "not_assessed"
        )
        self.assertIn("fixed summarization controls", check["comparisons"][0]["reason"])

        config = read_json(self.campaign / "a.json")
        config["execution"]["gpu_workers"] = 1
        self.save(self.campaign / "b.json", config)
        self.plan["conditions"][1].update(pair_key="different", scaling_key="a")
        self.save_plan()

        report = validate_summaries(
            self.campaign, self.root / "scaling", requirements=requirements
        )
        self.assertEqual(report["acceptance"]["status"], "pass")
        self.assertEqual(
            report["acceptance"]["comparisons"][0]["controls_basis"], "scaling_key"
        )

    def test_requirements_reject_wrong_campaign_empty_sets_and_duplicate_pairs(self):
        path = self.save_requirements()
        original = read_json(path)

        for key, value in (
            ("campaign_id", "b" * 20),
            ("policy", "rouge_threshold"),
            ("format_version", True),
            ("comparisons", []),
            ("comparisons", [["run-a", "run-b"], ["run-b", "run-a"]]),
        ):
            changed = dict(original, **{key: value})
            self.save(path, changed)

            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                validate_summaries(self.campaign, self.output, requirements=path)

            self.assertFalse(self.output.exists())

        self.save_requirements([["run-a", "unknown"]])
        report = validate_summaries(self.campaign, self.output, requirements=path)
        self.assertEqual(report["acceptance"]["status"], "fail")
        self.assertEqual(
            report["acceptance"]["comparisons"][0]["candidate_state"], "unknown"
        )

    def test_declared_treatments_use_existing_comparison_control_validation(self):
        self.report["policy_comparisons"] = []
        self.plan["comparisons"] = [dict(
            id="execution", kind="execution_policy", conditions=["a", "b"]
        )]
        for condition in self.plan["conditions"]:
            condition.update(
                pair_key=condition["id"], scaling_key=condition["id"],
                policy="token_balanced", gpu_workers=3, partitions=12,
                manifest_sha256="c" * 64, assignments_sha256="d" * 64,
            )
            config = read_json(self.campaign / condition["config"])
            config["execution"]["partition_policy"] = "token_balanced"
            config["execution"]["scheduling_mode"] = (
                "document_owned" if condition["id"] == "a" else "independent_chunks"
            )
            self.save(self.campaign / condition["config"], config)

        self.save_plan()
        requirements = self.save_requirements()
        report = validate_summaries(
            self.campaign, self.output, requirements=requirements
        )

        self.assertEqual(report["acceptance"]["status"], "pass")
        self.assertEqual(
            report["acceptance"]["comparisons"][0]["controls_basis"],
            "declared_comparison:execution",
        )

        config = read_json(self.campaign / "b.json")
        config["generation"]["max_new_tokens"] //= 2
        self.save(self.campaign / "b.json", config)
        report = validate_summaries(
            self.campaign, self.root / "changed-controls", requirements=requirements
        )
        self.assertEqual(report["acceptance"]["status"], "fail")

    def test_cli_status_separates_preservation_from_reporting_and_invalid_evidence(self):
        requirements = self.save_requirements()
        original_report = deepcopy(self.report)
        original_summaries = read_json(self.result("b") / "summaries.json")

        for scenario, expected in (
            ("identical", 0), ("changed", 3), ("missing", 1),
            ("invalid", 1), ("report-changed", 0),
        ):
            self.report.clear()
            self.report.update(deepcopy(original_report))
            self.save(self.result("b") / "summaries.json", original_summaries)
            self.save_scores("b")
            output = self.root / ("cli-" + scenario)

            if scenario in {"changed", "invalid", "report-changed"}:
                summaries = deepcopy(original_summaries)
                summaries[0]["summary"] = "A different summary."
                self.save(self.result("b") / "summaries.json", summaries)

                if scenario != "invalid":
                    self.save_scores("b")
            elif scenario == "missing":
                self.report["runs"][1]["state"] = "pending"
                self.report["policy_comparisons"] = []
                self.report["complete"] = False
                self.report["run_states"] = dict(success=1, pending=1)

            arguments = [
                "validate_summaries.py", "--campaign", str(self.campaign),
                "--output", str(output),
            ]
            if scenario != "report-changed":
                arguments.extend(["--requirements", str(requirements)])

            stdout, stderr = io.StringIO(), io.StringIO()
            with (
                self.subTest(scenario=scenario),
                patch.object(sys, "argv", arguments),
                redirect_stdout(stdout), redirect_stderr(stderr),
            ):
                try:
                    runpy.run_path(
                        str(ROOT / "scripts/validate_summaries.py"), run_name="__main__"
                    )
                except SystemExit as exc:
                    actual = exc.code
                else:
                    actual = 0

                self.assertEqual(actual, expected)
                result = json.loads(stdout.getvalue())
                if scenario == "invalid":
                    self.assertEqual(result["status"], "fail")
                    self.assertFalse(output.exists())
                elif scenario == "report-changed":
                    self.assertNotIn("acceptance", result)
                else:
                    self.assertIn("acceptance", result)
