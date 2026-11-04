"""Check paired source resampling, missing evidence and immutable quality inputs."""

from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.artifacts import digest, file_sha256, json_bytes, read_json
from spark_llm_summarization.measurement.rouge_uncertainty import (
    bootstrap_summary_quality,
    paired_rouge_intervals,
)


def paired_evidence(differences=(-0.5, 0.5), repetitions=3):
    """Create fixed sources with analytically known paired F1 differences."""
    plan = dict(
        campaign_id="a" * 20,
        files={},
        conditions=[
            dict(id=name, manifest_sha256="b" * 64, partitions=12)
            for name in ("a", "b")
        ],
        order=[],
    )
    runs, decisions = [], []
    for repetition in range(1, repetitions + 1):
        identifiers = []
        for name in ("a", "b"):
            identifier = f"r{repetition}-{name}"
            identifiers.append(identifier)
            run = dict(
                run_id=identifier,
                condition_id=name,
                repetition=repetition,
                per_document=[],
            )
            plan["order"].append(
                {key: run[key] for key in ("run_id", "condition_id", "repetition")}
            )
            for index, difference in enumerate(differences):
                score = 0.5 + (difference if name == "b" else 0)
                run["per_document"].append(
                    dict(
                        document_id=str(index),
                        source_sha256=digest(f"source-{index}".encode()),
                        reference_sha256=digest(f"reference-{index}".encode()),
                        summary_sha256=digest(f"summary-{index}-{score}".encode()),
                        scores={
                            metric: dict(fmeasure=score)
                            for metric in ("rouge1", "rouge2", "rougeL")
                        },
                    )
                )
            runs.append(run)
        decisions.append(
            dict(
                baseline_run=identifiers[0],
                candidate_run=identifiers[1],
                structural_validation="pass",
            )
        )
    report = dict(
        campaign_id=plan["campaign_id"],
        campaign_complete=True,
        runs=runs,
        acceptance=dict(
            status="inconclusive",
            required_comparisons=len(decisions),
            comparisons=decisions,
        ),
    )
    return report, plan


class RougeUncertaintyTests(unittest.TestCase):
    def test_known_two_source_distribution_and_reproducibility(self):
        report, plan = paired_evidence()

        first = paired_rouge_intervals(report, plan, resamples=2000, seed=42)
        second = paired_rouge_intervals(report, plan, resamples=2000, seed=42)

        self.assertEqual(first, second)
        self.assertEqual(first[0]["source_units"], 2)
        self.assertEqual(first[0]["planned_pairs"], 3)
        for interval in first[0]["metrics"].values():
            self.assertEqual(
                interval, dict(mean_f1_difference=0.0, lower=-0.5, upper=0.5)
            )

    def test_constant_difference_and_duplicate_sources_do_not_increase_n(self):
        report, plan = paired_evidence((0.125, 0.125))
        original = paired_rouge_intervals(report, plan, resamples=100, seed=1)
        for run in report["runs"]:
            alias = dict(run["per_document"][0], document_id="alias")
            run["per_document"].append(alias)

        duplicated = paired_rouge_intervals(report, plan, resamples=100, seed=1)

        self.assertEqual(duplicated, original)
        for interval in duplicated[0]["metrics"].values():
            self.assertEqual(
                interval, dict(mean_f1_difference=0.125, lower=0.125, upper=0.125)
            )
        for source in duplicated[0]["source_records"]:
            self.assertEqual(source["paired_repetitions"], 3)
            self.assertEqual(source["distinct_output_pairs"], 1)

    def test_repetitions_are_averaged_within_source_before_resampling(self):
        report, plan = paired_evidence((0, 0))
        for run in report["runs"]:
            if run["condition_id"] == "b":
                score = (run["repetition"] - 1) * 0.25
                document = run["per_document"][0]
                document["summary_sha256"] = digest(str(score).encode())
                for metric in document["scores"].values():
                    metric["fmeasure"] = 0.5 + score

        group = paired_rouge_intervals(report, plan, resamples=100)[0]

        self.assertEqual(group["source_units"], 2)
        self.assertEqual(group["metrics"]["rougeL"]["mean_f1_difference"], 0.125)
        changed = next(
            source
            for source in group["source_records"]
            if source["distinct_output_pairs"] == 3
        )
        self.assertEqual(changed["mean_f1_difference"]["rougeL"], 0.25)

    def test_missing_partners_remain_partial_or_unavailable(self):
        report, plan = paired_evidence()
        report["runs"] = report["runs"][:2]
        report["campaign_complete"] = False

        partial = paired_rouge_intervals(report, plan, resamples=100)[0]

        self.assertEqual(partial["coverage"], "partial")
        self.assertEqual(len(partial["available_pairs"]), 1)
        self.assertEqual(len(partial["missing_pairs"]), 2)
        self.assertEqual(partial["source_units"], 2)

        report["runs"] = []
        unavailable = paired_rouge_intervals(report, plan, resamples=100)[0]
        self.assertEqual(unavailable["coverage"], "unavailable")
        self.assertIsNone(unavailable["metrics"])

    def test_rejects_mismatches_invalid_scores_and_conflicting_aliases(self):
        for fault in (
            "source",
            "reference",
            "nan",
            "boolean",
            "alias",
            "repetition",
            "duplicate_pair",
            "invalid_pair",
        ):
            with self.subTest(fault=fault):
                report, plan = paired_evidence()
                candidate = report["runs"][1]["per_document"][0]
                if fault in {"source", "reference"}:
                    candidate[f"{fault}_sha256"] = "c" * 64
                elif fault in {"nan", "boolean"}:
                    candidate["scores"]["rougeL"]["fmeasure"] = (
                        float("nan") if fault == "nan" else True
                    )
                elif fault == "alias":
                    for run in report["runs"]:
                        alias = deepcopy(run["per_document"][0])
                        alias.update(document_id="alias", summary_sha256="d" * 64)
                        run["per_document"].append(alias)
                elif fault == "repetition":
                    report["runs"][1]["repetition"] = 2
                elif fault == "duplicate_pair":
                    decisions = report["acceptance"]["comparisons"]
                    decisions[1] = deepcopy(decisions[0])
                else:
                    report["acceptance"]["comparisons"][0]["structural_validation"] = (
                        "fail"
                    )

                with self.assertRaises(ValueError):
                    paired_rouge_intervals(report, plan, resamples=100)

    def test_file_workflow_verifies_inputs_and_keeps_original_acceptance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            campaign, quality = root / "campaign", root / "quality"
            campaign.mkdir()
            quality.mkdir()
            report, plan = paired_evidence()
            source = campaign / "input.txt"
            source.write_text("Original completed evidence")
            plan["files"]["input.txt"] = file_sha256(source)
            (campaign / "plan.json").write_bytes(json_bytes(plan))
            (campaign / "plan.sha256").write_text(file_sha256(campaign / "plan.json"))
            requirements = dict(
                format_version=1,
                name="paired-outputs",
                campaign_id=plan["campaign_id"],
                policy="identical_summary_text",
                comparisons=[
                    [row["baseline_run"], row["candidate_run"]]
                    for row in report["acceptance"]["comparisons"]
                ],
            )
            (quality / "requirements.json").write_bytes(json_bytes(requirements))
            report["acceptance"]["requirements_sha256"] = file_sha256(
                quality / "requirements.json"
            )
            (quality / "quality-report.json").write_bytes(json_bytes(report))
            (quality / "provenance.json").write_bytes(
                json_bytes(
                    dict(
                        campaign_id=plan["campaign_id"],
                        output_files={
                            "quality-report.json": file_sha256(
                                quality / "quality-report.json"
                            )
                        },
                        input_files={"input.txt": file_sha256(source)},
                    )
                )
            )
            original = {
                str(path): file_sha256(path)
                for directory in (campaign, quality)
                for path in directory.rglob("*")
                if path.is_file()
            }

            result = bootstrap_summary_quality(
                campaign, quality, root / "output", resamples=100
            )

            self.assertEqual(result["original_output_acceptance"], "inconclusive")
            self.assertEqual(result["factual_consistency"], "not_assessed")
            self.assertEqual(read_json(root / "output/rouge-bootstrap.json"), result)
            for name, checksum in original.items():
                self.assertEqual(file_sha256(name), checksum)

            (quality / "quality-report.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "checksum"):
                bootstrap_summary_quality(
                    campaign, quality, root / "corrupted", resamples=100
                )
            self.assertFalse((root / "corrupted").exists())

    def test_rejects_invalid_resampling_controls(self):
        report, plan = paired_evidence()
        for controls in (
            dict(resamples=0),
            dict(resamples=True),
            dict(seed=-1),
            dict(seed=True),
        ):
            with self.subTest(controls=controls), self.assertRaises(ValueError):
                paired_rouge_intervals(report, plan, **controls)


if __name__ == "__main__":
    unittest.main()
