import csv
import importlib.util
import math
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments.export_data import (
    comparison_points,
    PERFORMANCE,
    source_token_tolerance,
)
from spark_llm_summarization.experiments.exports import tex_escape, write_tables
from spark_llm_summarization.measurement.metrics import describe


class ExportDataTests(unittest.TestCase):
    def test_source_token_tolerance_reads_pairwise_or_target_relative_bounds(self):
        paired = dict(target_cvs=[0.1, 1.0], pairwise_token_tolerance=0.02)
        length_targeted = dict(target_cvs=[0.1, 1.0], relative_token_tolerance=0.01)
        unrecorded = dict(target_cvs=[0.1, 1.0])

        self.assertEqual(source_token_tolerance(paired), 0.02)
        self.assertAlmostEqual(source_token_tolerance(length_targeted), 0.02 / 0.99)
        with self.assertRaisesRegex(ValueError, "no source-token tolerance"):
            source_token_tolerance(unrecorded)

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_log_ratio_plot_preserves_signed_values_and_visible_count_annotation(self):
        from spark_llm_summarization.experiments.figures import _comparisons

        values = [-0.1, 0, 0.2]
        point = dict(
            kind="policy",
            comparison_id="signed",
            series="B versus A",
            level=3,
            metric="log_time_ratio",
            condition_ids=[],
            statistics=describe(values),
            observations=[dict(value=value) for value in values],
            expected_repetitions=3,
        )
        captured = []
        with patch(
            "spark_llm_summarization.experiments.figures._save",
            side_effect=lambda figure, directory, name: captured.append(figure) or [],
        ):
            _comparisons(dict(comparisons=[point], conditions=[]), Path("unused"), "")

        figure = captured[0]
        figure.canvas.draw()
        axis = figure.axes[0]
        self.assertEqual(list(axis.collections[0].get_offsets()[:, 1]), values)
        self.assertLess(axis.get_ylim()[0], min(values))
        self.assertGreater(axis.get_ylim()[1], max(values))
        annotation = next(text for text in axis.texts if text.get_text() == "3/3")
        self.assertLess(
            annotation.get_window_extent().y1, axis.get_window_extent().y1
        )

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_variability_figure_requires_matched_controls_and_token_volumes(self):
        from spark_llm_summarization.experiments.figures import render_figures

        conditions, runs = [], []

        for profile, cv in (("low", 0.1), ("high", 0.9)):
            for policy in ("equal_count", "token_balanced"):
                identifier = profile + "-" + policy
                condition = dict(
                    condition_id=identifier,
                    policy=policy,
                    profile=profile,
                    manifest_sha256=profile,
                    heterogeneity_key="matched-family",
                    source_token_tolerance=0.02,
                    source_tokens=10000,
                    source_length_cv=cv,
                    gpu_workers=2,
                    partitions=12,
                    chunk_width=1,
                    chunk_source_tokens=2048,
                    expected_repetitions=3,
                    completed_repetitions=3,
                )
                values = {metric: [] for metric in PERFORMANCE}
                for repetition, duration in enumerate((10, 11, 12), 1):
                    row = dict(
                        condition_id=identifier,
                        state="success",
                        repetition=repetition,
                        complete_job_seconds=duration,
                        documents_per_second=4 / duration,
                        documents_per_allocated_gpu_hour=7200 / duration,
                    )
                    runs.append(row)
                    for metric in row.keys() & values.keys():
                        values[metric].append(row[metric])

                condition["statistics"] = {
                    key: describe(value) for key, value in values.items()
                }
                conditions.append(condition)

        data = dict(
            campaign_id="unit-fixture",
            purpose="development_correctness",
            complete=True,
            conditions=conditions,
            runs=runs,
            comparisons=[],
            diagnostics=[],
        )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            paths = render_figures(data, root / "matched")

            self.assertIn("heterogeneity-matched-family.png", paths)
            conditions[-1]["source_tokens"] = 50000
            mismatched = render_figures(data, root / "mismatched")

            self.assertFalse(
                any(name.startswith("heterogeneity-") for name in mismatched)
            )

    def example(self):
        conditions = [
            dict(id=f"{policy}{p}", policy=policy, gpu_workers=p, pair_key=f"pair{p}")
            for p in (1, 2)
            for policy in ("a", "b")
        ]
        plan = dict(
            repetitions=3,
            conditions=conditions,
            comparisons=[
                dict(id="weak", conditions=[row["id"] for row in conditions]),
                dict(id="size", conditions=[row["id"] for row in conditions]),
            ],
        )
        report = dict(
            policy_comparisons=[], strong_scaling=[], weak_scaling=[], workload_size=[]
        )

        return plan, report

    def test_signed_policy_effects_and_policy_specific_scaling_baselines_are_retained(
        self,
    ):
        plan, report = self.example()
        report["policy_comparisons"] = [
            dict(
                pair_key="pair1",
                condition_ids=["a1", "b1"],
                manifest_sha256="one-workload",
                profile="natural",
                gpu_workers=1,
                partitions=3,
                repetitions=[
                    dict(
                        repetition=1,
                        equal_count_run="r1-a1",
                        token_balanced_run="r1-b1",
                        seconds_saved=-3,
                        percent_time_saved=-30,
                        balanced_over_equal_count_speedup=0.7,
                        log_time_ratio=math.log(0.7),
                    )
                ],
            )
        ]
        report["strong_scaling"] = [
            dict(
                scaling_key="a-scaling",
                condition_ids=["a1", "a2"],
                by_gpu_count={"1": {}, "2": {}},
                repetitions=[
                    dict(
                        repetition=1,
                        gpu_workers=1,
                        baseline_run="r1-a1",
                        run_id="r1-a1",
                        speedup=1,
                        efficiency=1,
                    )
                ],
            )
        ]
        points = comparison_points(report, plan)
        policy = next(
            point
            for point in points
            if point["kind"] == "policy" and point["metric"] == "seconds_saved"
        )

        self.assertEqual(policy["statistics"]["median"], -3)
        self.assertEqual(policy["observations"][0]["run_ids"], ["r1-a1", "r1-b1"])
        self.assertEqual(policy["manifest_sha256"], "one-workload")
        self.assertEqual(policy["partitions"], 3)
        log_ratio = next(
            point for point in points if point["metric"] == "log_time_ratio"
        )
        self.assertAlmostEqual(log_ratio["statistics"]["median"], math.log(0.7))
        baseline = next(
            point
            for point in points
            if point["kind"] == "strong_scaling"
            and point["level"] == 1
            and point["metric"] == "speedup"
        )

        self.assertEqual(baseline["statistics"]["n"], 1)
        self.assertEqual(baseline["observations"][0]["run_ids"], ["r1-a1"])
        missing = next(
            point
            for point in points
            if point["kind"] == "strong_scaling" and point["level"] == 2
        )

        self.assertEqual(missing["statistics"], describe([]))
        self.assertEqual(missing["expected_repetitions"], 3)
        self.assertFalse(missing["complete"])

    def test_all_existing_supporting_comparison_shapes_have_explicit_levels_and_run_provenance(
        self,
    ):
        plan, report = self.example()
        identifiers = [row["id"] for row in plan["conditions"]]
        paired = dict(
            repetition=1,
            seconds_saved=7,
            speedup=1.5,
            baseline=dict(run_id="r1-a1"),
            candidate=dict(run_id="r1-b1"),
        )
        sensitivity = dict(
            repetition=1,
            change_in_policy_benefit_seconds=-2,
            cells=[dict(run_id="r1-" + name) for name in identifiers],
            seconds_saved_by_more_partitions=dict(equal_count=4, token_balanced=2),
        )
        report["batching_interactions"] = [
            dict(
                id="batching",
                condition_ids=identifiers,
                treatment_levels=[1, 2],
                repetitions=[sensitivity],
            )
        ]
        report["partition_count_sensitivity"] = [
            dict(
                id="partitions",
                condition_ids=identifiers,
                treatment_levels=[3, 12],
                repetitions=[sensitivity],
            )
        ]
        report["compute_policy_comparisons"] = [
            dict(
                pair_key="pair1",
                baseline_policy="equal_count",
                repetitions=[
                    dict(
                        repetition=1,
                        baseline_run="r1-a1",
                        compute_run="r1-c1",
                        seconds_saved=1,
                        speedup=1.1,
                    )
                ],
            )
        ]
        report["weak_scaling"] = [
            dict(
                id="weak",
                series=[
                    dict(
                        policy="a",
                        repetitions=[
                            dict(
                                repetition=1,
                                gpu_workers=1,
                                weak_time_efficiency=1,
                                time_ratio_to_one_gpu=1,
                                baseline_run="r1-a1",
                                run_id="r1-a1",
                            )
                        ],
                    )
                ],
            )
        ]
        report["workload_size"] = [
            dict(
                id="size",
                points=[
                    dict(
                        document_count=6,
                        repetitions=[
                            dict(
                                repetition=1,
                                seconds_saved_including_overhead=-5,
                                equal_count_run="r1-a1",
                                token_balanced_run="r1-b1",
                            )
                        ],
                    )
                ],
            )
        ]
        report["chunk_size_batching"] = [
            dict(
                id="chunks",
                condition_ids=identifiers,
                batching_by_chunk_size=[
                    dict(chunk_source_tokens=2048, repetitions=[paired]),
                    dict(chunk_source_tokens=4096, repetitions=[]),
                ],
                chunk_size_effects=[
                    dict(
                        chunk_width=2,
                        reference_chunk_source_tokens=2048,
                        candidate_chunk_source_tokens=4096,
                        repetitions=[paired],
                    )
                ],
            )
        ]
        points = comparison_points(report, plan)

        self.assertEqual(
            {point["kind"] for point in points},
            {
                "batching_interaction",
                "partition_count",
                "compute_policy",
                "weak_scaling",
                "workload_size",
                "chunk_batching",
                "chunk_size",
            },
        )

        for point in points:
            for observation in point["observations"]:
                self.assertTrue(observation["run_ids"])
                self.assertEqual(observation["repetition"], 1)

        missing = [
            point
            for point in points
            if point["kind"] == "chunk_batching" and point["level"] == 4096
        ]

        self.assertTrue(
            all(
                point["statistics"]["n"] == 0 and point["statistics"]["median"] is None
                for point in missing
            )
        )
        size = next(point for point in points if point["kind"] == "workload_size")

        self.assertEqual(size["statistics"]["median"], -5)

    def test_tables_keep_unavailable_metrics_blank_and_escape_tex_without_rounding_csv_values(
        self,
    ):
        condition = dict(
            condition_id="condition_1",
            expected_repetitions=3,
            completed_repetitions=0,
            complete=False,
            states=dict(pending=3),
            statistics={metric: describe([]) for metric in PERFORMANCE},
        )
        data = dict(
            campaign_id="fixture",
            purpose="development_correctness",
            complete=False,
            conditions=[condition],
            runs=[
                dict(
                    run_id="r1",
                    condition_id="condition_1",
                    state="pending",
                    repetition=1,
                )
            ],
            comparisons=[],
            workers=[],
            stages=[],
            phases=[],
            batches=[],
            dependencies=[],
        )

        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "tables"
            write_tables(data, dict(attempts=[]), output)
            with (output / "conditions.csv").open() as stream:
                saved = next(csv.DictReader(stream))

            self.assertEqual(saved["complete_job_seconds_median"], "")
            self.assertEqual(saved["complete_job_seconds_n"], "0")
            with (output / "runs.csv").open() as stream:
                run = next(csv.DictReader(stream))

            self.assertEqual(run["complete_job_seconds"], "")
            tex = (output / "conditions.tex").read_text()

            self.assertIn(r"condition\_1", tex)
            self.assertIn("INCOMPLETE", tex)
            self.assertIn("NA", tex)
            condition["completed_repetitions"] = 1
            condition["statistics"]["complete_job_seconds"] = describe(
                [1.23456789012345]
            )
            other = Path(temporary) / "full-precision"
            write_tables(data, dict(attempts=[]), other)
            with (other / "conditions.csv").open() as stream:
                self.assertEqual(
                    next(csv.DictReader(stream))["complete_job_seconds_median"],
                    "1.23456789012345",
                )

        self.assertEqual(tex_escape("a_b & 50% #$"), r"a\_b \& 50\% \#\$")


if __name__ == "__main__":
    unittest.main()
