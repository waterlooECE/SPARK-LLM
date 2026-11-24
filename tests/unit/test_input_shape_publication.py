"""Keep all input-shape repetitions and quality limits bound to retained evidence."""

import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
from statistics import median
import tempfile
import unittest
from unittest import mock

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.input_shapes import (
    CAMPAIGN_ID,
    CONTRASTS,
    EVIDENCE,
    InputShapeAssets,
    REPETITIONS,
    SHAPES,
    checked_input_shapes,
    input_shape_throughput,
)
from spark_llm_summarization.publication.nebula_14b import EVIDENCE as NEBULA_14B_EVIDENCE
from spark_llm_summarization.publication.nebula_flops import EVIDENCE as FLOP_EVIDENCE
from spark_llm_summarization.publication.trace_analysis import DIRECTORY as TRACE_EVIDENCE
from spark_llm_summarization.publication.validation import (
    SHARED_STUDIES,
    _input_shape_slide_assets,
    refresh_calibration_slide_data,
)


ROOT = Path(__file__).resolve().parents[2]


def _write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n")


def _refresh_hash(directory: Path, name: str, *, original: bool = False) -> None:
    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    field, prefix = (
        ("original_members", directory / "original")
        if original
        else ("files", directory)
    )
    manifest[field][name] = file_sha256(prefix / name)
    _write_json(manifest_path, manifest)


def _compact_evidence(root: Path) -> dict:
    """Build small receipts with deliberately different work across input shapes."""
    directory = root / EVIDENCE
    originals = {}
    plan = dict(campaign_id=CAMPAIGN_ID, purpose="benchmark", repetitions=3)
    _write_json(directory / "original/plan.json", plan)
    originals["plan.json"] = file_sha256(directory / "original/plan.json")

    observations, runs = [], {}
    durations = ((340, 330, 350), (180, 170, 190), (150, 155, 160))
    for index, shape in enumerate(SHAPES):
        size, width = shape
        for repetition in REPETITIONS:
            elapsed = durations[index][repetition - 1]
            run_id = f"r{repetition:03d}-s{size}-b{width}"
            histogram = {"1": 400 if size == 2000 else 55}
            if width == 16:
                histogram = {"16": 19 + repetition, "1": 400 - 16 * (19 + repetition)}
            physical_batches = sum(histogram.values())
            summaries = {
                f"report-{number}": f"{index * 48 + number:064x}"
                for number in range(48)
            }
            run = dict(
                run_id=run_id,
                campaign_id=CAMPAIGN_ID,
                chunk_source_tokens=size,
                chunk_width=width,
                repetition=repetition,
                complete_job_seconds=elapsed,
                document_count=48,
                partitions=12,
                gpu_workers=3,
                policy="token_balanced",
                source_tokens=488256,
                summary_set_sha256=hashlib.sha256(
                    json.dumps(summaries, sort_keys=True).encode()
                ).hexdigest(),
                chunk_calls=400 if size == 2000 else 55,
                merge_calls=40 if size == 2000 else 7,
                generated_tokens=80000 + repetition if width == 16 else 24000 + index,
                chunk_batch_histogram=histogram,
                physical_chunk_batches=physical_batches,
                mean_chunk_batch_width=(400 if size == 2000 else 55) / physical_batches,
                pytorch_peak_allocated_bytes=(3 + index) * 2**30,
                pytorch_peak_reserved_bytes=(4 + index) * 2**30,
                documents_per_second=48 / elapsed,
                source_tokens_per_second=488256 / elapsed,
                documents_per_allocated_gpu_hour=3600 * 48 / (3 * elapsed),
            )
            observations.append(run)
            runs[*shape, repetition] = run
            member = f"attempts/{run_id}/attempt-0001/result"
            config = dict(
                chunking=dict(max_source_tokens=size),
                batching=dict(chunk_width=width),
                execution=dict(
                    partitions=12, gpu_workers=3, partition_policy="token_balanced"
                ),
            )
            timing = dict(
                start_monotonic_ns=123456789,
                finish_monotonic_ns=123456789 + elapsed * 10**9,
                complete_job_seconds=elapsed,
            )
            realized = dict(histogram)
            realized["1"] = realized.get("1", 0) + run["merge_calls"]
            metrics = dict(
                complete_job_seconds=elapsed,
                source_tokens=488256,
                document_count=48,
                allocated_gpus=3,
                documents_per_second=48 / elapsed,
                source_tokens_per_second=488256 / elapsed,
                documents_per_allocated_gpu_hour=3600 * 48 / (3 * elapsed),
                work={
                    field: run[field]
                    for field in ("chunk_calls", "merge_calls", "generated_tokens")
                },
                realized_batch_widths=realized,
                workers={
                    f"worker-{number}": {
                        field: run[field]
                        for field in (
                            "pytorch_peak_allocated_bytes",
                            "pytorch_peak_reserved_bytes",
                        )
                    }
                    for number in range(3)
                },
            )
            accepted = dict(
                success=True,
                mode="benchmark",
                document_count=48,
                source_tokens=488256,
                summaries=summaries,
            )
            for name, data in (
                ("timing.json", timing),
                ("resolved-config.json", config),
                ("metrics.json", metrics),
                ("accepted.json", accepted),
            ):
                path = directory / "original" / member / name
                _write_json(path, data)
                originals[f"{member}/{name}"] = file_sha256(path)

    contrasts, acceptance_pairs, quality_pairs, declared_pairs = [], [], [], []
    for kind, level, baseline_shape, candidate_shape in CONTRASTS:
        pairs = []
        for repetition in REPETITIONS:
            baseline = runs[*baseline_shape, repetition]
            candidate = runs[*candidate_shape, repetition]
            cells = {}
            for name, run in (("baseline", baseline), ("candidate", candidate)):
                cells[name] = dict(
                    run_id=run["run_id"],
                    chunk_source_tokens=run["chunk_source_tokens"],
                    requested_chunk_width=run["chunk_width"],
                    complete_job_seconds=run["complete_job_seconds"],
                    work={
                        field: run[field]
                        for field in ("chunk_calls", "merge_calls", "generated_tokens")
                    },
                )
            pairs.append(
                dict(
                    repetition=repetition,
                    **cells,
                    seconds_saved=baseline["complete_job_seconds"]
                    - candidate["complete_job_seconds"],
                    speedup=baseline["complete_job_seconds"]
                    / candidate["complete_job_seconds"],
                    processing_graph_equal=kind == "wider_batch",
                )
            )
            pair = dict(
                baseline_run=baseline["run_id"],
                candidate_run=candidate["run_id"],
                document_count=48,
            )
            declared_pairs.append([baseline["run_id"], candidate["run_id"]])
            acceptance_pairs.append(
                dict(
                    **pair,
                    structural_validation="pass",
                    status="inconclusive",
                    changed_documents=35,
                )
            )
            quality_pairs.append(
                dict(
                    **pair,
                    repetition=repetition,
                    output_preservation="changed_text",
                    changed_documents=35,
                )
            )
        contrasts.append(dict(kind=kind, level=level, complete=True, repetitions=pairs))

    requirements = dict(campaign_id=CAMPAIGN_ID, comparisons=declared_pairs)
    _write_json(directory / "required-pairs.json", requirements)
    data = dict(
        format_version=1,
        purpose="benchmark",
        campaign_id=CAMPAIGN_ID,
        accepted_runs=9,
        document_count=48,
        repetitions_per_condition=3,
        observations=observations,
        contrasts=contrasts,
        acceptance=dict(
            required_comparisons=9,
            assessed_comparisons=9,
            structural_validation="pass",
            status="inconclusive",
            relative_output_preservation="inconclusive",
            requirements_sha256=file_sha256(directory / "required-pairs.json"),
            comparisons=acceptance_pairs,
        ),
        quality_comparisons=quality_pairs,
    )
    _write_json(directory / "analysis.json", data)
    manifest = dict(
        format_version=1,
        purpose="benchmark",
        campaign_id=CAMPAIGN_ID,
        archive=dict(name="complete.tar.gz", sha256="a" * 64, bytes=1234),
        files={
            name: file_sha256(directory / name)
            for name in ("analysis.json", "required-pairs.json")
        },
        original_members=originals,
    )
    _write_json(directory / "manifest.json", manifest)
    return data


def _copy_input_shape_sources(root: Path) -> dict:
    source = "docs/report/data/input_shape_data.json"
    payload = json.loads((ROOT / source).read_text())
    for name in {*payload["source_sha256"], source}:
        destination = root / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, destination)

    return payload


class InputShapePublicationTests(unittest.TestCase):
    def test_throughput_rates_keep_complete_job_and_gpu_hour_denominators(self):
        with tempfile.TemporaryDirectory() as temporary:
            data = _compact_evidence(Path(temporary))

            throughput = input_shape_throughput(data)

            first = throughput["observations"][0]
            self.assertEqual(len(throughput["observations"]), 9)
            self.assertAlmostEqual(first["documents_per_second"], 48 / 340)
            self.assertAlmostEqual(first["generated_tokens_per_second"], 24000 / 340)
            self.assertAlmostEqual(first["source_tokens_per_second"], 488256 / 340)
            self.assertAlmostEqual(
                first["documents_per_allocated_gpu_hour"], 169.41176470588235
            )
            self.assertEqual(
                throughput["table"][1][1:],
                [
                    "0.1412\n[0.1371, 0.1455]",
                    "70.6\n[68.6, 72.7]",
                    "169.4\n[164.6, 174.5]",
                ],
            )
            self.assertIn("different generated work", throughput["interpretation"])
            self.assertNotIn("scaling_efficiency", first)

    def test_refreshed_rate_hashes_cannot_replace_original_time_and_work(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data = _compact_evidence(root)
            directory = root / EVIDENCE
            run = data["observations"][0]
            run["documents_per_allocated_gpu_hour"] += 100
            member = f"attempts/{run['run_id']}/attempt-0001/result/metrics.json"
            metrics = json.loads((directory / "original" / member).read_text())
            metrics["documents_per_allocated_gpu_hour"] = run[
                "documents_per_allocated_gpu_hour"
            ]
            _write_json(directory / "original" / member, metrics)
            _write_json(directory / "analysis.json", data)
            _refresh_hash(directory, member, original=True)
            _refresh_hash(directory, "analysis.json")

            with self.assertRaisesRegex(ValueError, "Input-shape throughput differs"):
                checked_input_shapes(root)

    def test_complete_benchmark_preserves_changed_outputs_and_distinct_work(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            expected = _compact_evidence(root)

            actual = checked_input_shapes(root)

            self.assertEqual(actual, expected)
            self.assertEqual(actual["acceptance"]["status"], "inconclusive")
            self.assertGreater(
                len({run["generated_tokens"] for run in actual["observations"]}), 1
            )

    def test_changed_original_receipts_and_unhashed_receipts_cannot_be_published(self):
        for fault in ("changed_bytes", "omitted_hash", "changed_config"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                data = _compact_evidence(root)
                directory = root / EVIDENCE
                member = (
                    f"attempts/{data['observations'][0]['run_id']}/attempt-0001/result"
                )
                if fault == "changed_bytes":
                    (directory / "original" / member / "timing.json").write_text("{}")
                elif fault == "omitted_hash":
                    manifest = json.loads((directory / "manifest.json").read_text())
                    del manifest["original_members"][f"{member}/timing.json"]
                    _write_json(directory / "manifest.json", manifest)
                else:
                    name = f"{member}/resolved-config.json"
                    config = json.loads((directory / "original" / name).read_text())
                    config["batching"]["chunk_width"] = 2
                    _write_json(directory / "original" / name, config)
                    _refresh_hash(directory, name, original=True)

                with self.assertRaises(ValueError):
                    checked_input_shapes(root)

    def test_refreshed_analysis_hash_does_not_bypass_timing_scope_or_pair_checks(self):
        for fault in (
            "timing",
            "duplicate_repetition",
            "quality",
            "ratio",
            "cross_repetition",
            "work",
            "memory",
            "width",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                data = _compact_evidence(root)
                if fault == "timing":
                    data["observations"][0]["complete_job_seconds"] += 1
                elif fault == "duplicate_repetition":
                    data["observations"][0] = copy.deepcopy(data["observations"][1])
                elif fault == "quality":
                    data["acceptance"]["assessed_comparisons"] = 8
                elif fault == "ratio":
                    data["contrasts"][0]["repetitions"][0]["speedup"] += 0.5
                elif fault == "cross_repetition":
                    data["contrasts"][0]["repetitions"][0]["candidate"] = copy.deepcopy(
                        data["contrasts"][0]["repetitions"][1]["candidate"]
                    )
                elif fault == "work":
                    data["observations"][0]["generated_tokens"] += 1
                elif fault == "memory":
                    data["observations"][0]["pytorch_peak_reserved_bytes"] += 1
                else:
                    data["observations"][0]["mean_chunk_batch_width"] += 0.1
                directory = root / EVIDENCE
                _write_json(directory / "analysis.json", data)
                _refresh_hash(directory, "analysis.json")

                with self.assertRaises(ValueError):
                    checked_input_shapes(root)

    @unittest.skipUnless(importlib.util.find_spec("matplotlib"), "Analysis extra")
    def test_figure_ranges_and_retained_repetitions_match_work_and_timings(self):
        from matplotlib import pyplot as plt

        figures = []
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data = _compact_evidence(root)
            output = root / "output"

            with mock.patch(
                "spark_llm_summarization.publication.input_shapes.save_plot",
                side_effect=lambda figure, *_: figures.append(figure),
            ):
                InputShapeAssets(root, output).render()

            payload = json.loads((output / "data/input_shape_data.json").read_text())
            for axis, series_name in zip(
                figures[0].axes, ("runtime_series", "paired_series"), strict=True
            ):
                runs = payload[series_name]
                self.assertEqual(sum(len(row["values"]) for row in runs), 9)
                cells = list(zip(*(row["values"] for row in runs), strict=True))
                (plot,) = axis.containers
                line, _, (whiskers,) = plot.lines
                self.assertEqual(list(line.get_xdata()), [median(cell) for cell in cells])
                lower, upper = axis.get_xlim()
                for segment, cell in zip(whiskers.get_segments(), cells, strict=True):
                    self.assertAlmostEqual(segment[0][0], min(cell))
                    self.assertAlmostEqual(segment[1][0], max(cell))
                    self.assertLessEqual(lower, segment[0][0])
                    self.assertLessEqual(segment[1][0], upper)
            self.assertEqual(payload["acceptance"], data["acceptance"])
            self.assertEqual(len(payload["source_runs"]), 9)
            self.assertEqual(payload["table"][1][1:4], ["340.00", "330.00", "350.00"])
            self.assertEqual(payload["table"][2][5], "80,001/80,002/80,003")
            self.assertEqual(payload["table"][2][6], "4.00--5.71")
            self.assertEqual(payload["table"][3][5], "24,002")
            self.assertEqual(payload["throughput"], input_shape_throughput(data))
            for name, digest in payload["source_sha256"].items():
                if name.startswith("evidence/"):
                    self.assertEqual(file_sha256(root / name), digest)
            self.assertIn(
                "src/spark_llm_summarization/publication/input_shapes.py",
                payload["source_sha256"],
            )
            table = (output / "tables/input-shape-comparison.tex").read_text()
            self.assertIn("340.00 & 330.00 & 350.00", table)
            self.assertIn("80,001/80,002/80,003", table)
            throughput_table = (
                output / "tables/input-shape-throughput.tex"
            ).read_text()
            self.assertIn("169.4", throughput_table)
            self.assertIn("\\shortstack[r]", throughput_table)
        plt.close(figures[0])

    @unittest.skipUnless(importlib.util.find_spec("matplotlib"), "Analysis extra")
    def test_figure_table_and_data_outputs_are_reproducible(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _compact_evidence(root)

            for name in ("first", "second"):
                InputShapeAssets(root, root / name).render()

            names = [
                *(
                    f"figures/input-shape-comparison.{extension}"
                    for extension in ("pdf", "svg", "png")
                ),
                "tables/input-shape-comparison.tex",
                "tables/input-shape-throughput.tex",
                "data/input_shape_data.json",
            ]
            for name in names:
                with self.subTest(name=name):
                    self.assertEqual(
                        (root / "first" / name).read_bytes(),
                        (root / "second" / name).read_bytes(),
                    )

    def test_native_slide_projection_changes_only_horizontal_category_positions(self):
        shared = json.loads(
            (ROOT / "docs/report/data/input_shape_data.json").read_text()
        )

        charts, tables, sources = _input_shape_slide_assets(ROOT)

        for identifier, name in (("I01", "runtime"), ("I02", "paired")):
            chart = charts[identifier]
            self.assertEqual(chart["categories"], [])
            self.assertEqual(chart["source_categories"], shared[f"{name}_categories"])
            self.assertEqual(len(chart["source_runs"]), 9)
            for actual, original, offset in zip(
                chart["series"][:3],
                shared[f"{name}_series"],
                (-0.08, 0, 0.08),
                strict=True,
            ):
                self.assertEqual(actual["values"], original["values"])
                self.assertEqual(actual["xValues"], [offset, 1 + offset, 2 + offset])
        self.assertEqual(
            charts["I02"]["series"][-1],
            dict(name="No change", values=[1, 1], xValues=[-0.4, 2.4]),
        )
        self.assertEqual(tables["I03"], shared["table"])
        for name, digest in sources.items():
            self.assertEqual(file_sha256(ROOT / name), digest)

    def test_changed_shared_chart_value_cannot_replace_original_timing(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            payload = _copy_input_shape_sources(root)
            payload["runtime_series"][0]["values"][0] += 1
            _write_json(root / "docs/report/data/input_shape_data.json", payload)

            with self.assertRaisesRegex(ValueError, "shared chart coordinates differ"):
                _input_shape_slide_assets(root)

    def test_slide_refresh_preserves_existing_charts_and_adds_shared_assets(
        self,
    ):
        bibliography = "docs/report/references.bib"

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            shared = _copy_input_shape_sources(root)
            previous = json.loads(
                (ROOT / "docs/presentation/data/chart-data.json").read_text()
            )
            preserved = {
                name: chart
                for name, chart in previous["charts"].items()
                if name not in {"I01", "I02"}
            }
            shutil.copytree(ROOT / "evidence/af-natural", root / "evidence/af-natural")
            shutil.copytree(
                ROOT / "evidence/nebula-input-shape",
                root / "evidence/nebula-input-shape",
            )
            shutil.copytree(
                ROOT / "evidence/nebula-input-shape-1024",
                root / "evidence/nebula-input-shape-1024",
            )
            shutil.copytree(
                ROOT / "evidence/nebula-quality-metric-1024",
                root / "evidence/nebula-quality-metric-1024",
            )
            shutil.copytree(
                ROOT / "evidence/nebula-output-budget",
                root / "evidence/nebula-output-budget",
            )
            shutil.copytree(
                ROOT / "evidence/nebula-model-comparison",
                root / "evidence/nebula-model-comparison",
            )
            shutil.copytree(ROOT / NEBULA_14B_EVIDENCE, root / NEBULA_14B_EVIDENCE)
            shutil.copytree(ROOT / TRACE_EVIDENCE, root / TRACE_EVIDENCE)
            shutil.copytree(ROOT / FLOP_EVIDENCE, root / FLOP_EVIDENCE)
            data = dict(charts=preserved, tables={}, source_sha256={})
            directory = root / "docs/presentation/data"
            _write_json(directory / "chart-data.json", data)
            shared_study_sources = [
                name
                for _, data_source, figures in SHARED_STUDIES
                for name in (
                    data_source,
                    *(f"docs/report/figures/{figure}.png" for figure in figures),
                )
            ]

            for name in (
                *shared_study_sources,
                "docs/report/data/calibration_data.json",
                "docs/report/data/af_data.json",
                "docs/report/data/nebula_data.json",
                "docs/report/data/nebula_1024_data.json",
                "docs/report/data/model_comparison_data.json",
                "docs/report/data/nebula_14b_data.json",
                "docs/report/data/nebula_flop_data.json",
                "docs/report/data/trace_analysis_data.json",
                "docs/report/data/chunk_size_data.json",
                "scripts/af_presentation.mjs",
                "scripts/nebula_presentation.mjs",
                "scripts/nebula_1024_presentation.mjs",
                "scripts/nebula_model_comparison_presentation.mjs",
                "scripts/nebula_trace_presentation.mjs",
                "scripts/update_trace_presentation.mjs",
                "scripts/nebula_related_work_presentation.mjs",
                "scripts/update_related_work_presentation.mjs",
                "scripts/update_nebula_14b_presentation.mjs",
                "research/experiment9-nebula/experiment-matrix.md",
                "research/experiment9-nebula/comparison.md",
                "research/experiment9-nebula/conclusions.md",
                "scripts/preserve_chart_sources.py",
                "src/spark_llm_summarization/publication/chart_sources.py",
                "scripts/update_calibration_presentation.mjs",
                "docs/presentation/data/style.json",
                "src/spark_llm_summarization/publication/validation.py",
                "src/spark_llm_summarization/publication/workbooks.py",
            ):
                destination = root / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, destination)
            _write_json(
                directory / "provenance.json",
                dict(
                    input_files={bibliography: "old"},
                    output_files={"docs/presentation/data/chart-data.json": "old"},
                ),
            )

            refresh_calibration_slide_data(root)

            actual = json.loads((directory / "chart-data.json").read_text())
            self.assertEqual(len(preserved), len(previous["charts"]) - 2)
            self.assertEqual(len(actual["charts"]), len(previous["charts"]))
            self.assertEqual(
                {name: actual["charts"][name] for name in preserved}, preserved
            )
            self.assertEqual(actual["tables"]["I03"], shared["table"])
            self.assertEqual(
                actual["tables"]["H03"],
                json.loads(
                    (ROOT / "docs/report/data/chunk_size_data.json").read_text()
                )["table"],
            )

            provenance = json.loads((directory / "provenance.json").read_text())
            self.assertNotIn(bibliography, provenance["input_files"])
            self.assertEqual(
                provenance["output_files"]["docs/presentation/data/chart-data.json"],
                file_sha256(directory / "chart-data.json"),
            )
            for name in shared_study_sources:
                self.assertEqual(
                    provenance["input_files"][name], file_sha256(ROOT / name)
                )
            for name, digest in actual["source_sha256"].items():
                self.assertEqual(provenance["input_files"][name], digest)
