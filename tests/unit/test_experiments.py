from contextlib import redirect_stdout
from dataclasses import asdict
import io
import csv
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest
import time
from unittest.mock import patch

from spark_llm_summarization.config import load_config
from spark_llm_summarization.data.workloads import workload_statistics
from spark_llm_summarization.artifacts import digest, json_bytes, read_json, write_new
from spark_llm_summarization.experiments.runner import (
    attempt_state,
    attempts_for,
    campaign_lock,
    exclude_attempt,
    freeze_campaign,
    load_campaign,
    run_campaign,
    run_command,
)
from spark_llm_summarization.experiments.analysis import report_campaign
from spark_llm_summarization.measurement.metrics import analyze_run
from spark_llm_summarization.measurement.quality import evaluate_run
from spark_llm_summarization.measurement.traces import (
    EventTrace,
    create_session,
    read_events,
)
from spark_llm_summarization.models import TokenizedDocument
from spark_llm_summarization.summarization.merge import build_merge_plan
from spark_llm_summarization.summarization.batching import summarize_partition
from tests.fixtures.backends import BatchBackend


ROOT = Path(__file__).resolve().parents[2]


class CampaignTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.config = load_config(ROOT / "configs/development-two-gpu.toml")
        self.base = self.root / "base.json"
        self.base.write_bytes(json_bytes(self.config))
        self.calibration = self.manifest("calibration", "calibration")
        self.evaluation = self.manifest("high", "evaluation")
        self.calls = []

    def manifest(self, profile, prefix):
        rows = [
            dict(
                document_id=f"{prefix}-{i}",
                source=source,
                source_token_count=count,
                text_sha256=digest(f"{prefix}-{i}".encode()),
                reference_sha256=digest(f"ref-{prefix}-{i}".encode()),
            )
            for i, (source, count) in enumerate((("GAO", 5), ("CRS", 7)))
        ]
        manifest = dict(
            format_version=1,
            profile=profile,
            documents=rows,
            metadata=dict(
                dataset={
                    k: self.config["dataset"][k]
                    for k in ("name", "config", "split", "revision")
                },
                tokenizer=dict(
                    name=self.config["model"]["name"],
                    revision=self.config["model"]["revision"],
                    packages={
                        k: self.config["runtime"]["packages"][k]
                        for k in ("transformers", "tokenizers")
                    },
                ),
            ),
            selection=dict(
                calibration_document_count=2,
                evaluation_document_count=2,
                source_quotas=dict(GAO=1, CRS=1),
            ),
            statistics=workload_statistics(rows),
        )
        path = self.root / f"{profile}.json"
        path.write_bytes(json_bytes(manifest))

        return path

    def freeze(
        self,
        *,
        purpose="calibration",
        repetitions=3,
        seed=17,
        conditions=None,
        name="campaign",
        rules=True,
        comparisons=(),
        stage_order=None,
    ):
        manifest = self.evaluation if purpose == "benchmark" else self.calibration

        if conditions is None:
            conditions = [
                dict(
                    id=f"{policy}-p{p}",
                    manifest=str(manifest),
                    gpu_workers=p,
                    partitions=3,
                    partition_policy=policy,
                )
                for p in (1, 2)
                for policy in ("equal_count", "token_balanced")
            ]

        lines = [
            "format_version = 1",
            f"base_config = {json.dumps(str(self.base))}",
            f"purpose = {json.dumps(purpose)}",
            f"repetitions = {repetitions}",
            f"run_order_seed = {seed}",
            f"calibration_manifest = {json.dumps(str(self.calibration))}",
        ]

        if stage_order is not None:
            lines.append("stage_order = " + json.dumps(stage_order))

        if rules:
            lines += [
                "[exclusion_rules]",
                'external_workload = "Documented unrelated resource activity during the run"',
            ]

        for row in conditions:
            lines += [
                "[[conditions]]",
                *(f"{key} = {json.dumps(value)}" for key, value in row.items()),
            ]

        for row in comparisons:
            lines += [
                "[[comparisons]]",
                *(f"{key} = {json.dumps(value)}" for key, value in row.items()),
            ]

        spec = self.root / f"{name}.toml"
        spec.write_text("\n".join(lines) + "\n")
        directory = self.root / name

        return directory, freeze_campaign(spec, directory)

    def successful_executor(self, command, *, cwd, env, log):
        self.calls.append(command)

        self.assertEqual(env["PYTHONPATH"], str(Path(cwd) / "src"))
        argument = lambda key: command[command.index(key) + 1]
        config = load_config(argument("--config"))
        manifest_bytes = Path(argument("--manifest")).read_bytes()
        manifest = json.loads(manifest_bytes)
        result = Path(argument("--output"))
        plan = read_json(Path(cwd).parent / "plan.json")
        p, policy = (
            config["execution"]["gpu_workers"],
            config["execution"]["partition_policy"],
        )
        duration = {
            ("equal_count", 1): 12,
            ("equal_count", 2): 8,
            ("token_balanced", 1): 10,
            ("token_balanced", 2): 5,
        }[policy, p]
        assignments = read_json(argument("--expected-assignments"))
        size = config["chunking"]["max_source_tokens"]
        plans = {
            row["document_id"]: build_merge_plan(
                row["document_id"],
                (row["source_token_count"] + size - 1) // size,
                fan_in=2,
            )
            for row in manifest["documents"]
        }
        session = create_session(result, sample_interval_seconds=1.0)
        started, wall = time.monotonic_ns(), time.time_ns()
        native, partitions, summaries = [], [], []

        for partition in range(config["execution"]["partitions"]):
            task = dict(
                host=f"worker-{partition % p}",
                pid=100 + partition % p,
                stage_id=3,
                partition_id=partition,
                task_attempt_id=partition,
                attempt_number=0,
            )
            trace = EventTrace(session, scope="document", task=task)
            trace.host = task["host"]
            beginning, launch = time.monotonic_ns(), time.time_ns() // 10**6
            identifiers = [
                a["document_id"]
                for a in assignments["assignments"]
                if a["partition_id"] == partition
            ]
            documents = []
            for identifier in identifiers:
                row = next(
                    r for r in manifest["documents"] if r["document_id"] == identifier
                )
                documents.append(
                    TokenizedDocument(identifier, (10,) * row["source_token_count"])
                )

            completed = summarize_partition(
                documents,
                BatchBackend(),
                plans=plans,
                width=config["batching"]["chunk_width"],
                admission=config["batching"]["max_inflight_documents"],
                max_source_tokens=size,
                trace=trace,
            )
            executions = [asdict(execution) for execution in completed]
            summaries.extend(asdict(execution.summary) for execution in completed)
            trace.emit("gpu_sample", utilization_percent=50, memory_used_bytes=300)
            finished, finish_ms = time.monotonic_ns(), time.time_ns() // 10**6 + 1
            calls = [
                e["statistics"]
                for e in read_events(session)
                if e["event"] == "call_completed" and e["task"] == task
            ]
            partitions.append(
                dict(
                    partition_id=partition,
                    task=task,
                    document_ids=identifiers,
                    executions=executions,
                    measurements=calls,
                    started_monotonic_ns=beginning,
                    finished_monotonic_ns=finished,
                )
            )
            native.append(
                dict(
                    Event="SparkListenerTaskEnd",
                    **{
                        "Stage ID": 3,
                        "Task Info": {
                            "Task ID": partition,
                            "Attempt": 0,
                            "Launch Time": launch,
                            "Finish Time": finish_ms,
                        },
                        "Task End Reason": {"Reason": "Success"},
                        "Task Metrics": {},
                    },
                )
            )

        native.append(dict(Event="SparkListenerApplicationEnd"))
        (result / "raw/spark-events/events_1_fixture").write_text(
            "".join(json.dumps(row) + "\n" for row in native)
        )
        values = {
            "resolved-config.json": config,
            "assignments.json": assignments,
            "input-manifest.json": manifest,
            "corpus.json": [
                dict(
                    document_id=row["document_id"],
                    text=row["document_id"],
                    reference_summary="ref-" + row["document_id"],
                )
                for row in manifest["documents"]
            ],
            "summaries.json": summaries,
            "accepted.json": dict(
                success=True,
                mode=argument("--run-purpose"),
                document_count=2,
                source_tokens=12,
                manifest_sha256=digest(manifest_bytes),
                summaries={
                    row["document_id"]: digest(row["summary"].encode())
                    for row in summaries
                },
            ),
            "timing.json": dict(
                start_monotonic_ns=started,
                finish_monotonic_ns=started + duration * 10**9,
                start_wall_time_ns=wall,
                finish_wall_time_ns=wall + duration * 10**9,
                complete_job_seconds=duration,
                phases={},
            ),
            "analysis-complete.json": dict(success=True),
            "source-hashes.json": {
                name.removeprefix("source/"): sha
                for name, sha in plan["files"].items()
                if name.startswith("source/src/")
            },
            "partition-results.json": partitions,
            "worker-pool.json": {
                "replicas": [
                    dict(
                        model_identity=dict(host=f"worker-{i}"), warmup_measurements=[]
                    )
                    for i in range(p)
                ]
            },
            "plans.json": {key: asdict(value) for key, value in plans.items()},
        }

        for name, value in values.items():
            write_new(result / name, value)

        analyze_run(result)
        evaluate_run(result)
        log.write("fixture process completed\n")

        return 0

    def execute(self, directory, **kwargs):
        with redirect_stdout(io.StringIO()):
            return run_campaign(directory, **kwargs)

    def test_chunk_size_grid_freezes_and_reports_from_exact_coverage_traces(self):
        conditions = [
            dict(
                id=f"s{size}-b{width}",
                manifest=str(self.calibration),
                partition_policy="token_balanced",
                chunk_source_tokens=size,
                chunk_width=width,
            )
            for size in (2, 4, 8)
            for width in (1, 2)
        ]
        comparison = dict(
            id="sizes",
            kind="chunk_size_batching",
            conditions=[row["id"] for row in conditions],
        )
        directory, plan = self.freeze(
            repetitions=1, conditions=conditions, comparisons=[comparison]
        )

        self.assertEqual(
            len({row["assignments_sha256"] for row in plan["conditions"]}), 1
        )
        self.assertEqual(
            [
                read_json(directory / row["config"])["chunking"]["max_source_tokens"]
                for row in plan["conditions"]
            ],
            [2, 2, 4, 4, 8, 8],
        )
        self.assertFalse(
            report_campaign(directory)["chunk_size_batching"][0]["complete"]
        )
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 6)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        groups = report["chunk_size_batching"][0]

        self.assertTrue(groups["complete"])
        pairs = [item["repetitions"][0] for item in groups["batching_by_chunk_size"]]

        self.assertEqual(
            [pair["baseline"]["work"]["chunk_calls"] for pair in pairs], [7, 4, 2]
        )
        self.assertEqual(
            [pair["baseline"]["work"].get("merge_calls", 0) for pair in pairs],
            [5, 2, 0],
        )
        self.assertEqual(pairs[0]["candidate"]["achieved_max_chunk_width"], 2)
        self.assertTrue(all(pair["processing_graph_equal"] for pair in pairs))
        self.assertFalse(
            groups["chunk_size_effects"][0]["repetitions"][0]["processing_graph_equal"]
        )
        self.assertEqual(report_campaign(directory), report)

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_export_revalidates_tables_and_figures_and_reproduces_after_campaign_relocation(
        self,
    ):
        from spark_llm_summarization.artifacts import file_sha256
        from spark_llm_summarization.experiments.bundles import result_file_signatures
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, _ = self.freeze()
        self.execute(directory, executor=self.successful_executor)
        before = {
            name: file_sha256(directory / name)
            for name in result_file_signatures(directory)
        }
        first = self.root / "export-one"
        provenance = export_campaign(directory, first)

        self.assertTrue(provenance["complete"])

        with (first / "tables/conditions.csv").open() as stream:
            conditions = {row["condition_id"]: row for row in csv.DictReader(stream)}

        self.assertEqual(
            conditions["token_balanced-p2"]["complete_job_seconds_median"], "5"
        )
        self.assertEqual(conditions["token_balanced-p2"]["completed_repetitions"], "3")
        data = read_json(first / "plot-data.json")
        scaling = [
            point
            for point in data["comparisons"]
            if point["kind"] == "strong_scaling"
            and point["series"] == "token_balanced"
            and point["level"] == 2
            and point["metric"] == "speedup"
        ]

        self.assertEqual(scaling[0]["statistics"]["median"], 2)
        self.assertEqual(len(scaling[0]["observations"]), 3)
        self.assertIn(
            "Calibration (not benchmark)", (first / "tables/conditions.tex").read_text()
        )
        after = {
            name: file_sha256(directory / name)
            for name in result_file_signatures(directory)
        }

        self.assertEqual(before, after)
        relocated = self.root / "relocated-campaign"
        shutil.copytree(directory, relocated)
        second = self.root / "export-two"
        repeated = export_campaign(relocated, second)

        self.assertEqual(repeated, provenance)

        for name in provenance["output_files"]:
            self.assertEqual(
                (first / name).read_bytes(), (second / name).read_bytes(), name
            )

        pngs = sorted((first / "figures").glob("*.png"))

        self.assertTrue(pngs)
        from PIL import Image

        with Image.open(pngs[0]) as image:
            self.assertGreater(image.width, 500)
            self.assertGreater(image.height, 300)
            self.assertGreater(len(image.getcolors(image.width * image.height)), 10)

    @unittest.skipUnless(
        importlib.util.find_spec("matplotlib"),
        "Install the analysis extra for figure checks",
    )
    def test_export_ignores_stale_reports_and_omits_invalid_run_numbers_and_contrasts(
        self,
    ):
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, plan = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)
        run = next(
            row for row in plan["order"] if row["condition_id"] == "equal_count-p1"
        )
        result = attempts_for(directory, run["run_id"])[0] / "result"
        metrics = read_json(result / "metrics.json")
        metrics["complete_job_seconds"] = 0.001
        (result / "metrics.json").write_bytes(json_bytes(metrics))
        (directory / "reports").mkdir()
        (directory / "reports/summary.json").write_text('{"invented_performance":123}')
        output = self.root / "export-invalid"
        provenance = export_campaign(directory, output)

        self.assertFalse(provenance["complete"])

        with (output / "tables/runs.csv").open() as stream:
            rows = {row["condition_id"]: row for row in csv.DictReader(stream)}

        self.assertEqual(rows["equal_count-p1"]["state"], "invalid")
        self.assertEqual(rows["equal_count-p1"]["complete_job_seconds"], "")
        data = read_json(output / "plot-data.json")
        invalid_points = [
            point
            for point in data["comparisons"]
            if point["kind"] == "strong_scaling" and point["series"] == "equal_count"
        ]

        self.assertTrue(invalid_points)
        self.assertTrue(
            all(
                point["statistics"]["n"] == 0 and point["statistics"]["median"] is None
                for point in invalid_points
            )
        )
        self.assertIn("INCOMPLETE", (output / "tables/conditions.tex").read_text())
        self.assertNotIn(
            "invented_performance", (output / "campaign-summary.json").read_text()
        )

    def test_export_rejects_overwrites_active_runners_and_evidence_changes_before_publication(
        self,
    ):
        from spark_llm_summarization.experiments.exports import export_campaign

        directory, _ = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)

        with self.assertRaises(ValueError):
            export_campaign(directory, directory / "export")

        existing = self.root / "existing-export"
        existing.mkdir()

        with self.assertRaises(FileExistsError):
            export_campaign(directory, existing)

        output = self.root / "failed-export"

        with campaign_lock(directory), self.assertRaises(RuntimeError):
            export_campaign(directory, output)

        def changed_inputs(data, destination):
            (directory / "unexpected-evidence.txt").write_text(
                "changed during rendering"
            )

            return []

        with patch(
            "spark_llm_summarization.experiments.exports.render_figures",
            side_effect=changed_inputs,
        ):
            with self.assertRaisesRegex(ValueError, "evidence changed"):
                export_campaign(directory, output)

        self.assertFalse(output.exists())

    def test_chunk_size_override_rejects_context_overflow_before_creating_campaign(
        self,
    ):
        row = dict(
            id="too-large", manifest=str(self.calibration), chunk_source_tokens=32768
        )

        with self.assertRaisesRegex(ValueError, "prompt"):
            self.freeze(repetitions=1, conditions=[row])

        self.assertFalse((self.root / "campaign").exists())

    def test_chunk_size_example_freezes_without_model_or_corpus_reads(self):
        template = ROOT / "configs/experiments/chunk-size-batching.example.toml"
        text = template.read_text().replace("../local.toml", str(self.base))
        text = text.replace(
            "../../data/processed/workloads-development/calibration.json",
            str(self.calibration),
        )
        text = text.replace(
            "../../data/processed/workloads-development/high.json", str(self.evaluation)
        )
        spec = self.root / "example.toml"
        spec.write_text(text)

        with patch(
            "spark_llm_summarization.execution.pipeline.prepare_workload",
            side_effect=AssertionError("Unexpected corpus read"),
        ):
            plan = freeze_campaign(spec, self.root / "example-campaign")

        self.assertEqual(len(plan["conditions"]), 10)
        self.assertEqual(len(plan["order"]), 30)
        configs = [
            read_json(self.root / "example-campaign" / condition["config"])
            for condition in plan["conditions"]
        ]

        self.assertEqual(
            [
                (
                    config["chunking"]["max_source_tokens"],
                    config["batching"]["chunk_width"],
                )
                for config in configs
            ],
            [
                (size, width)
                for size in (2048, 4096, 8192, 12288, 16384)
                for width in (1, 2)
            ],
        )
        self.assertEqual(plan["comparisons"][0]["kind"], "chunk_size_batching")

    def staged_conditions(self):
        return [
            dict(
                id=f"{policy}-p{workers}",
                manifest=str(self.calibration),
                gpu_workers=workers,
                partitions=3,
                partition_policy=policy,
                stage="baseline" if workers == 1 else "scaling",
            )
            for workers in (1, 2)
            for policy in ("equal_count", "token_balanced")
        ]

    def test_stage_boundaries_preserve_randomized_pairs_repetitions_and_resume(self):
        conditions = self.staged_conditions()
        directory, plan = self.freeze(
            conditions=conditions, stage_order=["baseline", "scaling"]
        )
        _, repeated = self.freeze(
            conditions=conditions,
            stage_order=["baseline", "scaling"],
            name="repeated-stages",
        )

        self.assertEqual(plan["order"], repeated["order"])
        self.assertEqual(
            [row["stage"] for row in plan["order"]], ["baseline"] * 6 + ["scaling"] * 6
        )

        for a, b in zip(plan["order"][::2], plan["order"][1::2]):
            self.assertEqual(
                (a["stage"], a["repetition"], a["pair_key"]),
                (b["stage"], b["repetition"], b["pair_key"]),
            )
            self.assertNotEqual(a["condition_id"], b["condition_id"])

        self.assertEqual(
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            ),
            6,
        )
        partial = report_campaign(directory)

        self.assertEqual(
            partial["stages"], dict(baseline=dict(success=6), scaling=dict(pending=6))
        )
        self.assertFalse(partial["complete"])
        self.assertEqual(
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            ),
            0,
        )
        self.assertEqual(
            self.execute(
                directory, through_stage="scaling", executor=self.successful_executor
            ),
            6,
        )
        self.assertTrue(report_campaign(directory)["complete"])
        self.assertEqual(len(self.calls), 12)
        from spark_llm_summarization.experiments.export_data import collect_export_data

        _, exported = collect_export_data(directory)

        self.assertEqual(
            {row["campaign_stage"] for row in exported["runs"]}, {"baseline", "scaling"}
        )

    def test_invalid_stage_declarations_and_split_policy_pairs_fail_before_freezing(
        self,
    ):
        for corruption in (
            "no_order",
            "empty",
            "duplicate",
            "unused",
            "missing",
            "unknown",
            "split_pair",
        ):
            conditions = self.staged_conditions()
            stages = ["baseline", "scaling"]

            if corruption == "no_order":
                stages = None
            elif corruption == "empty":
                stages = []
            elif corruption == "duplicate":
                stages.append("baseline")
            elif corruption == "unused":
                stages.append("unused")
            elif corruption == "missing":
                conditions[0].pop("stage")
            elif corruption == "unknown":
                conditions[0]["stage"] = "unknown"
            else:
                conditions[0]["stage"] = "scaling"

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                self.freeze(conditions=conditions, stage_order=stages)

            self.assertFalse((self.root / "campaign").exists())

    def test_later_stage_requires_valid_prior_results_and_explicit_retry_can_recover(
        self,
    ):
        for corruption in ("failed", "excluded", "unfinished", "invalid"):
            directory, plan = self.freeze(
                repetitions=1,
                conditions=self.staged_conditions(),
                stage_order=["baseline", "scaling"],
                name="blocked-stage-" + corruption,
            )
            self.execute(
                directory, through_stage="baseline", executor=self.successful_executor
            )
            identifier = plan["order"][0]["run_id"]
            attempt = attempts_for(directory, identifier)[0]

            if corruption == "failed":
                (attempt / "status.json").write_bytes(json_bytes(dict(success=False)))
            elif corruption == "excluded":
                exclude_attempt(
                    directory,
                    identifier,
                    1,
                    rule="external_workload",
                    reason="Fixture external activity",
                )
            elif corruption == "unfinished":
                (attempt / "status.json").unlink()
            else:
                metrics = read_json(attempt / "result/metrics.json")
                metrics["complete_job_seconds"] = 0.001
                (attempt / "result/metrics.json").write_bytes(json_bytes(metrics))

            before = len(self.calls)
            with (
                self.subTest(corruption=corruption),
                self.assertRaisesRegex(RuntimeError, "earlier run"),
            ):
                self.execute(
                    directory,
                    through_stage="scaling",
                    executor=self.successful_executor,
                )

            self.assertEqual(len(self.calls), before)
            self.assertEqual(
                self.execute(
                    directory,
                    through_stage="scaling",
                    retry_incomplete=True,
                    executor=self.successful_executor,
                ),
                3,
            )
            self.assertTrue(report_campaign(directory)["complete"])

        with self.assertRaises(ValueError):
            self.execute(
                directory, through_stage="unknown", executor=self.successful_executor
            )

    def test_freeze_is_model_free_paired_reproducible_and_reuses_scaling_membership(
        self,
    ):
        with patch(
            "spark_llm_summarization.execution.pipeline.prepare_workload",
            side_effect=AssertionError("Unexpected corpus read"),
        ):
            directory, first = self.freeze()

        _, same = self.freeze(name="same")
        _, changed = self.freeze(seed=99, name="changed")

        self.assertEqual(first["order"], same["order"])
        self.assertNotEqual(first["order"], changed["order"])
        self.assertEqual(len(first["order"]), 12)

        for left, right in zip(first["order"][::2], first["order"][1::2]):
            self.assertEqual(
                (left["repetition"], left["pair_key"]),
                (right["repetition"], right["pair_key"]),
            )
            self.assertNotEqual(left["condition_id"], right["condition_id"])

        for policy in ("equal_count", "token_balanced"):
            group = [c for c in first["conditions"] if c["policy"] == policy]

            self.assertEqual(len({c["assignments_sha256"] for c in group}), 1)

        self.assertEqual(
            [c["assignments_sha256"] for c in first["conditions"]],
            [c["assignments_sha256"] for c in changed["conditions"]],
        )
        self.assertEqual(load_campaign(directory), first)

    def test_frozen_inputs_and_source_edits_are_detected(self):
        for target in ("source/src/spark_llm_summarization/config.py", "plan.json"):
            directory, plan = self.freeze(
                name="tamper-" + target.split("/")[-1].replace(".", "-")
            )
            (directory / target).write_text("changed")

            with self.assertRaises(ValueError):
                load_campaign(directory)

    def test_published_attempt_records_cannot_replace_earlier_measurements(self):
        path = self.root / "status.json"
        write_new(path, dict(success=False, error="original failure"))
        before = path.read_bytes()

        with self.assertRaises(FileExistsError):
            write_new(path, dict(success=True))

        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(list(self.root.glob(".status.json-*")), [])

    def test_relocated_campaign_commands_use_frozen_source_and_timed_assignments(self):
        directory, plan = self.freeze()
        moved = self.root / "moved"
        shutil.move(directory, moved)
        load_campaign(moved)
        run = plan["order"][0]
        command = run_command(moved, plan, run, moved / "attempts" / "example")

        self.assertIn(
            str(moved.resolve() / "source/scripts/submit_cluster.py"), command
        )
        self.assertIn("--expected-assignments", command)
        self.assertNotIn("--assignments", command)
        self.assertTrue(Path(command[command.index("--manifest") + 1]).is_file())

    def test_benchmark_requires_repetitions_disjoint_calibration_and_exclusion_rules(
        self,
    ):
        for repetitions, rules in ((2, True), (3, False)):
            with self.assertRaises(ValueError):
                self.freeze(
                    purpose="benchmark",
                    repetitions=repetitions,
                    rules=rules,
                    name=f"bad-{repetitions}",
                )

        overlap = read_json(self.evaluation)
        overlap["documents"] = read_json(self.calibration)["documents"]
        overlap["statistics"] = workload_statistics(overlap["documents"])
        self.evaluation.write_bytes(json_bytes(overlap))

        with self.assertRaisesRegex(ValueError, "overlaps"):
            self.freeze(purpose="benchmark", name="overlap")

    def test_duplicate_cells_and_unsupported_batch_treatments_fail_before_output(self):
        row = dict(id="first", manifest=str(self.calibration), gpu_workers=1)
        for conditions in (
            [row, {**row, "id": "duplicate"}],
            [{**row, "chunk_width": 0}],
        ):
            with self.assertRaises(ValueError):
                self.freeze(conditions=conditions)

            self.assertFalse((self.root / "campaign").exists())

    def test_execution_resume_and_reports_use_each_policy_own_baseline(self):
        directory, plan = self.freeze()

        self.assertEqual(self.execute(directory, executor=self.successful_executor), 12)
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 0)
        self.assertEqual(len(self.calls), 12)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(success=12))

        for comparison in report["policy_comparisons"]:
            self.assertTrue(comparison["complete"])
            self.assertEqual(comparison["seconds_saved"]["n"], 3)

        for series in report["strong_scaling"]:
            member = next(
                c for c in plan["conditions"] if c["id"] in series["condition_ids"]
            )
            expected = 1.5 if member["policy"] == "equal_count" else 2.0

            self.assertEqual(series["by_gpu_count"]["2"]["speedup"]["median"], expected)
            self.assertEqual(
                series["by_gpu_count"]["2"]["efficiency"]["median"], expected / 2
            )

        self.assertTrue((directory / "reports/runs.csv").is_file())

    def test_reports_reject_changed_metrics_timing_quality_and_missing_raw_calls(self):
        for corruption in ("duration", "timing", "tokens", "quality", "raw_calls"):
            with self.subTest(corruption=corruption):
                directory, plan = self.freeze(repetitions=1, name="audit-" + corruption)
                self.execute(directory, executor=self.successful_executor)
                result = (
                    attempts_for(directory, plan["order"][0]["run_id"])[-1] / "result"
                )
                metrics = read_json(result / "metrics.json")

                if corruption in ("duration", "timing"):
                    metrics["complete_job_seconds"] = 0.001
                    (result / "metrics.json").write_bytes(json_bytes(metrics))

                    if corruption == "timing":
                        timing = read_json(result / "timing.json")
                        timing["complete_job_seconds"] = 0.001
                        (result / "timing.json").write_bytes(json_bytes(timing))
                elif corruption == "tokens":
                    metrics["work"]["generated_tokens"] = 1
                    (result / "metrics.json").write_bytes(json_bytes(metrics))
                elif corruption == "quality":
                    quality = read_json(result / "quality.json")
                    quality["mean"]["fmeasure"] = 1.0
                    (result / "quality.json").write_bytes(json_bytes(quality))
                else:
                    for path in (result / "raw/traces").glob("*.jsonl"):
                        rows = [
                            json.loads(line) for line in path.read_text().splitlines()
                        ]
                        path.write_text(
                            "".join(
                                json.dumps(row) + "\n"
                                for row in rows
                                if row["event"] != "call_completed"
                            )
                        )

                report = report_campaign(directory)

                self.assertFalse(report["complete"])
                self.assertEqual(report["run_states"], dict(invalid=1, success=3))
                invalid = next(
                    row for row in report["runs"] if row["state"] == "invalid"
                )

                self.assertNotIn("complete_job_seconds", invalid)
                original = (result / "metrics.json").read_bytes()

                self.assertEqual(
                    self.execute(
                        directory,
                        retry_incomplete=True,
                        executor=self.successful_executor,
                    ),
                    1,
                )
                self.assertTrue(report_campaign(directory)["complete"])
                self.assertEqual((result / "metrics.json").read_bytes(), original)

    def test_failure_stops_execution_and_only_explicit_retry_adds_attempt(self):
        directory, plan = self.freeze(repetitions=1)

        self.assertEqual(self.execute(directory, executor=lambda *a, **k: 7), 1)
        failed_id = plan["order"][0]["run_id"]
        original = attempts_for(directory, failed_id)[0]
        before = (original / "status.json").read_bytes()
        self.execute(directory, executor=self.successful_executor)

        self.assertEqual(len(attempts_for(directory, failed_id)), 1)
        self.assertFalse(report_campaign(directory)["complete"])
        self.execute(
            directory, retry_incomplete=True, executor=self.successful_executor
        )

        self.assertEqual(len(attempts_for(directory, failed_id)), 2)
        self.assertEqual((original / "status.json").read_bytes(), before)
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(failed=1, success=4))
        request = read_json(attempts_for(directory, failed_id)[-1] / "request.json")

        self.assertTrue(request["retried_outside_original_order"])

    def test_missing_acceptance_or_changed_source_is_failure_even_with_zero_exit(self):
        for corruption in ("marker", "source", "assignment"):
            with self.subTest(corruption=corruption):
                directory, plan = self.freeze(
                    repetitions=1, name="corrupt-" + corruption
                )

                def incomplete(command, **kwargs):
                    self.successful_executor(command, **kwargs)
                    result = Path(command[command.index("--output") + 1])

                    if corruption == "marker":
                        (result / "analysis-complete.json").unlink()
                    elif corruption == "source":
                        (result / "source-hashes.json").write_text("{}")
                    else:
                        (result / "assignments.json").write_text("{}")

                    return 0

                self.execute(directory, executor=incomplete)
                report = report_campaign(directory)

                self.assertEqual(report["run_states"]["failed"], 1)
                self.assertEqual(report["run_states"]["pending"], 3)
                self.assertEqual(
                    report["conditions"][plan["order"][0]["condition_id"]][
                        "completed_repetitions"
                    ],
                    0,
                )

    def test_exclusion_is_predeclared_retained_and_does_not_supply_a_repetition(self):
        directory, plan = self.freeze(repetitions=1)
        self.execute(directory, executor=self.successful_executor)
        identifier = plan["order"][0]["run_id"]

        with self.assertRaises(ValueError):
            exclude_attempt(directory, identifier, 1, rule="undeclared", reason="test")

        exclude_attempt(
            directory,
            identifier,
            1,
            rule="external_workload",
            reason="Fixture: unrelated activity observed",
        )

        self.assertFalse(report_campaign(directory)["complete"])
        self.assertEqual(self.execute(directory, executor=self.successful_executor), 0)
        self.assertEqual(
            self.execute(
                directory, retry_incomplete=True, executor=self.successful_executor
            ),
            1,
        )
        report = report_campaign(directory)

        self.assertTrue(report["complete"])
        self.assertEqual(report["attempt_states"], dict(excluded=1, success=4))

    def test_concurrent_campaign_runner_is_rejected_and_interrupt_is_retained(self):
        directory, plan = self.freeze(repetitions=1)

        with campaign_lock(directory), self.assertRaises(RuntimeError):
            self.execute(directory, executor=self.successful_executor)

        def interrupt(*args, **kwargs):
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            self.execute(directory, executor=interrupt)

        attempt = attempts_for(directory, plan["order"][0]["run_id"])[0]

        self.assertEqual(attempt_state(attempt), "interrupted")
        self.assertEqual(
            read_json(attempt / "status.json")["error"], "KeyboardInterrupt"
        )
        unfinished = (
            directory / "attempts" / plan["order"][1]["run_id"] / "attempt-0001"
        )
        unfinished.mkdir(parents=True)

        self.assertEqual(attempt_state(unfinished), "unfinished")
        self.assertEqual(report_campaign(directory)["run_states"]["unfinished"], 1)

    def test_execution_policy_group_freezes_and_exports_missing_pairs_offline(self):
        from spark_llm_summarization.experiments.exports import export_campaign

        conditions = [
            dict(
                id=mode, manifest=str(self.calibration), gpu_workers=1,
                partitions=3, partition_policy="equal_count", scheduling_mode=mode,
            )
            for mode in ("document_owned", "independent_chunks")
        ]
        comparisons = [dict(
            id="execution", kind="execution_policy",
            conditions=[condition["id"] for condition in conditions],
        )]

        directory, plan = self.freeze(
            repetitions=1, conditions=conditions, comparisons=comparisons
        )
        self.assertEqual(plan["comparisons"], comparisons)
        self.assertEqual(len({row["assignments_sha256"] for row in plan["conditions"]}), 1)
        self.assertEqual(len({row["pair_key"] for row in plan["conditions"]}), 2)

        output = self.root / "execution-export"
        provenance = export_campaign(directory, output)
        report = read_json(output / "campaign-summary.json")
        group = report["execution_policy_comparisons"][0]

        self.assertFalse(provenance["complete"])
        self.assertEqual(group["completed_repetitions"], 0)
        self.assertEqual(len(group["incomplete_repetitions"]), 1)
        self.assertEqual(group["seconds_saved"]["n"], 0)
        self.assertTrue((output / "tables/execution-policy-pairs.csv").is_file())

    def test_bounded_run_keeps_unexecuted_order_and_missing_baselines_explicit(self):
        directory, plan = self.freeze()

        self.assertEqual(
            self.execute(directory, executor=self.successful_executor, max_runs=1), 1
        )
        self.assertEqual(read_json(directory / "plan.json")["order"], plan["order"])
        report = report_campaign(directory)

        self.assertEqual(report["run_states"], dict(success=1, pending=11))
        self.assertFalse(report["complete"])
        self.assertTrue(
            all(not group["complete"] for group in report["policy_comparisons"])
        )


if __name__ == "__main__":
    unittest.main()
