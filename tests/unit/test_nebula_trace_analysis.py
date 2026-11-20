"""Check offline trace accounting, pairing and retained-input boundaries."""

from collections import Counter
import copy
from pathlib import Path
import tempfile
import unittest

from spark_llm_summarization.measurement.nebula_trace_analysis import (
    analyze_saved_traces,
    grouped_reports,
    length_groups,
    reconcile_work,
    report_medians,
    summarize_trace,
)


def shared_batch_fixture() -> tuple[list[dict], dict, list[dict], dict]:
    events, plans, documents = [], {}, []
    config = dict(
        chunking=dict(max_source_tokens=2048),
        batching=dict(chunk_width=2, merge_width=1),
    )
    task = dict(attempt_number=0, task_attempt_id=1)
    for identifier, source, generated, ending in [("A", 4, 5, 5), ("B", 3, 3, 6)]:
        common = dict(
            run_id="synthetic", scope="document", host="worker", pid=1, task=task
        )
        documents.append(dict(document_id=identifier, source_token_count=source))
        plans[identifier] = dict(
            chunk_count=1, nodes=[], final_node_id="chunk:0", max_summary_tokens=1024
        )
        events.append(
            dict(
                common, event="document_started", document_id=identifier, monotonic_ns=0
            )
        )
        fields = dict(
            document_id=identifier,
            node_id="chunk:0",
            call_id=identifier + "/chunk:0",
            batch_id="shared",
            predecessor_ids=[],
        )
        stats = dict(
            stage="chunk",
            input_tokens=source + 2,
            payload_input_tokens=source,
            prompt_tokens=2,
            generated_tokens=generated,
            payload_tokens=generated - 1,
            padding_tokens=4 - source,
            eos_inactive_slots=5 - generated,
            batch_width=2,
            generation_seconds=2.0,
            eos_reached=True,
            hit_token_cap=False,
        )
        clock = dict(
            dependency_ready_ns=0,
            queue_entry_ns=100_000_000,
            dispatch_ns=1_000_000_000,
            gpu_start_ns=2_000_000_000,
            gpu_end_ns=4_000_000_000,
            output_available_ns=4_100_000_000,
        )
        for event, when in [
            ("call_queued", clock["queue_entry_ns"]),
            ("call_dispatched", clock["dispatch_ns"]),
            ("request_prepared", 1_500_000_000),
            ("gpu_execution_started", clock["gpu_start_ns"]),
            ("gpu_execution_finished", clock["gpu_end_ns"]),
            ("output_available", clock["output_available_ns"]),
        ]:
            events.append(dict(common, **fields, event=event, monotonic_ns=when))
        events.append(
            dict(
                common,
                **fields,
                **clock,
                event="call_completed",
                monotonic_ns=4_200_000_000,
                statistics=stats,
            )
        )
        events.append(
            dict(
                common,
                event="document_completed",
                document_id=identifier,
                final_call_id=fields["call_id"],
                monotonic_ns=ending * 1_000_000_000,
            )
        )

    return events, plans, documents, config


class TraceAnalysisTests(unittest.TestCase):
    def test_length_groups_use_source_rank_and_id_ties(self):
        documents = [
            dict(document_id=f"r{index:03d}", source_token_count=100)
            for index in reversed(range(500))
        ]

        groups = length_groups(documents, 3)

        self.assertEqual(Counter(groups.values()), {1: 166, 2: 167, 3: 167})
        self.assertEqual(groups["r165"], 1)
        self.assertEqual(groups["r166"], 2)
        self.assertEqual(groups["r333"], 3)

    def test_shared_batch_counted_once_while_report_intervals_overlap(self):
        events, plans, documents, config = shared_batch_fixture()

        reports, run = summarize_trace(events, plans, documents, config)

        self.assertEqual(run["chunk_batches"], 1)
        self.assertEqual(run["chunk_generate_seconds"], 2.0)
        self.assertEqual(run["mean_chunk_batch_width"], 2.0)
        self.assertEqual(run["full_chunk_batch_percent"], 100.0)
        self.assertEqual([row["report_elapsed_seconds"] for row in reports], [5.0, 6.0])
        self.assertEqual(
            [row["touched_gpu_interval_seconds"] for row in reports], [2.0, 2.0]
        )
        self.assertEqual(run["chunk_inactive_generation_slot_percent"], 20.0)
        self.assertEqual(run["padding_input_slot_percent"], 100 / 12)

    def test_missing_logical_event_rejects_partial_trace(self):
        events, plans, documents, config = shared_batch_fixture()
        events = [
            row
            for row in events
            if not (row["event"] == "call_dispatched" and row["document_id"] == "A")
        ]

        with self.assertRaisesRegex(ValueError, "Incomplete or duplicate call"):
            summarize_trace(events, plans, documents, config)

    def test_report_interval_must_use_same_worker_clock(self):
        events, plans, documents, config = shared_batch_fixture()
        next(row for row in events if row["event"] == "document_completed")["host"] = (
            "other-worker"
        )

        with self.assertRaisesRegex(ValueError, "crosses worker clocks"):
            summarize_trace(events, plans, documents, config)

    def test_inconsistent_shared_timer_rejected(self):
        events, plans, documents, config = shared_batch_fixture()
        next(row for row in events if row["event"] == "call_completed")["statistics"][
            "generation_seconds"
        ] = 3.0

        with self.assertRaisesRegex(ValueError, "inconsistent stage or timer"):
            summarize_trace(events, plans, documents, config)

    def test_counter_reconciliation_rejects_double_counted_batch_time(self):
        events, plans, documents, config = shared_batch_fixture()
        reports, run = summarize_trace(events, plans, documents, config)
        metrics = dict(
            document_count=2,
            work=dict(
                input_tokens=11,
                payload_input_tokens=7,
                prompt_tokens=4,
                generated_tokens=8,
                payload_tokens=6,
                padding_tokens=1,
                eos_inactive_slots=2,
                chunk_calls=2,
                merge_calls=0,
            ),
            work_by_stage=dict(chunk=dict(generate_timer_seconds=2.0)),
        )

        reconcile_work(reports, run, metrics)
        doubled = dict(run, chunk_generate_seconds=4.0)

        with self.assertRaisesRegex(ValueError, "Unique chunk batch time"):
            reconcile_work(reports, doubled, metrics)
        changed = copy.deepcopy(metrics)
        changed["work"]["generated_tokens"] = 9
        with self.assertRaisesRegex(ValueError, "generated_tokens"):
            reconcile_work(reports, run, changed)

    def test_pair_before_collapsing_repetitions_and_count_reports_once(self):
        rows = []
        for repetition, baseline, candidate in [
            (1, 10, 2),
            (2, 100, 50),
            (3, 1000, 200),
        ]:
            for condition, seconds in [
                ("s2048-b1", baseline),
                ("s2048-b15", candidate),
            ]:
                rows.append(
                    dict(
                        model="synthetic",
                        condition_id=condition,
                        run_id=f"r{repetition}-{condition}",
                        repetition=repetition,
                        document_id="A",
                        source_tokens=100,
                        length_stratum=1,
                        length_bin=1,
                        report_elapsed_seconds=seconds,
                        generated_tokens=10,
                        chunk_generated_tokens=10,
                        chunk_eos_inactive_slots=0,
                        final_generated_tokens=10,
                        final_cap_hit_fraction=float(
                            condition == "s2048-b15" and repetition == 1
                        ),
                        chunk_calls=1,
                        merge_calls=0,
                        chunk_width_exposure=1,
                    )
                )

        collapsed = report_medians(rows)
        candidate = next(row for row in collapsed if row["condition_id"] == "s2048-b15")
        strata = grouped_reports(collapsed, "length_stratum")

        self.assertEqual(len(collapsed), 2)
        self.assertEqual(candidate["paired_report_latency_ratio"], 5.0)
        self.assertEqual(candidate["report_elapsed_seconds"], 50.0)
        self.assertAlmostEqual(candidate["final_cap_hit_fraction"], 1 / 3)
        self.assertEqual([row["reports"] for row in strata], [1, 1])
        with self.assertRaisesRegex(ValueError, "three timing observations"):
            report_medians(rows[:-1])

    def test_existing_output_rejected_before_reading_inputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "results/existing"
            output.mkdir(parents=True)
            marker = output / "keep.txt"
            marker.write_text("retained")

            with self.assertRaisesRegex(ValueError, "new local results directory"):
                analyze_saved_traces(
                    root, root / "missing.json", root / "missing.json", {}, output
                )

            self.assertEqual(marker.read_text(), "retained")


if __name__ == "__main__":
    unittest.main()
