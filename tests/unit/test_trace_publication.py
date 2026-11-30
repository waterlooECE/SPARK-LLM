"""Keep trace publication descriptive, complete and bound to accepted jobs."""

import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.nebula_14b import EVIDENCE
from spark_llm_summarization.publication.trace_analysis import (
    DIRECTORY,
    checked_trace_analysis,
    trace_charts,
)

ROOT = Path(__file__).resolve().parents[2]


class TracePublicationTests(unittest.TestCase):
    def test_chart_sources_reuse_report_medians_and_unique_batch_timers(self):
        report = checked_trace_analysis(ROOT)
        charts = trace_charts(report)

        self.assertEqual(set(charts), {f"T{number:02d}" for number in range(1, 12)})
        self.assertEqual(len(report["runs"]), 99)
        self.assertEqual(
            report["quality_verdicts"], dict.fromkeys(("1.5B", "7B", "14B"), "inconclusive")
        )
        self.assertEqual(len(charts["T01"]["series"][0]["values"]), 10)
        self.assertEqual(charts["T10"]["title"], "Qwen2.5-14B")
        self.assertEqual(len(charts["T10"]["source_runs"]), 9)
        self.assertEqual(charts["T03"]["series"][0]["values"], [1, 2, 4, 8, 12, 15])
        self.assertAlmostEqual(
            charts["T03"]["series"][1]["values"][-1], 9.363036303630363
        )
        self.assertAlmostEqual(
            charts["T04"]["series"][1]["values"][-1], 45.53064179212028
        )
        self.assertEqual(charts["T07"]["categories"], ["1", "2", "4", "8", "12", "15"])
        self.assertEqual(
            [series["name"] for series in charts["T07"]["series"]],
            ["Chunk batches", "Scalar merges"],
        )

    def test_changed_retained_bytes_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / DIRECTORY
            shutil.copytree(ROOT / DIRECTORY, directory)
            (directory / "length-bins.csv").write_text("changed measurement")

            with self.assertRaisesRegex(ValueError, "Changed trace-analysis evidence"):
                checked_trace_analysis(root)

    def test_rebound_partial_or_reclassified_evidence_rejected(self):
        for fault in (
            "missing_run",
            "quality_claim",
            "wrong_merge_share",
            "missing_report",
        ):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                directory = root / DIRECTORY
                shutil.copytree(ROOT / DIRECTORY, directory)
                shutil.copytree(ROOT / EVIDENCE, root / EVIDENCE)
                shutil.copytree(
                    ROOT / "evidence/nebula-model-comparison",
                    root / "evidence/nebula-model-comparison",
                )
                path = directory / "analysis.json"
                report = json.loads(path.read_text())
                if fault == "missing_run":
                    report["runs"].pop()
                    expected = "omits or duplicates"
                elif fault == "quality_claim":
                    report["quality_verdicts"]["7B"] = "pass"
                    expected = "completed 99-run cohort"
                elif fault == "wrong_merge_share":
                    report["runs"][0]["scalar_merge_generate_percent"] = 0
                    expected = "Scalar merge share"
                else:
                    path = directory / "report-medians.csv"
                    lines = path.read_text().splitlines(True)
                    path.write_text("".join(lines[:-1]))
                    expected = "500 distinct report medians"

                if fault != "missing_report":
                    path.write_text(json.dumps(report))
                manifest_path = directory / "manifest.json"
                manifest = json.loads(manifest_path.read_text())
                manifest["files"][path.name] = file_sha256(path)
                manifest_path.write_text(json.dumps(manifest))

                with self.assertRaisesRegex(ValueError, expected):
                    checked_trace_analysis(root)


if __name__ == "__main__":
    unittest.main()
