"""Check archive-free reproduction, member integrity and retained run coverage."""

import csv
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.publication.inputs import (
    CAMPAIGNS,
    DIRECTORY,
    PublicationInputs,
    prepare_publication_inputs,
)


ROOT = Path(__file__).resolve().parents[2]


class PublicationInputTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="compact publication ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.directory = self.root / DIRECTORY
        shutil.copytree(ROOT / DIRECTORY, self.directory)
        source = self.root / "evidence/full-study/study.json"
        source.parent.mkdir(parents=True)
        shutil.copyfile(ROOT / "evidence/full-study/study.json", source)

    def change_payload(self, name, change):
        path = self.directory / name
        value = json.loads(path.read_text())
        change(value)
        path.write_text(json.dumps(value))
        manifest_path = self.directory / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["output_files"][name] = file_sha256(path)
        manifest_path.write_text(json.dumps(manifest))

    def test_all_129_timings_match_original_receipts_without_archives(self):
        self.assertFalse(list(self.root.rglob("*.tar.gz")))
        inputs = PublicationInputs(self.root)
        with (ROOT / "docs/report/data/run_register.csv").open() as stream:
            runs = list(csv.DictReader(stream))

        self.assertEqual(len(runs), sum(CAMPAIGNS.values()))
        for run in runs:
            with self.subTest(run=run["run_id"], campaign=run["campaign_id"]):
                timing = inputs.member(run["source_archive"], run["timing_member"])
                self.assertEqual(
                    timing["complete_job_seconds"], float(run["complete_job_seconds"])
                )
                config = inputs.member(run["source_archive"], run["config_member"])
                self.assertEqual(config["execution"]["seed"], 42)

        archive = "evidence/workload-scaling/campaign.tar.gz"
        attempt = "results/attempts/r003-n16-a-p1-b1/attempt-0002/request.json"
        self.assertTrue(
            inputs.member(archive, attempt)["retried_outside_original_order"]
        )
        self.assertIn(
            attempt.replace("attempt-0002", "attempt-0001"), inputs.members[archive]
        )
        self.assertEqual(
            sum(
                name.endswith("/resolved-config.json")
                for name in inputs.members[archive]
            ),
            31,
        )

    def test_changed_payload_fails_its_manifest_checksum(self):
        path = self.directory / "diagnostics.json"
        path.write_bytes(path.read_bytes() + b"\n")

        with self.assertRaisesRegex(ValueError, "payload changed"):
            PublicationInputs(self.root)

    def test_changed_original_member_fails_even_with_updated_payload_hash(self):
        def change(members):
            campaign = next(iter(members.values()))
            campaign["results/plan.json"]["content"] += "\n"

        self.change_payload("members.json", change)

        with self.assertRaisesRegex(ValueError, "member checksum differs"):
            PublicationInputs(self.root)

    def test_omitted_run_cannot_pass_as_a_complete_compact_campaign(self):
        def remove_acceptance(members):
            campaign = next(iter(members.values()))
            name = next(name for name in campaign if name.endswith("/accepted.json"))
            del campaign[name]

        self.change_payload("members.json", remove_acceptance)

        with self.assertRaisesRegex(ValueError, "incomplete accepted runs"):
            PublicationInputs(self.root)

    def test_missing_trace_diagnostics_cannot_be_rendered(self):
        from spark_llm_summarization.publication.diagnostics import DiagnosticAssets

        self.change_payload("diagnostics.json", lambda data: data["observations"].pop())

        with self.assertRaisesRegex(ValueError, "omit or duplicate"):
            DiagnosticAssets(self.root, self.root).load_diagnostics()

    def test_raw_preparation_refuses_existing_output(self):
        with self.assertRaisesRegex(FileExistsError, "new directory"):
            prepare_publication_inputs(self.root, self.directory)


if __name__ == "__main__":
    unittest.main()
