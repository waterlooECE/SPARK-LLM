"""Check report publication against retained measurements and damaged inputs."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization import report_data
from spark_llm_summarization.publication.inputs import INPUT_FILES


ROOT = Path(__file__).resolve().parents[2]


class ReportDataTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="report publication ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.output = self.root / "published"
        names = [
            report_data.OBSERVATIONS,
            "scripts/publish_report_data.py",
            "src/spark_llm_summarization/report_data.py",
            "src/spark_llm_summarization/publication/inputs.py",
            "src/spark_llm_summarization/artifacts.py",
            *INPUT_FILES,
        ]
        for checkpoint in ("full-study", "length-scaling"):
            names.extend(
                path.relative_to(ROOT).as_posix()
                for path in (ROOT / "evidence" / checkpoint).iterdir()
                if path.is_file() and not path.name.endswith(".tar.gz")
            )

        for name in names:
            source, target = ROOT / name, self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)

            shutil.copyfile(source, target)

    def update_study(self, change):
        directory = self.root / "evidence/full-study"
        path = directory / "study.json"
        study = json.loads(path.read_text())
        change(study)
        path.write_text(json.dumps(study))
        provenance_path = directory / "analysis-provenance.json"
        provenance = json.loads(provenance_path.read_text())
        provenance["output_files"]["study.json"] = report_data.sha256(path)
        provenance_path.write_text(json.dumps(provenance))
        compact_path = self.root / "evidence/publication-inputs/manifest.json"
        compact = json.loads(compact_path.read_text())
        compact["input_files"]["evidence/full-study/study.json"] = report_data.sha256(path)
        compact_path.write_text(json.dumps(compact))

    def test_records_reproduce_without_an_existing_complete_study_target(self):
        self.assertFalse((self.root / report_data.STUDY_RESULTS).exists())
        self.assertFalse(list(self.root.rglob("*.tar.gz")))
        inputs = {
            path.relative_to(self.root): report_data.sha256(path)
            for path in self.root.rglob("*")
            if path.is_file()
        }

        manifest = report_data.publish_report_data(self.output, root=self.root)
        second = self.root / "second"
        report_data.publish_report_data(second, root=self.root)

        for name in manifest["output_files"]:
            self.assertEqual(
                (self.output / name).read_bytes(),
                (ROOT / "docs/report/data" / name).read_bytes(),
            )

        for path in self.output.iterdir():
            self.assertEqual(path.read_bytes(), (second / path.name).read_bytes())

        for name, checksum in inputs.items():
            self.assertEqual(report_data.sha256(self.root / name), checksum)

        data = json.loads((self.output / "completed-study.json").read_text())
        self.assertEqual(len(data["observations"]), 84)
        self.assertEqual(
            data["quality"]["natural"]["acceptance"]["status"], "inconclusive"
        )
        self.assertEqual(
            data["quality"]["principal"]["acceptance"]["status"], "inconclusive"
        )

    def test_altered_measurements_and_archive_checksums_prevent_publication(self):
        for name in (
            "evidence/full-study/runs.csv",
            "evidence/full-study/principal.tar.gz.sha256",
            "evidence/length-scaling/runs.csv",
        ):
            path = self.root / name
            original = path.read_bytes()
            path.write_bytes(b"changed\n")

            with self.subTest(input=name), self.assertRaises(ValueError):
                report_data.publish_report_data(self.output, root=self.root)

            self.assertFalse(self.output.exists())
            path.write_bytes(original)

    def test_consistently_hashed_incomplete_study_is_rejected(self):
        self.update_study(lambda study: study["observations"].pop())

        with self.assertRaisesRegex(ValueError, "Incomplete"):
            report_data.publish_report_data(self.output, root=self.root)

        self.assertFalse(self.output.exists())

    def test_failed_structural_quality_cannot_be_published(self):
        def invalidate(study):
            study["quality"]["natural"]["acceptance"]["structural_validation"] = "fail"

        self.update_study(invalidate)

        with self.assertRaisesRegex(ValueError, "Every declared quality"):
            report_data.publish_report_data(self.output, root=self.root)

        self.assertFalse(self.output.exists())

    def test_existing_and_input_destinations_are_preserved(self):
        self.output.mkdir()
        sentinel = self.output / "sentinel.txt"
        sentinel.write_text("keep this")

        with self.assertRaises(FileExistsError):
            report_data.publish_report_data(self.output, root=self.root)

        self.assertEqual(sentinel.read_text(), "keep this")
        for name in ("evidence/new-publication", "docs/report/new-publication"):
            destination = self.root / name

            with self.subTest(path=name), self.assertRaisesRegex(ValueError, "outside"):
                report_data.publish_report_data(destination, root=self.root)

            self.assertFalse(destination.exists())

    def test_input_change_after_validation_prevents_publication(self):
        original_check = report_data.checked_study_results

        def change_after_check(*args, **kwargs):
            checked = original_check(*args, **kwargs)
            path = self.root / "evidence/full-study/validation.json"
            path.write_bytes(path.read_bytes() + b"\n")
            return checked

        with patch.object(report_data, "checked_study_results", change_after_check):
            with self.assertRaisesRegex(ValueError, "changed during preparation"):
                report_data.publish_report_data(self.output, root=self.root)

        self.assertFalse(self.output.exists())

    def test_cli_works_without_site_packages_and_refuses_overwrite(self):
        command = [
            sys.executable,
            "-S",
            str(self.root / "scripts/publish_report_data.py"),
            "--output",
            str(self.output),
        ]
        process = subprocess.run(command, cwd=self.root, capture_output=True, text=True)

        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertTrue((self.output / "provenance.json").is_file())
        before = (self.output / "completed-study.json").read_bytes()
        repeated = subprocess.run(
            command, cwd=self.root, capture_output=True, text=True
        )

        self.assertEqual(repeated.returncode, 1)
        self.assertIn("new directory", repeated.stderr)
        self.assertEqual((self.output / "completed-study.json").read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
