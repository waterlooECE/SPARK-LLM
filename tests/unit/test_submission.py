"""Check distributable file selection and reproducible archive contents on CPU."""

import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest

from spark_llm_summarization.artifacts import file_sha256
from spark_llm_summarization.submission import create_submission, verify_submission


class SubmissionTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="submission check ")
        self.addCleanup(temporary.cleanup)
        self.parent = Path(temporary.name)
        self.root = self.parent / "project"
        self.root.mkdir()
        subprocess.run(
            ["git", "-c", "init.defaultBranch=main", "init", "-q", str(self.root)],
            check=True,
        )
        self.write(".gitignore", "results/\n.env\n.venv/\nconfigs/local*.toml\n")
        self.write("README.md", "Project reproduction instructions.\n")
        self.write(".env.example", 'SERVER="your-account@server"\n')
        self.write("src/project.py", "print('source')\n")
        self.write("docs/report/report.tex", "Report source.\n")
        self.write("docs/presentation/presentation.pptx", b"retained deck bytes")
        self.write("evidence/campaign.tar.gz", b"unchanged compressed raw evidence")
        self.write(".env", "PRIVATE=value\n")
        self.write(".venv/private.txt", "environment\n")
        self.write("configs/local.toml", "personal_path=1\n")
        self.write("results/active-run/raw.json", "running evidence\n")
        self.write("local/notes.md", "personal notes\n")

        self.build = self.root / "results/report-build"
        self.build.mkdir(parents=True)
        source = self.build / "source/docs/report/report.tex"
        source.parent.mkdir(parents=True)
        source.write_bytes((self.root / "docs/report/report.tex").read_bytes())
        pdf = self.build / "build/report.pdf"
        pdf.parent.mkdir()
        pdf.write_bytes(b"%PDF-1.4\ncompiled report\n")
        self.receipt = dict(
            format_version=1,
            pdf_sha256=file_sha256(pdf),
            input_files={"docs/report/report.tex": file_sha256(source)},
        )
        (self.build / "build-manifest.json").write_text(json.dumps(self.receipt))

    def write(self, name, data):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data.encode() if isinstance(data, str) else data)
        return path

    def test_package_contains_working_source_publications_and_raw_evidence_only(self):
        output = self.parent / "package"
        source_before = (self.root / "evidence/campaign.tar.gz").read_bytes()

        manifest = create_submission(self.root, self.build, output)
        verified = verify_submission(output / "submission.tar.gz")

        self.assertEqual(manifest, verified)
        self.assertEqual(
            set(manifest["files"]),
            {
                ".gitignore",
                ".env.example",
                "README.md",
                "src/project.py",
                "docs/report/report.tex",
                "docs/report/report.pdf",
                "docs/report/build-manifest.json",
                "docs/presentation/presentation.pptx",
                "evidence/campaign.tar.gz",
            },
        )
        self.assertEqual(
            (self.root / "evidence/campaign.tar.gz").read_bytes(), source_before
        )
        self.assertEqual(
            (output / "submission.tar.gz.sha256").read_text().strip(),
            file_sha256(output / "submission.tar.gz"),
        )

    def test_identical_inputs_create_identical_archives_and_preserve_executable_mode(
        self,
    ):
        script = self.write("scripts/check.sh", "#!/bin/sh\nexit 0\n")
        script.chmod(0o755)
        first, second = self.parent / "first", self.parent / "second"

        create_submission(self.root, self.build, first)
        create_submission(self.root, self.build, second)

        self.assertEqual(
            (first / "submission.tar.gz").read_bytes(),
            (second / "submission.tar.gz").read_bytes(),
        )
        with tarfile.open(first / "submission.tar.gz") as archive:
            self.assertEqual(
                archive.getmember("spark-llm/scripts/check.sh").mode, 0o755
            )

        with self.assertRaises(FileExistsError):
            create_submission(self.root, self.build, first)

    def test_checked_build_replaces_the_versioned_pdf_only_inside_the_package(self):
        published_pdf = self.write("docs/report/report.pdf", b"previous published PDF")
        subprocess.run(
            ["git", "-C", str(self.root), "add", "docs/report/report.pdf"],
            check=True,
        )
        output = self.parent / "package"

        manifest = create_submission(self.root, self.build, output)

        with tarfile.open(output / "submission.tar.gz") as archive:
            packaged_pdf = archive.extractfile("spark-llm/docs/report/report.pdf").read()

        self.assertEqual(packaged_pdf, (self.build / "build/report.pdf").read_bytes())
        self.assertEqual(
            manifest["files"]["docs/report/report.pdf"]["sha256"],
            self.receipt["pdf_sha256"],
        )
        self.assertEqual(published_pdf.read_bytes(), b"previous published PDF")
        self.assertEqual(verify_submission(output / "submission.tar.gz"), manifest)

    def test_a_versioned_build_receipt_cannot_replace_the_checked_receipt(self):
        self.write("docs/report/build-manifest.json", "{}\n")
        output = self.parent / "package"

        with self.assertRaisesRegex(ValueError, "build receipt must remain outside Git"):
            create_submission(self.root, self.build, output)

        self.assertFalse(output.exists())

    def test_tracked_private_files_and_expanded_working_evidence_are_excluded(self):
        expanded = "evidence/checkpoint/results/raw.json"
        self.write(expanded, "working evidence\n")
        subprocess.run(
            [
                "git",
                "-C",
                str(self.root),
                "add",
                "-f",
                ".env",
                ".venv/private.txt",
                "configs/local.toml",
                expanded,
            ],
            check=True,
        )

        manifest = create_submission(self.root, self.build, self.parent / "package")

        for name in (".env", ".venv/private.txt", "configs/local.toml", expanded):
            self.assertNotIn(name, manifest["files"])

    def test_deleted_staged_files_are_not_restored_from_the_index(self):
        old_source = self.write("src/obsolete.py", "old source\n")
        old_specification = self.write("configs/obsolete.toml", "old = true\n")
        subprocess.run(
            [
                "git",
                "-C",
                str(self.root),
                "add",
                "src/obsolete.py",
                "configs/obsolete.toml",
            ],
            check=True,
        )
        old_source.unlink()
        old_specification.unlink()
        current = self.write("src/current.py", "current source\n")

        manifest = create_submission(self.root, self.build, self.parent / "package")

        self.assertNotIn("src/obsolete.py", manifest["files"])
        self.assertNotIn("configs/obsolete.toml", manifest["files"])
        self.assertEqual(
            manifest["files"]["src/current.py"]["sha256"], file_sha256(current)
        )
        staged = subprocess.check_output(
            ["git", "-C", str(self.root), "ls-files"], text=True
        )
        self.assertIn("src/obsolete.py", staged)
        self.assertIn("configs/obsolete.toml", staged)

    def test_changed_report_source_pdf_or_snapshot_prevents_packaging(self):
        for fault in ("source", "pdf", "snapshot"):
            with self.subTest(fault=fault):
                source = self.root / "docs/report/report.tex"
                snapshot = self.build / "source/docs/report/report.tex"
                pdf = self.build / "build/report.pdf"
                original = (
                    source.read_bytes(),
                    snapshot.read_bytes(),
                    pdf.read_bytes(),
                )
                changed = {"source": source, "snapshot": snapshot, "pdf": pdf}[fault]
                changed.write_bytes(b"changed\n")
                output = self.parent / fault

                with self.assertRaises(ValueError):
                    create_submission(self.root, self.build, output)

                self.assertFalse(output.exists())
                for path, data in zip((source, snapshot, pdf), original):
                    path.write_bytes(data)

    def test_symlinks_and_source_tree_outputs_are_rejected(self):
        link = self.root / "docs/private.txt"
        link.symlink_to(self.root / ".env")

        with self.assertRaisesRegex(ValueError, "unsafe"):
            create_submission(self.root, self.build, self.parent / "unsafe")

        link.unlink()
        with self.assertRaisesRegex(ValueError, "distributed source tree"):
            create_submission(self.root, self.build, self.root / "docs/package")

    def test_changed_payload_is_detected_without_extraction(self):
        output = self.parent / "package"
        create_submission(self.root, self.build, output)
        changed = self.parent / "changed.tar.gz"
        with tarfile.open(output / "submission.tar.gz") as before:
            with tarfile.open(changed, "w:gz") as after:
                for member in before.getmembers():
                    data = before.extractfile(member).read()
                    if member.name == "spark-llm/README.md":
                        data = b"altered contents\n"
                        member.size = len(data)
                    after.addfile(member, io.BytesIO(data))

        with self.assertRaisesRegex(ValueError, "payload changed"):
            verify_submission(changed)


if __name__ == "__main__":
    unittest.main()
