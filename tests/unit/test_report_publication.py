"""Check PDF publication against temporary Git repositories without network access."""

import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/publish_report.sh"
PDF = "docs/report/report.pdf"
TEAM_PDF = "docs/report/report-human.pdf"


class ReportPublicationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="report publication ")
        self.addCleanup(temporary.cleanup)
        self.parent = Path(temporary.name)
        self.remote = self.parent / "remote.git"
        self.checkout = self.parent / "checkout"
        self.peer = self.parent / "other checkout"
        self.environment = dict(os.environ)
        self.environment.update(
            GIT_AUTHOR_NAME="Fixture author",
            GIT_AUTHOR_EMAIL="fixture@example.invalid",
            GIT_COMMITTER_NAME="Fixture author",
            GIT_COMMITTER_EMAIL="fixture@example.invalid",
        )
        self.git(
            self.parent, "init", "--bare", "--initial-branch=main", str(self.remote)
        )
        self.git(self.parent, "clone", str(self.remote), str(self.checkout))
        pdf = self.checkout / PDF
        pdf.parent.mkdir(parents=True)
        pdf.write_bytes(b"previous PDF\n")
        (pdf.parent / "report.tex").write_text("Fixture report source.\n")
        (self.checkout / "README.md").write_text("Report source instructions.\n")
        self.git(self.checkout, "add", ".")
        self.git(self.checkout, "commit", "-m", "Initial report")
        self.git(self.checkout, "push", "origin", "HEAD:main")
        self.source_sha = self.git(self.checkout, "rev-parse", "HEAD")
        self.git(self.parent, "clone", str(self.remote), str(self.peer))
        self.built_pdf = self.checkout / "results/report-ci/build/report.pdf"
        self.built_pdf.parent.mkdir(parents=True)
        self.built_pdf.write_bytes(b"%PDF-1.4\nnew checked PDF\n")

        self.built_team_pdf = (
            self.checkout / "results/report-human-ci/build/report-human.pdf"
        )
        self.built_team_pdf.parent.mkdir(parents=True)
        self.built_team_pdf.write_bytes(b"%PDF-1.4\nnew checked team PDF\n")

    def git(self, directory, *arguments):
        result = subprocess.run(
            ["git", "-C", str(directory), *arguments],
            env=self.environment,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def publish(self, *reports):
        return subprocess.run(
            ["bash", str(SCRIPT), *reports],
            cwd=self.checkout,
            env=dict(self.environment, GITHUB_SHA=self.source_sha),
            capture_output=True,
            text=True,
        )

    def remote_pdf(self, path=PDF):
        return subprocess.check_output(
            ["git", "-C", str(self.remote), "show", f"main:{path}"],
            env=self.environment,
        )

    def advance_main(self):
        (self.peer / "README.md").write_text("Newer report source instructions.\n")
        self.git(self.peer, "add", "README.md")
        self.git(self.peer, "commit", "-m", "New source revision")
        self.git(self.peer, "push", "origin", "HEAD:main")
        return self.git(self.peer, "rev-parse", "HEAD")

    def test_success_replaces_only_the_pdf_and_preserves_other_staged_files(self):
        (self.checkout / "README.md").write_text("Unrelated staged changes.\n")
        self.git(self.checkout, "add", "README.md")

        result = self.publish()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.remote_pdf(), self.built_pdf.read_bytes())
        self.assertEqual(
            self.git(
                self.remote, "diff-tree", "--no-commit-id", "--name-only", "-r", "main"
            ),
            PDF,
        )
        self.assertEqual(self.git(self.remote, "rev-parse", "main^"), self.source_sha)
        self.assertEqual(
            self.git(self.checkout, "diff", "--cached", "--name-only"), "README.md"
        )

    def test_first_publication_adds_a_pdf_that_was_not_previously_versioned(self):
        self.git(self.checkout, "rm", PDF)
        self.git(self.checkout, "commit", "-m", "Keep only the report source")
        self.git(self.checkout, "push", "origin", "HEAD:main")
        self.source_sha = self.git(self.checkout, "rev-parse", "HEAD")

        result = self.publish()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.remote_pdf(), self.built_pdf.read_bytes())

    def test_both_reports_publish_in_one_commit(self):
        result = self.publish("report", "report-human")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.remote_pdf(), self.built_pdf.read_bytes())
        self.assertEqual(self.remote_pdf(TEAM_PDF), self.built_team_pdf.read_bytes())
        self.assertEqual(self.git(self.remote, "rev-parse", "main^"), self.source_sha)
        self.assertEqual(
            set(
                self.git(
                    self.remote, "diff-tree", "--no-commit-id", "--name-only", "-r", "main"
                ).splitlines()
            ),
            {PDF, TEAM_PDF},
        )

    def test_team_report_can_publish_after_reference_build_failure(self):
        self.built_pdf.unlink()

        result = self.publish("report-human")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.remote_pdf(), b"previous PDF\n")
        self.assertEqual(self.remote_pdf(TEAM_PDF), self.built_team_pdf.read_bytes())

    def test_missing_team_build_keeps_both_publication_paths_intact(self):
        self.built_team_pdf.unlink()

        result = self.publish("report", "report-human")

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), self.source_sha)
        self.assertEqual((self.checkout / PDF).read_bytes(), b"previous PDF\n")
        self.assertFalse((self.checkout / TEAM_PDF).exists())

    def test_unchanged_pdf_does_not_create_an_empty_commit(self):
        self.built_pdf.write_bytes(self.remote_pdf())

        result = self.publish()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), self.source_sha)
        self.assertIn("unchanged", result.stdout)

    def test_missing_build_cannot_replace_the_published_pdf(self):
        self.built_pdf.unlink()

        result = self.publish()

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), self.source_sha)
        self.assertEqual(self.remote_pdf(), b"previous PDF\n")

    def test_a_newer_main_revision_prevents_stale_publication(self):
        newer_sha = self.advance_main()

        result = self.publish()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), newer_sha)
        self.assertEqual(self.git(self.checkout, "rev-parse", "HEAD"), self.source_sha)
        self.assertEqual(self.remote_pdf(), b"previous PDF\n")
        self.assertIn("main has advanced", result.stdout)

    def test_a_racing_source_push_is_preserved_without_force_pushing_the_pdf(self):
        (self.peer / "README.md").write_text("Concurrent source revision.\n")
        self.git(self.peer, "add", "README.md")
        self.git(self.peer, "commit", "-m", "Concurrent source revision")
        newer_sha = self.git(self.peer, "rev-parse", "HEAD")
        hook = self.checkout / ".git/hooks/pre-push"
        hook.write_text(
            "#!/bin/sh\n"
            + shlex.join(["git", "-C", str(self.peer), "push", "origin", "HEAD:main"])
            + "\n"
        )
        hook.chmod(0o755)

        result = self.publish()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), newer_sha)
        self.assertEqual(self.remote_pdf(), b"previous PDF\n")
        self.assertIn("advanced during the push", result.stdout)

    def test_push_rejection_is_reported_without_replacing_the_remote_pdf(self):
        hook = self.remote / "hooks/pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)

        result = self.publish()

        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.git(self.remote, "rev-parse", "main"), self.source_sha)
        self.assertEqual(self.remote_pdf(), b"previous PDF\n")
        self.assertIn("Could not publish", result.stderr)


if __name__ == "__main__":
    unittest.main()
