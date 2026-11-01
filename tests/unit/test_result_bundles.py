from copy import deepcopy
import io
import json
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import digest, json_bytes
from spark_llm_summarization.config import load_config
from spark_llm_summarization.experiments.bundles import (
    create_bundle,
    extract_bundle,
    verify_bundle,
)
from spark_llm_summarization.experiments.runner import (
    campaign_lock,
    freeze_campaign,
    load_campaign,
)
from tests.fixtures.cost_models import source_manifest


ROOT = Path(__file__).resolve().parents[2]


class ResultBundleTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "study"
        (self.source / "analysis").mkdir(parents=True)
        (self.source / "analysis/summary.json").write_text('{"complete": false}\n')
        (self.source / "notes with spaces.txt").write_text("Café 中文\n")
        self.archive = self.root / "study.tar.gz"

    def frozen_campaign(self):
        config = load_config(ROOT / "configs/default.toml")
        (self.root / "base.json").write_bytes(json_bytes(config))
        (self.root / "workload.json").write_bytes(json_bytes(source_manifest(config)))
        lines = [
            "format_version=1",
            'base_config="base.json"',
            'purpose="development_correctness"',
            "repetitions=1",
            "run_order_seed=42",
            "[[conditions]]",
            'id="example"',
            'manifest="workload.json"',
        ]
        (self.root / "spec.toml").write_text("\n".join(lines))
        campaign = self.source / "campaign"

        return campaign, freeze_campaign(self.root / "spec.toml", campaign)

    def rewrite_archive(self, transform):
        with tarfile.open(self.archive, "r:gz") as archive:
            entries = [
                (deepcopy(member), archive.extractfile(member).read())
                for member in archive.getmembers()
            ]

        entries = transform(entries)
        with tarfile.open(self.archive, "w:gz") as archive:
            for member, data in entries:
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))

        Path(str(self.archive) + ".sha256").write_text(
            digest(self.archive.read_bytes()) + "\n"
        )

    def test_study_round_trip_preserves_frozen_source_all_attempts_raw_evidence_and_relative_paths(
        self,
    ):
        campaign, plan = self.frozen_campaign()

        for number, status in (
            (1, dict(success=False)),
            (2, dict(success=True)),
            (3, None),
        ):
            attempt = campaign / "attempts/r001-example" / f"attempt-{number:04d}"
            (attempt / "result/raw/traces").mkdir(parents=True)
            (attempt / "result/raw/traces/worker.jsonl").write_text(
                '{"event":"fixture"}\n'
            )
            (attempt / "driver.log").write_text(f"attempt {number}\n")

            if status is not None:
                (attempt / "status.json").write_bytes(json_bytes(status))

            if number == 2:
                (attempt / "exclusion.json").write_bytes(
                    json_bytes(dict(reason="fixture exclusion"))
                )

        (campaign / "source/__pycache__").mkdir()
        (campaign / "source/__pycache__/ignored.pyc").write_bytes(b"cache")
        executable = self.source / "analysis/reproduce.sh"
        executable.write_text("#!/bin/sh\nexit 0\n")
        executable.chmod(0o755)
        manifest = create_bundle(self.source, self.archive)

        self.assertEqual(
            manifest["campaigns"]["campaign"]["campaign_id"], plan["campaign_id"]
        )
        self.assertTrue(any("attempt-0003" in name for name in manifest["files"]))
        self.assertFalse(
            any(
                "__pycache__" in name or ".runner.lock" in name
                for name in manifest["files"]
            )
        )
        copied = self.root / "copied"
        copied.mkdir()
        archive = copied / self.archive.name
        shutil.copyfile(self.archive, archive)
        shutil.copyfile(str(self.archive) + ".sha256", str(archive) + ".sha256")

        self.assertEqual(verify_bundle(archive), manifest)
        extracted = copied / "new-study"

        self.assertEqual(extract_bundle(archive, extracted), manifest)
        self.assertEqual(verify_bundle(archive, directory=extracted), manifest)
        self.assertEqual(load_campaign(extracted / "campaign"), plan)
        self.assertEqual(
            stat.S_IMODE((extracted / "analysis/reproduce.sh").stat().st_mode), 0o755
        )

        for name in manifest["files"]:
            self.assertEqual(
                (self.source / name).read_bytes(), (extracted / name).read_bytes()
            )

    def test_campaign_root_is_supported_and_changed_frozen_inputs_are_rejected(self):
        campaign, plan = self.frozen_campaign()
        manifest = create_bundle(campaign, self.archive)

        self.assertEqual(manifest["campaigns"]["."]["campaign_id"], plan["campaign_id"])
        condition = plan["conditions"][0]
        (campaign / condition["manifest"]).write_text("changed\n")

        with self.assertRaisesRegex(ValueError, "Frozen source/input changed"):
            create_bundle(campaign, self.root / "changed.tar.gz")

    def test_archive_checksum_and_internal_payload_checks_are_independent(self):
        create_bundle(self.source, self.archive)
        original = self.archive.read_bytes()
        self.archive.write_bytes(original + b"changed")

        with self.assertRaisesRegex(ValueError, "Archive SHA-256"):
            verify_bundle(self.archive)

        self.archive.write_bytes(original)

        def changed_payload(entries):
            return [
                (
                    member,
                    (
                        b"changed payload"
                        if member.name.endswith("summary.json")
                        else data
                    ),
                )
                for member, data in entries
            ]

        self.rewrite_archive(changed_payload)

        with self.assertRaisesRegex(ValueError, "Bundle file (size|checksum) differs"):
            extract_bundle(self.archive, self.root / "invalid-copy")

        self.assertFalse((self.root / "invalid-copy").exists())

    def test_missing_unexpected_duplicate_and_unsafe_archive_entries_are_rejected(self):
        create_bundle(self.source, self.archive)
        original = self.archive.read_bytes()
        checksum = Path(str(self.archive) + ".sha256").read_bytes()

        for corruption in (
            "missing",
            "unexpected",
            "duplicate",
            "traversal",
            "symlink",
        ):
            self.archive.write_bytes(original)
            Path(str(self.archive) + ".sha256").write_bytes(checksum)

            def corrupt(entries):
                if corruption == "missing":
                    return entries[1:]

                if corruption == "duplicate":
                    return [*entries, entries[0]]

                member = tarfile.TarInfo(
                    "../outside" if corruption == "traversal" else "results/unexpected"
                )

                if corruption == "symlink":
                    member.type = tarfile.SYMTYPE
                    member.linkname = str(self.root / "outside")

                return [*entries, (member, b"")]

            self.rewrite_archive(corrupt)
            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                extract_bundle(self.archive, self.root / "invalid-copy")

            self.assertFalse((self.root / "invalid-copy").exists())
            self.assertFalse((self.root / "outside").exists())

    def test_extracted_files_cannot_be_changed_removed_or_added_without_detection(self):
        create_bundle(self.source, self.archive)
        for corruption in ("changed", "missing", "unexpected"):
            directory = self.root / corruption
            extract_bundle(self.archive, directory)

            if corruption == "changed":
                (directory / "notes with spaces.txt").write_text("changed")
            elif corruption == "missing":
                (directory / "notes with spaces.txt").unlink()
            else:
                (directory / "new.txt").write_text("unexpected")

            with self.subTest(corruption=corruption), self.assertRaises(ValueError):
                verify_bundle(self.archive, directory=directory)

    def test_source_links_inside_output_and_existing_outputs_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            create_bundle(self.source, self.source / "recursive.tar.gz")

        outside = self.root / "outside"
        outside.write_text("retain me")
        (self.source / "link").symlink_to(outside)

        with self.assertRaisesRegex(ValueError, "without links"):
            create_bundle(self.source, self.archive)

        (self.source / "link").unlink()
        create_bundle(self.source, self.archive)
        before = self.archive.read_bytes()

        with self.assertRaises(FileExistsError):
            create_bundle(self.source, self.archive)

        self.assertEqual(self.archive.read_bytes(), before)
        destination = self.root / "existing"
        destination.mkdir()
        (destination / "sentinel").write_text("retain me")

        with self.assertRaises(FileExistsError):
            extract_bundle(self.archive, destination)

        self.assertEqual((destination / "sentinel").read_text(), "retain me")
        self.assertEqual(outside.read_text(), "retain me")

    def test_active_runner_and_source_changes_prevent_publication(self):
        campaign, _ = self.frozen_campaign()

        with campaign_lock(campaign), self.assertRaises(RuntimeError):
            create_bundle(self.source, self.archive)

        original = tarfile.TarFile.addfile

        def change_after_copy(archive, member, fileobj=None):
            original(archive, member, fileobj)

            if member.name == "results/analysis/summary.json":
                (self.source / "analysis/summary.json").write_text(
                    "changed after copy\n"
                )

        with patch.object(tarfile.TarFile, "addfile", change_after_copy):
            with self.assertRaisesRegex(ValueError, "changed while bundling"):
                create_bundle(self.source, self.archive)

        self.assertFalse(self.archive.exists())
        self.assertFalse(Path(str(self.archive) + ".sha256").exists())

    def test_cli_round_trip_and_bad_checksum_return_nonzero(self):
        command = [sys.executable, str(ROOT / "scripts/bundle_results.py")]

        for arguments in (
            ["create", "--source", str(self.source), "--output", str(self.archive)],
            ["verify", str(self.archive)],
            ["extract", str(self.archive), "--output", str(self.root / "copy")],
        ):
            process = subprocess.run(
                [*command, *arguments], capture_output=True, text=True, check=True
            )

            self.assertTrue(json.loads(process.stdout)["success"])

        Path(str(self.archive) + ".sha256").write_text("invalid\n")
        process = subprocess.run(
            [*command, "verify", str(self.archive)], capture_output=True, text=True
        )

        self.assertEqual(process.returncode, 1)
        self.assertIn("Archive SHA-256", process.stderr)


if __name__ == "__main__":
    unittest.main()
