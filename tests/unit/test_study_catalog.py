"""Check shared study resolution without server access or model dependencies."""

from pathlib import Path
import subprocess
import tempfile
import unittest

from spark_llm_summarization.experiments.catalog import (
    load_catalog,
    load_personal_settings,
    make_fields,
    resolve_study,
)


ROOT = Path(__file__).resolve().parents[2]


class StudyCatalogTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="study catalog ")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        (self.root / "configs").mkdir()
        self.catalog = self.root / "configs/studies.toml"
        self.catalog.write_text(
            "format_version = 1\n"
            "[studies.fixture]\n"
            'description = "Fixture study"\n'
            'directory = "server-study"\n'
            'local_directory = "local-study"\n'
            'campaigns = ["first", "second"]\n'
            'deferrals = "control/review.json"\n'
        )

    def test_catalog_retains_shared_selections_and_frozen_reproduction_recipe(self):
        profiles = load_catalog(ROOT)

        self.assertTrue(
            {
                "principal",
                "af",
                "2000x16",
                "chunk-size",
                "chunk-size-benchmark",
                "estimated-compute",
                "input-volume",
                "large-scalar",
                "execution-policy",
                "workload-scaling",
            }
            <= profiles.keys()
        )
        self.assertEqual(profiles["af"].campaigns, ("natural-partition",))
        self.assertTrue(profiles["af"].prepare_enabled)
        self.assertFalse(profiles["chunk-size"].prepare_enabled)
        self.assertEqual(
            profiles["af"].requirements,
            {"natural-partition": "checks/required-pairs.json"},
        )
        self.assertEqual(
            profiles["chunk-size"].local_directory,
            "chunk-size-calibration-20261102",
        )
        recipe = profiles["principal"].reproduction
        self.assertIsNotNone(recipe)
        self.assertEqual(set(recipe["campaigns"]), {"principal", "natural"})
        for key in ("evidence", "analysis_source", "provenance"):
            self.assertTrue((ROOT / recipe[key]).exists(), recipe[key])

        for campaign in recipe["campaigns"].values():
            for key in ("archive", "requirements"):
                self.assertTrue((ROOT / campaign[key]).is_file(), campaign[key])

        for name in (
            "execution-policy",
            "workload-scaling",
            "estimated-compute",
            "chunk-size-benchmark",
            "2000x16",
        ):
            with self.subTest(study=name):
                recipe = profiles[name].reproduction
                self.assertIsNotNone(recipe)
                self.assertEqual(
                    set(recipe["campaigns"]), set(profiles[name].campaigns)
                )
                self.assertTrue((ROOT / recipe["provenance"]).is_file())

    def test_cohort_recipe_requires_its_source_and_single_campaign(self):
        original = self.catalog.read_text()
        recipe = (
            "\n[studies.fixture.reproduction]\n"
            'kind = "compute_policy"\n'
            'evidence = "evidence/fixture"\n'
            'provenance = "evidence/fixture/analysis-provenance.json"\n'
        )
        self.catalog.write_text(original + recipe)

        with self.assertRaisesRegex(ValueError, "exactly one cohort campaign"):
            load_catalog(self.root)

        self.catalog.write_text(
            original.replace('["first", "second"]', '["first"]') + recipe
        )
        with self.assertRaisesRegex(ValueError, "analysis_archive"):
            load_catalog(self.root)

    def test_catalog_rejects_ambiguous_prepare_switch(self):
        self.catalog.write_text(self.catalog.read_text() + 'prepare_enabled = "yes"\n')

        with self.assertRaisesRegex(ValueError, "prepare_enabled must be a boolean"):
            load_catalog(self.root)

    def test_shared_preparation_specs_cover_the_declared_campaigns(self):
        self.catalog.write_text(
            self.catalog.read_text()
            + "prepare_enabled = true\n"
            + "[studies.fixture.preparation_specs]\n"
            + 'first = "configs/experiments/first.toml"\n'
            + 'second = "configs/experiments/second.toml"\n'
        )

        profile = load_catalog(self.root)["fixture"]

        self.assertEqual(
            profile.preparation_specs,
            {
                "first": "configs/experiments/first.toml",
                "second": "configs/experiments/second.toml",
            },
        )

    def test_preparation_specs_reject_missing_campaigns_and_unsafe_paths(self):
        original = self.catalog.read_text()
        entries = (
            'first = "configs/first.toml"\n',
            'first = "configs/first.toml"\nother = "configs/other.toml"\n',
            'first = "../outside.toml"\nsecond = "configs/second.toml"\n',
            'first = "/absolute.toml"\nsecond = "configs/second.toml"\n',
        )

        for values in entries:
            with self.subTest(values=values):
                self.catalog.write_text(
                    original
                    + "prepare_enabled = true\n"
                    + "[studies.fixture.preparation_specs]\n"
                    + values
                )
                with self.assertRaises(ValueError):
                    load_catalog(self.root)

        self.catalog.write_text(
            original
            + "[studies.fixture.preparation_specs]\n"
            + 'first = "configs/first.toml"\nsecond = "configs/second.toml"\n'
        )
        with self.assertRaisesRegex(ValueError, "requires prepare_enabled"):
            load_catalog(self.root)

    def test_resolve_study_keeps_distinct_local_and_remote_paths_with_spaces(self):
        profile = load_catalog(self.root)["fixture"]
        settings = {
            "REMOTE_STUDIES_ROOT": "/shared/remote studies",
            "LOCAL_STUDIES_ROOT": "results/local studies",
        }

        resolved = resolve_study(self.root, profile, settings)

        self.assertEqual(resolved.remote_study, "/shared/remote studies/server-study")
        self.assertEqual(
            resolved.local_study, self.root / "results/local studies/local-study"
        )
        self.assertEqual(
            resolved.deferrals,
            self.root / "results/local studies/local-study/control/review.json",
        )

    def test_legacy_paths_supply_roots_for_an_explicit_shared_selection(self):
        profile = load_catalog(self.root)["fixture"]
        settings = {
            "REMOTE_STUDY": "/shared/previous-study",
            "LOCAL_STUDY": "results/previous-study",
        }

        resolved = resolve_study(self.root, profile, settings)

        self.assertEqual(resolved.remote_study, "/shared/server-study")
        self.assertEqual(resolved.local_study, self.root / "results/local-study")

    def test_resolution_rejects_missing_or_relative_remote_root(self):
        profile = load_catalog(self.root)["fixture"]
        for remote_root in ("", "relative/server"):
            with self.subTest(remote_root=remote_root):
                settings = {
                    "REMOTE_STUDIES_ROOT": remote_root,
                    "LOCAL_STUDIES_ROOT": "results",
                }

                with self.assertRaisesRegex(ValueError, "absolute server directory"):
                    resolve_study(self.root, profile, settings)

    def test_personal_settings_preserve_shell_sources_and_hide_unrelated_output(self):
        (self.root / ".env").write_text(
            'SERVER="fixture@host"\n'
            'REMOTE_STUDIES_ROOT="/shared/studies with spaces"\n'
            'LOCAL_STUDIES_ROOT="results"\n'
            'PRIVATE_TOKEN="must not escape"\n'
            'echo "must not escape"\n'
        )
        override = self.root / "personal profile.env"
        override.write_text(
            "source .env\n"
            'REMOTE_CODE="$REMOTE_STUDIES_ROOT/tools"\n'
            'REMOTE_PYTHON="$REMOTE_CODE/.venv/bin/python"\n'
        )

        settings = load_personal_settings(self.root, override)

        self.assertEqual(settings["SERVER"], "fixture@host")
        self.assertEqual(
            settings["REMOTE_PYTHON"],
            "/shared/studies with spaces/tools/.venv/bin/python",
        )
        self.assertNotIn("PRIVATE_TOKEN", settings)
        self.assertNotIn("must not escape", repr(settings))

    def test_personal_settings_errors_do_not_expose_file_output(self):
        path = self.root / ".env"
        path.write_text('echo "private failure detail" >&2\nfalse\n')

        with self.assertRaisesRegex(
            ValueError, "Could not load personal settings"
        ) as error:
            load_personal_settings(self.root)

        self.assertNotIn("private failure detail", str(error.exception))

    def test_catalog_rejects_path_escape_and_shell_syntax(self):
        original = self.catalog.read_text()
        for directory in ("../outside", "/absolute", "$(unsafe)", "nested/study"):
            with self.subTest(directory=directory):
                self.catalog.write_text(
                    original.replace('"server-study"', f'"{directory}"')
                )

                with self.assertRaises(ValueError):
                    load_catalog(self.root)

    def test_catalog_rejects_duplicate_or_invalid_campaigns(self):
        original = self.catalog.read_text()
        for campaigns in ('["same", "same"]', '["../outside"]', "[]"):
            with self.subTest(campaigns=campaigns):
                self.catalog.write_text(
                    original.replace('["first", "second"]', campaigns)
                )

                with self.assertRaisesRegex(ValueError, "campaign identifiers"):
                    load_catalog(self.root)

    def test_make_adapter_keeps_overrides_and_reads_catalog_defaults(self):
        fixture_makefile = self.root / "Makefile"
        fixture_makefile.write_text(
            "include configs/studies.mk\n"
            "show:\n"
            '\t@printf "%s\\n" "$(STUDY_DIRECTORY)" "$(STUDY_LOCAL_DIRECTORY)" '
            '"$(STUDY_CAMPAIGNS)" "$(STUDY_DEFERRALS)"\n'
        )
        result = subprocess.run(
            [
                "make",
                "--no-print-directory",
                "-f",
                str(fixture_makefile),
                "show",
                "STUDY=af",
                "STUDY_DIRECTORY=custom-study",
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=True,
        )

        self.assertEqual(
            result.stdout.splitlines(),
            ["custom-study", "custom-study", "natural-partition", ""],
        )
        self.assertEqual(make_fields(ROOT, "unknown"), "- - - -")


if __name__ == "__main__":
    unittest.main()
