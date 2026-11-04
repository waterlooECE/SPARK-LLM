"""Check fresh measurement preparation without executing models or server work."""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
import tarfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, json_bytes, read_json
from spark_llm_summarization.experiments.analysis import summarize_campaign
from spark_llm_summarization.experiments.bundles import create_bundle, verify_bundle
from spark_llm_summarization.experiments.catalog import ResolvedStudy, StudyProfile
from spark_llm_summarization.experiments.preparation import (
    load_instances,
    prepare_study,
    register_instance,
)
from spark_llm_summarization.experiments.runner import load_campaign
from spark_llm_summarization.measurement.summary_validation import read_requirements
from tests.fixtures.campaigns import CampaignFixture


MODULE = "spark_llm_summarization.experiments.preparation"


class StudyPreparationTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.settings = {
            "WORKER_PYTHON": "/personal/worker-venv/bin/python",
            "MODEL_CACHE": "/personal/model-hub",
        }

    def retained(self, *, conditions=None, comparisons=()):
        source, plan = self.freeze(
            name="retained-source",
            purpose="benchmark",
            conditions=conditions,
            comparisons=comparisons,
        )
        directory = self.root / "families/fixture"
        directory.mkdir(parents=True)
        campaign = directory / "principal"
        source.rename(campaign)
        profile = StudyProfile(
            id="fixture",
            description="Frozen fixture experiment",
            directory="fixture",
            local_directory="fixture",
            campaigns=("principal",),
            prepare_enabled=True,
        )
        resolved = ResolvedStudy(profile, directory, "/server/families/fixture", None)
        by_repetition = {}
        for run in plan["order"]:
            by_repetition.setdefault(run["repetition"], []).append(run["run_id"])

        pairs = []
        for runs in by_repetition.values():
            for index in range(0, len(runs), 2):
                pairs.append(runs[index : index + 2])

        declarations = dict(
            format_version=1,
            name="fixture-output-preservation",
            campaign_id=plan["campaign_id"],
            policy="identical_summary_text",
            comparisons=pairs,
        )
        requirements = self.root / "required-pairs.json"
        requirements.write_bytes(json_bytes(declarations))
        return resolved, campaign, plan, {"principal": requirements}

    def hashes(self, directory):
        return {
            str(path.relative_to(directory)): file_sha256(path)
            for path in directory.rglob("*")
            if path.is_file() and path.name != ".runner.lock"
        }

    def scientific_config(self, config):
        value = deepcopy(config)
        del value["spark"]["worker_python"]
        del value["cache"]["model_dir"]
        return value

    def source_preset(self):
        conditions = [
            dict(
                id=policy.replace("_", "-"),
                manifest=str(self.evaluation),
                gpu_workers=1,
                partitions=3,
                partition_policy=policy,
            )
            for policy in ("equal_count", "token_balanced")
        ]
        source, original = self.freeze(
            name="agreed", purpose="benchmark", conditions=conditions
        )
        spec = self.root / "agreed.toml"
        spec.write_text(spec.read_text().replace(str(self.root) + "/", ""))
        profile = StudyProfile(
            id="large-fixture",
            description="Shared source experiment",
            directory="large-fixture",
            local_directory="large-fixture",
            campaigns=("principal",),
            prepare_enabled=True,
            preparation_specs={"principal": "agreed.toml"},
        )
        resolved = ResolvedStudy(
            profile,
            self.root / "families/large-fixture",
            "/server/families/large-fixture",
            None,
        )
        return resolved, source, original

    def test_source_preset_freezes_exact_inputs_and_declares_missing_partners(self):
        resolved, source, original = self.source_preset()
        original_spec = (self.root / "agreed.toml").read_bytes()
        before = self.hashes(source)

        with patch(MODULE + "._retained_campaign") as retained:
            instance, archive = prepare_study(self.root, resolved, self.settings)

        retained.assert_not_called()
        output = resolved.local_study.parent / instance.directory
        campaign = output / "principal"
        prepared = load_campaign(campaign)
        previous = {row["id"]: row for row in original["conditions"]}

        for condition in prepared["conditions"]:
            old = previous[condition["id"]]
            self.assertEqual(
                self.scientific_config(read_json(campaign / condition["config"])),
                self.scientific_config(read_json(source / old["config"])),
            )
            self.assertEqual(
                (campaign / condition["manifest"]).read_bytes(),
                self.evaluation.read_bytes(),
            )
            self.assertEqual(
                (campaign / condition["assignments"]).read_bytes(),
                (source / old["assignments"]).read_bytes(),
            )

        declared, _ = read_requirements(
            output / instance.requirements["principal"], prepared
        )
        self.assertEqual(len(declared["comparisons"]), 3)
        self.assertEqual(declared["campaign_id"], prepared["campaign_id"])
        self.assertEqual(
            {identifier for pair in declared["comparisons"] for identifier in pair},
            {run["run_id"] for run in prepared["order"]},
        )
        self.assertFalse((campaign / "attempts").exists())
        preparation = read_json(output / "preparation.json")
        receipt = preparation["campaigns"]["principal"]
        self.assertEqual(receipt["source_specification"], "agreed.toml")
        self.assertEqual(receipt["document_counts"], [2])
        self.assertFalse(preparation["gpu_readiness"]["ready"])
        self.assertEqual(
            (output / "control/preparation/principal/source-spec.toml").read_bytes(),
            original_spec,
        )
        self.assertEqual((self.root / "agreed.toml").read_bytes(), original_spec)
        self.assertEqual(self.hashes(source), before)
        self.assertFalse(instance.prepare_enabled)
        self.assertEqual(instance.preparation_specs, {})
        verify_bundle(archive, directory=output)

        register_instance(
            self.root, resolved.profile.id, instance.id, instance.requirements
        )
        restored = load_instances(self.root, {resolved.profile.id: resolved.profile})
        self.assertEqual(restored[instance.id].preparation_specs, {})

    def test_source_preset_rejects_retained_comparisons_and_missing_inputs(self):
        resolved, _, _ = self.source_preset()

        with self.assertRaisesRegex(ValueError, "from their frozen plans"):
            prepare_study(
                self.root, resolved, self.settings, {"principal": self.evaluation}
            )

        missing = replace(
            resolved,
            profile=replace(
                resolved.profile,
                preparation_specs={"principal": "missing-specification.toml"},
            ),
        )
        with self.assertRaises(FileNotFoundError):
            prepare_study(self.root, missing, self.settings)

        self.assertFalse((self.root / "results/prepared-study-bundles").exists())
        self.assertFalse((self.root / "results/study-instances").exists())

    def test_source_compute_preset_rejects_an_uncalibrated_personal_cache(self):
        resolved, _, _ = self.source_preset()
        spec = self.root / "agreed.toml"
        spec.write_text(
            spec.read_text()
            .replace(
                'purpose = "benchmark"',
                'purpose = "benchmark"\n'
                'compute_cost_model = "compute-model.json"\n'
                'compute_cost_screen = "compute-screen.json"',
            )
            .replace(
                'partition_policy = "token_balanced"',
                'partition_policy = "estimated_compute"',
            )
        )
        (self.root / "compute-model.json").write_bytes(
            json_bytes({"controls": {"cache": {"model_dir": "/calibrated/cache"}}})
        )

        with patch(MODULE + ".freeze_campaign") as freeze:
            with self.assertRaisesRegex(ValueError, "calibrated cache controls"):
                prepare_study(self.root, resolved, self.settings)

        freeze.assert_not_called()

    def test_fresh_family_retains_controls_workloads_and_all_planned_comparisons(self):
        resolved, source, original, requirements = self.retained()
        self.execute(source, executor=self.successful_executor, max_runs=1)
        before = self.hashes(source)

        instance, archive = prepare_study(
            self.root, resolved, self.settings, requirements
        )

        output = resolved.local_study.parent / instance.directory
        fresh = load_campaign(output / "principal")
        self.assertNotEqual(fresh["campaign_id"], original["campaign_id"])
        self.assertEqual(fresh["purpose"], original["purpose"])
        self.assertEqual(fresh["repetitions"], original["repetitions"])
        self.assertEqual(fresh["run_order_seed"], original["run_order_seed"])
        self.assertEqual(fresh["exclusion_rules"], original["exclusion_rules"])
        self.assertEqual(
            {
                (run["run_id"], run["condition_id"], run["repetition"])
                for run in fresh["order"]
            },
            {
                (run["run_id"], run["condition_id"], run["repetition"])
                for run in original["order"]
            },
        )

        previous = {condition["id"]: condition for condition in original["conditions"]}
        for condition in fresh["conditions"]:
            old = previous[condition["id"]]
            old_config = read_json(source / old["config"])
            new_config = read_json(output / "principal" / condition["config"])
            self.assertEqual(
                self.scientific_config(new_config),
                self.scientific_config(old_config),
            )
            self.assertEqual(
                new_config["spark"]["worker_python"], self.settings["WORKER_PYTHON"]
            )
            self.assertEqual(
                new_config["cache"]["model_dir"], self.settings["MODEL_CACHE"]
            )
            for field in ("manifest", "assignments"):
                self.assertEqual(
                    (output / "principal" / condition[field]).read_bytes(),
                    (source / old[field]).read_bytes(),
                )

        declared, _ = read_requirements(
            output / instance.requirements["principal"], fresh
        )
        self.assertEqual(
            declared["comparisons"], read_json(requirements["principal"])["comparisons"]
        )
        self.assertEqual(declared["campaign_id"], fresh["campaign_id"])
        self.assertFalse((output / "principal/attempts").exists())
        self.assertFalse((output / "principal/reports").exists())
        report = summarize_campaign(output / "principal")
        self.assertFalse(report["complete"])
        self.assertEqual(report["run_states"], {"pending": len(original["order"])})

        self.assertEqual(self.hashes(source), before)
        self.assertFalse(instance.prepare_enabled)
        self.assertIsNone(instance.reproduction)
        verify_bundle(archive, directory=output)

    def test_first_condition_overrides_do_not_become_other_conditions_defaults(self):
        conditions = []
        for width in (4, 1):
            for policy in ("equal_count", "token_balanced"):
                row = dict(
                    id=f"{policy}-b{width}",
                    manifest=str(self.evaluation),
                    gpu_workers=1,
                    partitions=3,
                    partition_policy=policy,
                )
                if width == 4:
                    row["chunk_width"] = width
                conditions.append(row)

        comparison = dict(
            id="batching",
            kind="batching_interaction",
            conditions=[row["id"] for row in conditions],
        )
        resolved, source, original, requirements = self.retained(
            conditions=conditions, comparisons=[comparison]
        )

        instance, _ = prepare_study(self.root, resolved, self.settings, requirements)

        output = resolved.local_study.parent / instance.directory / "principal"
        fresh = load_campaign(output)
        self.assertEqual(fresh["comparisons"], original["comparisons"])
        self.assertEqual(
            [
                read_json(output / row["config"])["batching"]["chunk_width"]
                for row in fresh["conditions"]
            ],
            [4, 4, 1, 1],
        )
        self.assertEqual(load_campaign(source), original)

    def test_archive_fallback_restores_frozen_inputs_without_copying_outcomes(self):
        resolved, source, original, requirements = self.retained()
        self.execute(source, executor=self.successful_executor, max_runs=1)
        archive = self.root / "retained.tar.gz"
        create_bundle(source, archive)
        archived_hash = file_sha256(archive)
        before = self.hashes(source)
        stored = self.root / "archived-original"
        source.rename(stored)
        profile = replace(
            resolved.profile,
            reproduction={"campaigns": {"principal": {"archive": "retained.tar.gz"}}},
        )
        resolved = replace(resolved, profile=profile)

        instance, prepared_archive = prepare_study(
            self.root, resolved, self.settings, requirements
        )

        output = resolved.local_study.parent / instance.directory
        fresh = load_campaign(output / "principal")
        self.assertEqual(len(fresh["order"]), len(original["order"]))
        self.assertFalse((output / "principal/attempts").exists())
        self.assertEqual(file_sha256(archive), archived_hash)
        self.assertEqual(self.hashes(stored), before)
        with tarfile.open(prepared_archive, "r:gz") as stream:
            self.assertFalse(any("/attempts/" in row.name for row in stream))
        verify_bundle(prepared_archive, directory=output)

    def test_unready_presets_worker_paths_and_missing_campaign_comparisons_fail(self):
        resolved, source, _, requirements = self.retained()
        before = self.hashes(source)
        cases = [
            (
                replace(
                    resolved, profile=replace(resolved.profile, prepare_enabled=False)
                ),
                self.settings,
                requirements,
            ),
            (
                replace(
                    resolved, profile=replace(resolved.profile, deferrals="review.json")
                ),
                self.settings,
                requirements,
            ),
            (resolved, {}, requirements),
            (resolved, {"WORKER_PYTHON": "relative/bin/python"}, requirements),
            (resolved, self.settings, {}),
            (resolved, self.settings, {"other": requirements["principal"]}),
        ]
        for target, settings, declarations in cases:
            with self.subTest(settings=settings, profile=target.profile):
                with self.assertRaises(ValueError):
                    prepare_study(self.root, target, settings, declarations)

        self.assertEqual(self.hashes(source), before)
        self.assertEqual(
            list(resolved.local_study.parent.iterdir()), [resolved.local_study]
        )

    def test_invalid_or_trivial_comparison_declarations_are_not_published(self):
        resolved, _, plan, requirements = self.retained()
        original = read_json(requirements["principal"])
        run = plan["order"][0]["run_id"]
        invalid = [
            {**original, "campaign_id": "0" * 20},
            {**original, "comparisons": []},
            {**original, "comparisons": [[run, "missing-run"]]},
            {**original, "comparisons": [[run, run]]},
            {**original, "comparisons": original["comparisons"] * 2},
            {**original, "policy": "accept_any_summary"},
            {**original, "format_version": 2},
        ]
        for declaration in invalid:
            with self.subTest(declaration=declaration):
                requirements["principal"].write_bytes(json_bytes(declaration))
                with self.assertRaises(ValueError):
                    prepare_study(self.root, resolved, self.settings, requirements)

        archives = self.root / "results/prepared-study-bundles"
        self.assertFalse(archives.exists() and any(archives.iterdir()))
        self.assertFalse((self.root / "results/study-instances").exists())

    def test_a_colliding_generated_family_does_not_replace_the_first(self):
        resolved, _, _, requirements = self.retained()
        with patch(MODULE + ".datetime") as clock:
            clock.now.return_value = datetime(2026, 11, 3, tzinfo=timezone.utc)
            instance, archive = prepare_study(
                self.root, resolved, self.settings, requirements
            )
            before = file_sha256(archive)
            with self.assertRaises(FileExistsError):
                prepare_study(self.root, resolved, self.settings, requirements)

        self.assertEqual(file_sha256(archive), before)
        self.assertTrue((resolved.local_study.parent / instance.directory).is_dir())

    def test_instances_are_explicit_and_do_not_replace_the_shared_preset(self):
        resolved, _, _, requirements = self.retained()
        instance, _ = prepare_study(self.root, resolved, self.settings, requirements)
        catalog = {resolved.profile.id: resolved.profile}
        register_instance(
            self.root, resolved.profile.id, instance.id, instance.requirements
        )

        loaded = load_instances(self.root, catalog)

        self.assertEqual(list(catalog), ["fixture"])
        self.assertIs(loaded["fixture"], resolved.profile)
        self.assertEqual(list(loaded)[0], "fixture")
        self.assertEqual(loaded[instance.id].requirements, instance.requirements)
        self.assertFalse(loaded[instance.id].prepare_enabled)
        with self.assertRaises(FileExistsError):
            register_instance(self.root, "fixture", instance.id, instance.requirements)

    def test_invalid_instance_records_and_symlinks_fail(self):
        resolved, _, _, _ = self.retained()
        catalog = {"fixture": resolved.profile}
        directory = self.root / "results/study-instances"
        directory.mkdir(parents=True)
        original = dict(
            format_version=1,
            id="fixture-new",
            preset="fixture",
            requirements={"principal": "checks/principal-required-pairs.json"},
        )
        cases = [
            ("fixture-new", {**original, "id": "another-id"}),
            ("fixture-new", {**original, "preset": "unknown"}),
            ("fixture-new", {**original, "format_version": 2}),
            ("fixture-new", {**original, "requirements": {}}),
            ("fixture-new", {**original, "requirements": {"principal": "../escape"}}),
            ("fixture", {**original, "id": "fixture"}),
            ("bad.name", {**original, "id": "bad.name"}),
            ("fixture-new", []),
        ]
        for identifier, record in cases:
            path = directory / f"{identifier}.json"
            with self.subTest(identifier=identifier, record=record):
                path.write_bytes(json_bytes(record))
                try:
                    with self.assertRaises(ValueError):
                        load_instances(self.root, catalog)
                finally:
                    path.unlink()

        outside = self.root / "outside.json"
        outside.write_bytes(json_bytes(original))
        link = directory / "fixture-new.json"
        link.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, "symlink"):
            load_instances(self.root, catalog)

    def test_instance_registration_rejects_path_escape_before_writing(self):
        identifiers = (
            "../escape",
            str(self.root / "absolute"),
            "nested/name",
            "bad.name",
        )
        for identifier in identifiers:
            with self.subTest(identifier=identifier):
                with self.assertRaises(ValueError):
                    register_instance(self.root, "fixture", identifier, {})

        self.assertFalse((self.root / "results/escape.json").exists())


if __name__ == "__main__":
    unittest.main()
