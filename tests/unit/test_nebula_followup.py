"""Prevent downloads and GPU submissions before audited predecessors and resources."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_llm_summarization.artifacts import file_sha256, write_new
from spark_llm_summarization.experiments import nebula_followup as followup
from spark_llm_summarization.experiments.output_budget import prepare_output_budget
from spark_llm_summarization.experiments.runner import load_campaign


ROOT = Path(__file__).resolve().parents[2]


class FollowupResourceTests(unittest.TestCase):
    def test_soft_quota_limits_available_space_even_with_a_larger_hard_limit(self):
        text = "Filesystem blocks quota limit grace files quota limit grace\n/dev/vg 36651520 95000000 104857600 83130 0 0"
        self.assertEqual(
            followup.quota_available(text, "/dev/vg"),
            (95000000 - 36651520) * 1024,
        )
        wrapped = "/dev/vg\n 96000000* 95000000 104857600 6days 83130 0 0"
        self.assertEqual(followup.quota_available(wrapped, "/dev/vg"), 0)
        with self.assertRaisesRegex(ValueError, "bind account quota"):
            followup.quota_available(text, "/another/mount")

    def test_low_ram_or_quota_blocks_even_when_filesystem_space_is_large(self):
        plan = dict(disk_reserve_bytes=10, ram_required_bytes=80)
        healthy = dict(
            quota_available_bytes=110,
            filesystem_available_bytes=1000,
            ram_available_bytes=100,
        )
        self.assertTrue(followup.resource_decision(plan, healthy, 100)["ready"])
        for field, value in (
            ("quota_available_bytes", 109),
            ("ram_available_bytes", 79),
        ):
            with self.subTest(field=field):
                self.assertFalse(
                    followup.resource_decision(plan, {**healthy, field: value}, 100)[
                        "ready"
                    ]
                )


class FollowupGateTests(unittest.TestCase):
    def test_running_or_failed_predecessors_never_authorize_followup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_new(root / "plan.json", dict(studies=[]))
            plan = dict(
                predecessor_operation=str(root),
                predecessor_plan_sha256=file_sha256(root / "plan.json"),
            )
            for state in ("running", "failed"):
                (root / "status.json").write_text(
                    json.dumps(dict(state=state, completed=[]))
                )
                with (
                    self.subTest(state=state),
                    patch.object(followup, "session_status") as status,
                ):
                    if state == "running":
                        self.assertFalse(followup.predecessors_complete(plan))
                    else:
                        with self.assertRaisesRegex(RuntimeError, "sequence failed"):
                            followup.predecessors_complete(plan)
                    status.assert_not_called()

            (root / "plan.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "binding changed"):
                followup.predecessors_complete(plan)

    def test_completed_label_without_both_models_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_new(
                root / "plan.json", dict(studies=[dict(id="small"), dict(id="large")])
            )
            write_new(root / "status.json", dict(state="complete", completed=["small"]))
            plan = dict(
                predecessor_operation=str(root),
                predecessor_plan_sha256=file_sha256(root / "plan.json"),
            )
            with self.assertRaisesRegex(ValueError, "both models"):
                followup.predecessors_complete(plan)

    def test_waits_before_download_then_preserves_the_three_pilot_screen(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            screen = root / "screen"
            prepare_output_budget(
                ROOT / "configs/experiments/nebula/qwen-32b-calibration.json", screen
            )
            frozen = load_campaign(screen / "groups/qwen-32b-o1024")
            config = json.loads(
                (
                    screen / "groups/qwen-32b-o1024" / frozen["conditions"][0]["config"]
                ).read_text()
            )
            plan = dict(
                screen=str(screen),
                screen_plan_sha256=file_sha256(screen / "screen-plan.json"),
                model=config["model"],
                disk_reserve_bytes=10,
                ram_required_bytes=80,
                poll_seconds=1,
            )
            write_new(root / "plan.json", plan)
            events = []
            assets = [dict(name="weights.safetensors", size_bytes=100, present=False)]
            snapshots = [
                dict(
                    quota_available_bytes=100,
                    filesystem_available_bytes=1000,
                    ram_available_bytes=100,
                ),
                dict(
                    quota_available_bytes=200,
                    filesystem_available_bytes=1000,
                    ram_available_bytes=100,
                ),
            ]

            def resources(cache):
                return snapshots.pop(0) if len(snapshots) > 1 else snapshots[0]

            def download(config, asset):
                events.append("download")
                asset["present"] = True

            def sleep(seconds):
                events.append("wait")
                self.assertNotIn("gpu", events)
                self.assertNotIn("download", events)

            def run_screen(path):
                self.assertEqual(path, screen)
                self.assertEqual(events, ["wait", "wait", "download"])
                events.append("gpu")
                return dict(state="complete", completed_pilots=3)

            before = file_sha256(screen / "groups/qwen-32b-o1024/plan.json")
            with (
                patch.object(
                    followup, "predecessors_complete", side_effect=[False, True]
                ),
                patch.object(followup, "resource_snapshot", side_effect=resources),
                patch.object(followup, "model_assets", return_value=assets),
                patch.object(followup, "download_asset", side_effect=download),
                patch.object(followup, "run_output_budget", side_effect=run_screen),
                patch.object(followup.time, "sleep", side_effect=sleep),
            ):
                outcome = followup.run_followup(root / "plan.json")

            self.assertEqual(outcome["state"], "complete")
            self.assertFalse(outcome["benchmark_launch"])
            self.assertFalse(outcome["cloud_backups"])
            self.assertEqual(
                file_sha256(screen / "groups/qwen-32b-o1024/plan.json"), before
            )
