"""A verified snapshot seeds working campaigns without replacing local evidence."""

from pathlib import Path
import shutil
import unittest
from unittest.mock import patch

from spark_llm_summarization.experiments.bundles import result_file_signatures
from spark_llm_summarization.experiments.study import seed_local_campaigns
from tests.fixtures.campaigns import CampaignFixture


class CampaignCollectionTests(CampaignFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.study = self.root / "local-study"
        self.study.mkdir()
        self.snapshot = self.root / "verified-snapshot"
        self.snapshot.mkdir()
        campaign, _ = self.freeze(name="principal", repetitions=1)
        campaign.rename(self.snapshot / "principal")

    def test_corrupted_copy_is_not_published(self):
        before = result_file_signatures(self.snapshot / "principal")
        original_copy = shutil.copytree

        def changed_copy(source, destination, *args, **kwargs):
            result = original_copy(source, destination, *args, **kwargs)
            if Path(destination).name == "campaign":
                (Path(destination) / "unexpected-file.txt").write_text("changed\n")

            return result

        with patch(
            "spark_llm_summarization.experiments.study.shutil.copytree",
            side_effect=changed_copy,
        ):
            with self.assertRaisesRegex(ValueError, "differs from snapshot"):
                seed_local_campaigns(self.study, self.snapshot)

        self.assertFalse((self.study / "principal").exists())
        self.assertEqual(result_file_signatures(self.snapshot / "principal"), before)
        self.assertFalse(list(self.study.glob(".campaign-seed-*")))

    def test_existing_different_campaign_is_preserved_and_rejected(self):
        different, _ = self.freeze(name="different", repetitions=1, seed=18)
        different.rename(self.study / "principal")
        before = result_file_signatures(self.study / "principal")

        with self.assertRaisesRegex(ValueError, "identity differs"):
            seed_local_campaigns(self.study, self.snapshot)

        self.assertEqual(result_file_signatures(self.study / "principal"), before)

    def test_invalid_collected_campaign_name_is_rejected(self):
        (self.snapshot / "principal").rename(self.snapshot / "bad name")

        with self.assertRaisesRegex(ValueError, "Invalid collected campaign name"):
            seed_local_campaigns(self.study, self.snapshot)

        self.assertFalse(list(self.study.iterdir()))
