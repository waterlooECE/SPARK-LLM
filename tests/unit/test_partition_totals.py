import unittest

from spark_llm_summarization.models import PartitionAssignment
from spark_llm_summarization.partitioning import partition_token_totals


class PartitionTotalsTests(unittest.TestCase):
    def test_totals_follow_partition_ids_not_input_order(self):
        rows = [
            PartitionAssignment("a", 2, 10),
            PartitionAssignment("b", 0, 3),
            PartitionAssignment("c", 2, 7),
        ]

        self.assertEqual(partition_token_totals(rows, partition_count=4), (3, 0, 17, 0))
        self.assertEqual(
            partition_token_totals(rows[::-1], partition_count=4), (3, 0, 17, 0)
        )

    def test_empty_assignments(self):
        self.assertEqual(partition_token_totals([], partition_count=3), (0, 0, 0))

    def test_invalid_partition_count(self):
        for count in (0, -1):
            with self.subTest(count=count), self.assertRaises(ValueError):
                partition_token_totals([], partition_count=count)

    def test_invalid_assignments(self):
        for partition_id, tokens in [(-1, 2), (3, 2), (0, -1)]:
            with (
                self.subTest(partition_id=partition_id, tokens=tokens),
                self.assertRaises(ValueError),
            ):
                partition_token_totals(
                    [PartitionAssignment("a", partition_id, tokens)], partition_count=3
                )
