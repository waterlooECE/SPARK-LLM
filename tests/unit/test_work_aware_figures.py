"""Check work-aware plots retain measured repetitions and unavailable cells."""

import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

from spark_llm_summarization.measurement.metrics import describe


@unittest.skipUnless(
    importlib.util.find_spec("matplotlib"),
    "Install the analysis extra for figure checks",
)
class WorkAwareFigureTests(unittest.TestCase):
    def fixture(self):
        conditions, runs = [], []
        for identifier, policy, generated in (
            ("equal", "equal_count", [100, 120]),
            ("balanced", "token_balanced", [80, 90]),
            ("pending", "equal_count", []),
        ):
            values = {
                "source_tokens_per_second": [10.0, 11.0] if generated else [],
                "work_generated_tokens": generated,
                "mean_chunk_batch_width": [2.5, 3.0] if generated else [],
                "padding_input_slot_percent": [20.0, 25.0] if generated else [],
            }
            conditions.append(
                dict(
                    condition_id=identifier,
                    policy=policy,
                    profile="natural",
                    manifest_sha256="abc123",
                    expected_repetitions=3,
                    completed_repetitions=len(generated),
                    statistics={
                        "source_tokens_per_second": describe(
                            values["source_tokens_per_second"]
                        )
                    },
                    work_aware_statistics={
                        key: describe(value)
                        for key, value in values.items()
                        if key != "source_tokens_per_second"
                    },
                )
            )
            for index in range(len(generated)):
                runs.append(
                    dict(
                        condition_id=identifier,
                        state="success",
                        repetition=index + 1,
                        **{key: value[index] for key, value in values.items()},
                    )
                )

        runs.append(dict(condition_id="pending", state="pending", repetition=1))

        return dict(conditions=conditions, runs=runs)

    def test_companion_preserves_changed_work_repetitions_and_pending_rows(self):
        from spark_llm_summarization.experiments.figures import _work_aware

        data = self.fixture()
        figures = []

        def capture(figure, directory, name):
            figures.append(figure)
            return [name + ".png"]

        with patch(
            "spark_llm_summarization.experiments.figures._save", side_effect=capture
        ):
            paths = _work_aware(data, Path("unused"), "INCOMPLETE")

        self.assertEqual(paths, ["work-aware-natural-abc123.png"])
        self.assertEqual(len(figures), 1)
        axes = figures[0].axes
        self.assertEqual(len(axes), 4)
        generated_axis = axes[1]
        self.assertEqual(
            list(generated_axis.collections[0].get_offsets()[:, 0]), [100, 120]
        )
        self.assertEqual(
            list(generated_axis.collections[2].get_offsets()[:, 0]), [80, 90]
        )
        self.assertEqual(list(generated_axis.lines[0].get_xdata()), [100, 120])
        self.assertEqual(list(generated_axis.lines[1].get_xdata()), [80, 90])
        self.assertTrue(
            all([text.get_text() for text in axis.texts] == ["NA"] for axis in axes)
        )
        self.assertIn(
            "pending  [0/3]", [tick.get_text() for tick in axes[0].get_yticklabels()]
        )
        self.assertNotEqual(
            len(generated_axis.collections[0].get_paths()[0].vertices),
            len(generated_axis.collections[2].get_paths()[0].vertices),
        )
        title = figures[0]._suptitle.get_text()
        self.assertIn("not confidence intervals", title)
        self.assertIn("not normalized for generated work", title)

    def test_zero_padding_markers_remain_inside_the_plot(self):
        from spark_llm_summarization.experiments.figures import _work_aware

        data = self.fixture()
        for row in data["runs"]:
            if row["state"] == "success":
                row["padding_input_slot_percent"] = 0.0

        for condition in data["conditions"]:
            if condition["completed_repetitions"]:
                condition["work_aware_statistics"]["padding_input_slot_percent"] = (
                    describe([0.0, 0.0])
                )

        figures = []
        with patch(
            "spark_llm_summarization.experiments.figures._save",
            side_effect=lambda figure, directory, name: figures.append(figure) or [],
        ):
            _work_aware(data, Path("unused"), "INCOMPLETE")

        padding_axis = figures[0].axes[3]
        left, right = padding_axis.get_xlim()
        self.assertLess(left, 0)
        self.assertGreater(right, 0)
        self.assertIn(0, padding_axis.get_xticks())
        self.assertFalse(
            [tick for tick in padding_axis.get_xticks() if left <= tick < 0]
        )
        self.assertEqual(
            list(padding_axis.collections[0].get_offsets()[:, 0]), [0.0, 0.0]
        )

    def test_unavailable_derived_value_is_not_plotted_as_zero(self):
        from spark_llm_summarization.experiments.figures import _work_aware

        data = self.fixture()
        for row in data["runs"]:
            if row["state"] == "success":
                row["padding_input_slot_percent"] = None

        figures = []
        with patch(
            "spark_llm_summarization.experiments.figures._save",
            side_effect=lambda figure, directory, name: figures.append(figure) or [],
        ):
            _work_aware(data, Path("unused"), "INCOMPLETE")

        padding_axis = figures[0].axes[3]
        self.assertFalse(padding_axis.collections)
        self.assertEqual([text.get_text() for text in padding_axis.texts], ["NA"] * 3)

    def test_legacy_plot_inputs_do_not_acquire_incomplete_companion_panels(self):
        from spark_llm_summarization.experiments.figures import _work_aware

        data = self.fixture()
        for condition in data["conditions"]:
            del condition["work_aware_statistics"]

        self.assertEqual(_work_aware(data, Path("unused"), "legacy"), [])


if __name__ == "__main__":
    unittest.main()
