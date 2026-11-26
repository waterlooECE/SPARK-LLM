"""Variation figures and data for the paper and presentation."""

import hashlib
import json
from pathlib import Path

LABELS = {
    "n32-a-p3-b1": "Size N32 / A / w1",
    "n16-a-p3-b1": "Size N16 / A / w1",
    "natural-a-p3-b1": "Natural / A / w1",
    "high-a-p3-bhigh": "High / A / w4",
    "natural-a-p3-bhigh": "Natural / A / w4",
    "high-a-p3-b1": "High / A / w1",
}


class VariationAssets:
    """Generate variation publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"
        self.source = root / "evidence/all-study-review/review.json"

    def render(self):
        data = json.loads(self.source.read_text())

        assert data["decision"]["accepted_runs"] == 120

        assert data["decision"]["conditions"] == 40

        assert data["decision"]["required_reruns"] == []

        conditions = data["condition_review"]

        assert len(conditions) == 40

        table = [["Condition", "R1 (s)", "R2 (s)", "R3 (s)", "Range (%)"]]

        for condition in conditions[:6]:
            table.append(
                [
                    LABELS[condition["condition_id"]],
                    *[f"{value:.2f}" for value in condition["complete_job_seconds"]],
                    f"{condition['relative_range_percent']:.2f}",
                ]
            )

        latex = ["\\begin{tabular}{lrrrr}", "\\toprule"]

        for index, row in enumerate(table):
            latex.append(
                " & ".join((value.replace("%", "\\%") for value in row)) + " \\\\"
            )

            if index == 0:
                latex.append("\\midrule")

        latex.extend(["\\bottomrule", "\\end{tabular}"])
        (self.report / "tables/rerun-review.tex").write_text("\n".join(latex) + "\n")

        with (self.data / "claim_sources.json").open() as stream:
            claims = json.load(stream)

        claims["E14"] = [
            dict(campaign_id=run["campaign_id"], run_id=run["run_id"])
            for run in data["observations"]
        ]
        (self.data / "claim_sources.json").write_text(
            json.dumps(claims, indent=2) + "\n"
        )
        payload = dict(
            source="evidence/all-study-review/review.json",
            source_sha256=hashlib.sha256(self.source.read_bytes()).hexdigest(),
            table=table,
            selection="Six largest observed within-condition ranges among all 40 conditions, retaining R1-R3. No significance threshold or exclusion rule.",
            condition_ids=[condition["condition_id"] for condition in conditions[:6]],
            decision=data["decision"],
        )
        (self.data / "rerun_review_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
        print("Prepared six-row publication table from all 120 runs and 40 conditions")
