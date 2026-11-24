"""Choose presentation series while retaining the full run coordinates as evidence."""

from .af import DRAWS, distinct_quality_contrasts
from .style import BRAND_COLORS, observed_range


INPUT_ARM_CHARTS = {"B01", "B02", "B03", "Q01", "Q02", "Q03", "Q07"}
SCALING_CHARTS = {"C06", "C07", "C08", "S02A", "S02B"}
AF_THROUGHPUT = {"F02", "F03", "F04"}
MODEL_RANGES = {"P01", "P02", "P03", "P04"}
DISPLAY_DESIGN = "median-and-observed-range-v1"


def error_distances(row):
    """Return custom whisker lengths, using absolute endpoints from the evidence."""
    if "low" not in row or row["low"] == row["high"]:
        return {}

    return {
        side: [
            abs(bound - center)
            for center, bound in zip(row["values"], row[field], strict=True)
        ]
        for side, field in (("plus", "high"), ("minus", "low"))
    }


def _summary(name, rows, *, color="teal", marker="circle", line=None, positions=None):
    values, lows, highs = observed_range([row["values"] for row in rows])
    series = dict(
        name=name,
        values=values,
        low=lows,
        high=highs,
        color=BRAND_COLORS[color],
        marker=marker,
        line=line,
    )
    if positions is not None:
        series["xValues"] = positions
    elif "xValues" in rows[0]:
        series["xValues"] = rows[0]["xValues"]

    return series


def _raw(rows, *, indices=None, colors=("blue", "orange", "green")):
    return [
        {
            **row,
            "color": BRAND_COLORS[colors[index % len(colors)]],
            "marker": ("circle", "square", "triangle")[index % 3],
            "small": True,
            "marker_indices": indices,
        }
        for index, row in enumerate(rows)
    ]


def _reference(row):
    return {**row, "color": BRAND_COLORS["gray"], "marker": "none", "line": "dot"}


def _policy_summary(rows, *, line=True, offsets=(0, 0), count=3):
    has_positions = "xValues" in rows[0]
    return [
        _summary(
            f"Policy {policy} median",
            group,
            color=color,
            marker=marker,
            line=style if line else None,
            positions=[index + offset for index in range(count)]
            if has_positions
            else None,
        )
        for policy, color, marker, style, offset, group in (
            ("A", "blue", "circle", "dash", offsets[0], rows[:3]),
            ("B", "orange", "triangle", "solid", offsets[1], rows[3:]),
        )
    ]


def display_chart(identifier, chart, af_data):
    """Return the displayed coordinates and range bounds, or None for an unchanged chart."""
    rows = chart["series"]

    if identifier in INPUT_ARM_CHARTS:
        series = [
            _summary("Short-chunk batching", rows[:3], color="blue", line="solid")
        ]
        if len(rows) > 3:
            series.append(
                _summary(
                    "Longer scalar chunks",
                    rows[3:],
                    color="orange",
                    marker="triangle",
                    line="dash",
                )
            )

        if identifier in {"B03", "Q03", "Q07"}:
            positions = rows[0]["xValues"]
            values = [1] * len(positions) if identifier == "Q07" else positions
            label = "Baseline" if identifier == "Q07" else "Requested width"
            series.append(
                _reference(dict(name=label, values=values, xValues=positions))
            )

    elif identifier in SCALING_CHARTS:
        repetitions = [row for row in rows if row["kind"] == "repetition"]
        if len(repetitions) == 6:
            series = _policy_summary(repetitions)
        else:
            series = [_summary("Median", repetitions, line="solid")]
        series += [_reference(row) for row in rows if row["kind"] == "reference"]

    elif identifier in {"N01", "N02", "S01"}:
        runs = rows[:3]
        summary = _summary("Median", runs)
        if identifier == "N02":
            indices = [
                index
                for index, (low, high) in enumerate(
                    zip(summary["low"], summary["high"])
                )
                if low < 0 < high
            ]
            series = _raw(runs, indices=indices)
        else:
            series = _raw(runs) if identifier == "S01" else []
        series += [summary, _reference(rows[3])]

    elif identifier == "H01":
        series = [
            _summary("Width 1", rows[:3], color="blue", line="solid"),
            _summary(
                "Width 2", rows[3:], color="orange", marker="triangle", line="dash"
            ),
        ]

    elif identifier in {"H02", "I01", "I02"}:
        series = [
            _summary(
                "Median",
                rows[:3],
                line="solid" if identifier == "H02" else None,
                positions=[0, 1, 2] if identifier.startswith("I") else None,
            )
        ]
        series.extend(_reference(row) for row in rows[3:])

    elif identifier == "F01":
        series = _raw(rows)
        for index, draw in enumerate(DRAWS):
            start = index * 3
            selection = [dict(values=row["values"][start : start + 3]) for row in rows]
            summary = _summary(
                "Median" if index == 0 else draw.upper() + " median",
                selection,
                line="solid",
                positions=list(range(start, start + 3)),
            )
            series.append(summary)

        series.append(
            _reference(dict(name="Equal job time", values=[0, 0], xValues=[-0.5, 8.5]))
        )

    elif identifier in AF_THROUGHPUT:
        series = _policy_summary(rows, offsets=(-0.08, 0.08))

    elif identifier == "F07":
        series = _raw(rows[:3], colors=("blue",)) + _raw(rows[3:], colors=("orange",))
        series += _policy_summary(rows, line=False, offsets=(-0.12, 0.12), count=9)

    elif identifier in {"F05", "F06"}:
        contrasts, results = distinct_quality_contrasts(af_data)
        field = "changed_documents" if identifier == "F05" else "rouge_l_f1_difference"
        runs = [
            dict(
                name=draw.upper(),
                values=[results[contrast, draw][field] for contrast in contrasts],
            )
            for draw in DRAWS
        ]
        positions = list(range(len(contrasts)))
        series = [
            _summary(
                "Range across draws",
                runs,
                marker="none",
                color="gray",
                positions=positions,
            )
        ]
        series += _raw(
            [
                {**row, "xValues": [position + offset for position in positions]}
                for row, offset in zip(runs, (-0.12, 0, 0.12), strict=True)
            ]
        )

    elif identifier.startswith("V"):
        series = [
            *_raw(rows),
            _summary("Observed min–max", rows, color="gray", marker="none"),
        ]

    elif identifier in MODEL_RANGES:
        series = [
            {
                **row,
                "color": BRAND_COLORS[color],
                "marker": "circle" if row["arm"] == "batch" else "triangle",
                "line": "solid" if row["arm"] == "batch" else "dot",
            }
            for row, color in zip(
                rows,
                ("blue", "blue", "orange", "orange", "green", "green"),
                strict=True,
            )
        ]

    else:
        return None

    return {**chart, "series": series}
