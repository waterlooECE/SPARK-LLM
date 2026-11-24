"""Shared University of Waterloo colours for publication figures and slides."""

from pathlib import Path
from statistics import median

PALETTE_SOURCE = "https://uwaterloo.ca/brand/how-express-our-brand/colour"
BRAND_COLORS = {
    "black": "#000000",
    "white": "#FFFFFF",
    "gray": "#787878",
    "light_gray": "#DFDFDF",
    "gold": "#EAAB00",
    "light_gold": "#F2EDA8",
    "blue": "#003599",
    "light_blue": "#B9CDFB",
    "orange": "#D93F00",
    "green": "#607000",
    "purple": "#5D0096",
    "pink": "#A2006E",
    "teal": "#115E6B",
}
POLICY_COLORS = {
    "equal_count": BRAND_COLORS["blue"],
    "token_balanced": BRAND_COLORS["orange"],
}
REPETITION_COLORS = tuple(BRAND_COLORS[name] for name in ("blue", "orange", "green"))
# Batch width is ordered; lighter fills keep the large stacked areas subdued.
BATCH_COLORS = ("#DDE9CF", "#BED3A6", "#9ABA7E", "#7EA36B")
WORKLOAD_COLORS = tuple(
    BRAND_COLORS[name] for name in ("blue", "orange", "green", "purple")
)
POLICY_REPETITION_COLORS = {
    "equal_count": REPETITION_COLORS,
    "token_balanced": tuple(BRAND_COLORS[name] for name in ("purple", "pink", "teal")),
}
POLICY_MEDIAN_COLORS = {
    "equal_count": BRAND_COLORS["black"],
    "token_balanced": BRAND_COLORS["gray"],
}


def observed_range(repetitions):
    """Summarize matched settings across runs in the supplied series order."""
    cells = list(zip(*repetitions, strict=True))
    return (
        [median(values) for values in cells],
        [min(values) for values in cells],
        [max(values) for values in cells],
    )


def plot_observed_range(axis, positions, repetitions, *, color, line="-",
                        marker="o", horizontal=False, **options):
    """Show the median and the observed minimum and maximum of each setting."""
    centers, minima, maxima = observed_range(repetitions)
    distances = [
        [center - low for center, low in zip(centers, minima, strict=True)],
        [high - center for center, high in zip(centers, maxima, strict=True)],
    ]
    coordinates = (centers, positions) if horizontal else (positions, centers)
    errors = {"xerr" if horizontal else "yerr": distances}

    return axis.errorbar(
        *coordinates, **errors, color=color, linestyle=line, marker=marker,
        markersize=4, linewidth=1.5, elinewidth=1, capsize=2.5, **options,
    )


def save_plot(figure, output: Path, name: str) -> None:
    """Save a print figure and editable SVG with stable metadata."""
    from matplotlib import pyplot as plt

    for extension in ("pdf", "svg", "png"):
        metadata = (
            {"CreationDate": None, "ModDate": None}
            if extension == "pdf"
            else {"Date": None}
            if extension == "svg"
            else {}
        )
        figure.savefig(
            output / "figures" / f"{name}.{extension}", dpi=300, metadata=metadata
        )

    plt.close(figure)
