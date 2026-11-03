"""Shared University of Waterloo colours for publication figures and slides."""

from pathlib import Path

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
