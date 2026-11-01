"""Shared categorical colours and vector output for publication figures."""

from pathlib import Path

POLICY_COLORS = {"equal_count": "#0072B2", "token_balanced": "#D55E00"}
REPETITION_COLORS = ("#0072B2", "#D55E00", "#009E73")
BATCH_COLORS = ("#CC79A7", "#56B4E9", "#E69F00", "#009E73")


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
