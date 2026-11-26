"""Waterloo colors and distinct series styles for measured-data charts."""

CHARCOAL = "#171717"
GOLD = "#B78600"
GREEN = "#207949"
RED = "#BB0F33"
YELLOW = "#FED34C"

WATERLOO_COLORS = (CHARCOAL, GOLD, GREEN, RED, YELLOW)
BAR_COLORS = (GREEN, GOLD, RED, YELLOW, "#A7D9BE")
MARKERS = ("o", "s", "^", "D", "v")
POLICY_INDICES = {"equal_count": 0, "token_balanced": 1, "estimated_compute": 2}


def series_style(label: str, index: int = 0, *, bar: bool = False) -> dict:
    """Use solid lines and distinct markers, with green replacing charcoal in bars."""
    normalized = label.lower().replace(" ", "_")
    style_index = POLICY_INDICES.get(normalized, index)
    colors = BAR_COLORS if bar else WATERLOO_COLORS

    return {
        "color": colors[style_index % len(colors)],
        "marker": MARKERS[style_index % len(MARKERS)],
        "linestyle": "-",
    }
