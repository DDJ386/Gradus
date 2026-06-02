import os
from pathlib import Path
from typing import Sequence

import matplotlib
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker


matplotlib.use("PDF")
plt.style.use("seaborn-v0_8-paper")

PROTOCOL_STYLE = {
    "TwoPLPasha": {"color": "#000000", "marker": "s", "label": "TwoPLPasha"},
    "Ownership": {"color": "#4372c4", "marker": "^", "label": "Ownership"},
    "Hotset": {"color": "#d55e00", "marker": "o", "label": "Hotset"},
    "No Hotset": {"color": "#0072b2", "marker": "s", "label": "No Hotset"},
}

THROUGHPUT_FORMATTER = ticker.FuncFormatter(lambda value, _pos: f"{value / 1000:,.0f}K" if value != 0 else "0")
ABORT_FORMATTER = ticker.FuncFormatter(lambda value, _pos: f"{value * 100:.0f}%" if value != 0.0 else "0")


def plot_line_chart(
    title: str,
    x_values: Sequence[int] | Sequence[float] | Sequence[str],
    y_values: Sequence[tuple[Sequence[int] | Sequence[float], str]],
    x_label: str,
    y_label: str,
    output_path: str | os.PathLike,
    x_formatter: ticker.Formatter | None = None,
    y_formatter: ticker.Formatter | None = None,
):
    os.makedirs(output_path, exist_ok=True)

    output_path = Path(output_path) / (title.replace(" ", "-").replace("/", "_").lower() + ".pdf")
    fig, ax = plt.subplots()
    for y_value, protocol in y_values:
        style = PROTOCOL_STYLE[protocol]
        ax.plot(x_values, y_value, marker=style["marker"], color=style["color"], label=style["label"])
    ax.set_title(title)
    ax.set_xlabel(x_label)
    ax.set_ylabel(y_label)
    ax.grid(axis="y")
    if x_formatter is not None:
        ax.xaxis.set_major_formatter(x_formatter)
    if y_formatter is not None:
        ax.yaxis.set_major_formatter(y_formatter)
    ax.legend()
    fig.savefig(output_path)
    plt.close(fig)
