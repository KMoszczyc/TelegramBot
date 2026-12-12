import math

import matplotlib.dates as mdates

BG_CANVAS = "#1B1F24"
BG_AXES = "#222831"
GRID_COLOR = "#343B44"
SPINE_COLOR = "#4A525A"
TEXT_PRIMARY = "#E6EDF3"
TEXT_MUTED = "#9AA4B2"
OTHERS_COLOR = "#6E7681"
AVG_LINE_COLOR = "#8B949E"
SINGLE_SERIES_COLOR = "#58A6FF"
TREND_ACCENT_COLOR = "#F2CC60"

PALETTE = (
    "#58A6FF",
    "#FF7B72",
    "#3FB950",
    "#F2CC60",
    "#BC8CFF",
    "#39C5CF",
    "#FFA657",
    "#F778BA",
    "#79C0FF",
    "#56D364",
    "#D29922",
    "#D2A8FF",
)


def get_series_color(index: int, label: str | None = None) -> str:
    """Return a high-luminance accent color, or muted slate for 'Others'."""
    if label == "Others":
        return OTHERS_COLOR
    return PALETTE[index % len(PALETTE)]


def format_chart_title(title: str) -> str:
    """Collapse repeated whitespace and strip trailing colons from chart titles."""
    return " ".join(title.split()).rstrip(":").strip()


def format_stat_value(value: float) -> str:
    """Format numeric stats compactly for subtitles, panel headers, and legends."""
    if abs(value) < 1e-9:
        return "0"
    if abs(value) < 10:
        return f"{value:.2f}"
    if abs(value) < 100:
        return f"{value:.1f}"
    return f"{value:,.0f}"


def style_axis(
    ax,
    *,
    x_label: str | None = None,
    y_label: str | None = None,
    use_date_axis: bool = True,
    grid_axis: str = "y",
    tick_labelsize: int = 9,
) -> None:
    """Apply the mid-dark slate theme, spines, gridlines, and concise date ticks to an axis."""
    ax.set_facecolor(BG_AXES)

    for spine_name in ("top", "right"):
        ax.spines[spine_name].set_visible(False)
    for spine_name in ("left", "bottom"):
        ax.spines[spine_name].set_color(SPINE_COLOR)
        ax.spines[spine_name].set_linewidth(0.8)

    ax.set_axisbelow(True)
    if grid_axis in ("x", "y", "both"):
        ax.grid(axis=grid_axis, color=GRID_COLOR, linestyle="--", linewidth=0.7, alpha=0.7)
    else:
        ax.grid(False)

    ax.tick_params(axis="both", colors=TEXT_MUTED, labelsize=tick_labelsize, length=4, width=0.8)
    for label in ax.get_xticklabels() + ax.get_yticklabels():
        label.set_color(TEXT_MUTED)

    if x_label:
        ax.set_xlabel(x_label, color=TEXT_PRIMARY, fontsize=10, labelpad=6)
    if y_label:
        ax.set_ylabel(y_label, color=TEXT_PRIMARY, fontsize=10, labelpad=6)

    if use_date_axis:
        locator = mdates.AutoDateLocator(minticks=4, maxticks=10)
        formatter = mdates.ConciseDateFormatter(locator)
        ax.xaxis.set_major_locator(locator)
        ax.xaxis.set_major_formatter(formatter)


def apply_figure_header(
    fig,
    title: str,
    subtitle: str | None = None,
    *,
    legend_rows: int = 0,
    left: float = 0.08,
    right: float = 0.97,
    bottom: float = 0.11,
    extra_top_inches: float = 0.0,
) -> None:
    """Set dark canvas background, top title/subtitle, and compute non-overlapping subplot margins."""
    fig.patch.set_facecolor(BG_CANVAS)
    fig_h = max(fig.get_figheight(), 3.0)

    clean_title = format_chart_title(title)
    title_y = 1.0 - 0.16 / fig_h
    fig.text(
        left,
        title_y,
        clean_title,
        ha="left",
        va="top",
        fontsize=13,
        fontweight="bold",
        color=TEXT_PRIMARY,
    )

    header_inches = 0.44
    if subtitle:
        subtitle_y = 1.0 - 0.44 / fig_h
        fig.text(
            left,
            subtitle_y,
            subtitle,
            ha="left",
            va="top",
            fontsize=9.5,
            color=TEXT_MUTED,
        )
        header_inches = 0.68

    legend_inches = (0.28 * legend_rows + 0.14) if legend_rows > 0 else 0.08
    top_margin = max(0.35, 1.0 - (header_inches + legend_inches + extra_top_inches) / fig_h)
    fig.subplots_adjust(left=left, right=right, bottom=bottom, top=top_margin)


def place_top_legend(
    fig,
    handles: list,
    labels: list[str],
    *,
    max_cols: int = 4,
    has_subtitle: bool = True,
    left: float = 0.08,
) -> int:
    """Place a styled dark legend above the plot area and return the number of legend rows."""
    if not handles or not labels:
        return 0

    ncols = min(max_cols, len(labels))
    nrows = math.ceil(len(labels) / ncols)
    fig_h = max(fig.get_figheight(), 3.0)
    anchor_inches = 0.70 if has_subtitle else 0.46
    y_anchor = 1.0 - anchor_inches / fig_h

    legend = fig.legend(
        handles,
        labels,
        loc="upper left",
        bbox_to_anchor=(left, y_anchor),
        ncol=ncols,
        frameon=True,
        facecolor=BG_AXES,
        edgecolor=SPINE_COLOR,
        framealpha=0.95,
        fontsize=8.5,
        columnspacing=1.2,
        handlelength=1.8,
        borderpad=0.45,
    )
    for text in legend.get_texts():
        text.set_color(TEXT_PRIMARY)

    return nrows


def save_figure(fig, path: str, dpi: int = 160) -> str:
    """Save figure as a crisp PNG with the dark canvas facecolor."""
    fig.savefig(
        path,
        dpi=dpi,
        facecolor=BG_CANVAS,
        edgecolor="none",
        bbox_inches="tight",
        pad_inches=0.22,
    )
    return path
