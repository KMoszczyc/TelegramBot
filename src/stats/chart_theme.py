import math

import matplotlib.dates as mdates

BG_CANVAS = "#11161D"
BG_AXES = "#181E27"
GRID_COLOR = "#2A3240"
SPINE_COLOR = "#384152"
TEXT_PRIMARY = "#F1F5F9"
TEXT_MUTED = "#94A3B8"
OTHERS_COLOR = "#64748B"
AVG_LINE_COLOR = "#94A3B8"
SINGLE_SERIES_COLOR = "#60A5FA"
TREND_ACCENT_COLOR = "#FBBF24"

PALETTE = (
    "#60A5FA",
    "#F472B6",
    "#34D399",
    "#FBBF24",
    "#A78BFA",
    "#2DD4BF",
    "#FB923C",
    "#E879F9",
    "#38BDF8",
    "#A3E635",
    "#F87171",
    "#818CF8",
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
        ax.grid(axis=grid_axis, color=GRID_COLOR, linestyle="--", linewidth=0.6, alpha=0.55)
    else:
        ax.grid(False)

    ax.tick_params(axis="both", colors=TEXT_MUTED, labelsize=tick_labelsize, length=3, width=0.8)
    for label in ax.get_xticklabels() + ax.get_yticklabels():
        label.set_color(TEXT_MUTED)

    if x_label and not (use_date_axis and x_label.strip().lower() == "time"):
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


def _reorder_legend_row_major(items: list, ncols: int) -> list:
    """Reorder legend items so matplotlib's column-major packing reads left-to-right row-by-row."""
    if ncols <= 1 or len(items) <= 1:
        return list(items)
    nrows = math.ceil(len(items) / ncols)
    return [items[row * ncols + col] for col in range(ncols) for row in range(nrows) if row * ncols + col < len(items)]


def place_top_legend(
    fig,
    handles: list,
    labels: list[str],
    *,
    max_cols: int = 4,
    has_subtitle: bool = True,
    left: float = 0.08,
) -> int:
    """Place a frameless, row-major dark legend above the plot area and return the row count."""
    if not handles or not labels:
        return 0

    ncols = min(max_cols, len(labels))
    nrows = math.ceil(len(labels) / ncols)
    ordered_handles = _reorder_legend_row_major(handles, ncols)
    ordered_labels = _reorder_legend_row_major(labels, ncols)

    fig_h = max(fig.get_figheight(), 3.0)
    anchor_inches = 0.70 if has_subtitle else 0.46
    y_anchor = 1.0 - anchor_inches / fig_h

    legend = fig.legend(
        ordered_handles,
        ordered_labels,
        loc="upper left",
        bbox_to_anchor=(left, y_anchor),
        ncol=ncols,
        frameon=False,
        fontsize=8.5,
        columnspacing=1.4,
        handlelength=1.4,
        handletextpad=0.5,
        borderpad=0.2,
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
