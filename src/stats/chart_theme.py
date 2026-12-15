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


def _trim_prefix_to_word_boundary(label: str, max_chars: int) -> str:
    """Snap a character prefix back to the nearest preceding word boundary and clean trailing separators."""
    prefix = label[:max_chars]
    if max_chars < len(label) and not label[max_chars].isspace():
        idx = len(prefix) - 1
        while idx >= 0 and not prefix[idx].isspace():
            idx -= 1
        if idx > 0 and prefix[:idx].strip():
            prefix = prefix[:idx]
    cleaned = prefix.rstrip().rstrip(",;:-").rstrip()
    return cleaned if cleaned else prefix.rstrip()


def fit_text_artist_to_width(
    text_artist,
    label: str,
    suffix: str,
    max_width_px: float,
    renderer,
    *,
    ellipsis: str = "…",
) -> str:
    """Truncate label at word boundaries with an ellipsis so label + suffix fits within max_width_px."""
    if max_width_px <= 0:
        text_artist.set_text("")
        return ""

    full_text = f"{label}{suffix}"
    text_artist.set_text(full_text)
    if text_artist.get_window_extent(renderer=renderer).width <= max_width_px:
        return full_text

    lo, hi = 0, len(label)
    best_k = -1
    while lo <= hi:
        mid = (lo + hi) // 2
        cand = f"{label[:mid].rstrip()}{ellipsis}{suffix}" if mid > 0 else f"{ellipsis}{suffix}"
        text_artist.set_text(cand)
        if text_artist.get_window_extent(renderer=renderer).width <= max_width_px:
            best_k = mid
            lo = mid + 1
        else:
            hi = mid - 1

    if best_k > 0:
        trimmed = _trim_prefix_to_word_boundary(label, best_k)
        fitted = f"{trimmed}{ellipsis}{suffix}"
    elif best_k == 0:
        fitted = f"{ellipsis}{suffix}"
    else:
        lo, hi = 0, len(full_text)
        best_fb = -1
        while lo <= hi:
            mid = (lo + hi) // 2
            cand = f"{full_text[:mid].rstrip()}{ellipsis}" if mid > 0 else ellipsis
            text_artist.set_text(cand)
            if text_artist.get_window_extent(renderer=renderer).width <= max_width_px:
                best_fb = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best_fb > 0:
            fitted = f"{_trim_prefix_to_word_boundary(full_text, best_fb)}{ellipsis}"
        elif best_fb == 0:
            fitted = ellipsis
        else:
            fitted = ""

    text_artist.set_text(fitted)
    return fitted


def constrain_yaxis_labels(
    fig,
    ax,
    labels: list[str],
    *,
    suffixes: list[str] | None = None,
    fontsize: float = 8.5,
    fontweight: str | None = None,
    left_pad_frac: float = 0.02,
    tick_gap_pt: float = 8.0,
) -> list[str]:
    """Fit y-axis tick labels into the available left margin and reapply them to ax."""
    if not labels:
        return []

    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    fig_width_px = fig.get_figwidth() * fig.dpi
    px_per_pt = fig.dpi / 72.0
    ax_left_px = ax.get_window_extent(renderer=renderer).x0
    max_width_px = max(0.0, ax_left_px - fig_width_px * left_pad_frac - tick_gap_pt * px_per_pt)

    probe = fig.text(0, 0, "", fontsize=fontsize, fontweight=fontweight)
    try:
        fitted = [
            fit_text_artist_to_width(
                probe,
                label,
                suffixes[i] if suffixes is not None and i < len(suffixes) else "",
                max_width_px,
                renderer,
            )
            for i, label in enumerate(labels)
        ]
    finally:
        probe.remove()

    tick_kwargs: dict = {"fontsize": fontsize}
    if fontweight is not None:
        tick_kwargs["fontweight"] = fontweight
    ax.set_yticklabels(fitted, **tick_kwargs)
    return fitted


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
    right: float = 0.97,
    label_suffixes: list[str] | None = None,
) -> int:
    """Place a frameless, row-major dark legend above the plot area and return the row count."""
    if not handles or not labels:
        return 0

    fontsize = 8.5
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    avail_w_px = max(0.0, (right - left) * fig.get_figwidth() * fig.dpi)
    fs_px = fontsize * (fig.dpi / 72.0)

    cap_cols = min(len(labels), max_cols, 3)
    overhead_px = cap_cols * (1.9 * fs_px) + max(0, cap_cols - 1) * (1.4 * fs_px) + 1.5 * fs_px
    max_label_px = max(0.0, (avail_w_px - overhead_px) / cap_cols)

    probe = fig.text(0, 0, "", fontsize=fontsize)
    try:
        fitted_labels: list[str] = []
        for idx, raw_label in enumerate(labels):
            suffix = ""
            base = raw_label
            if label_suffixes is not None and idx < len(label_suffixes):
                cand_suffix = label_suffixes[idx]
                if cand_suffix and raw_label.endswith(cand_suffix):
                    suffix = cand_suffix
                    base = raw_label[: -len(cand_suffix)]
            fitted_labels.append(fit_text_artist_to_width(probe, base, suffix, max_label_px, renderer))
    finally:
        probe.remove()

    fig_h = max(fig.get_figheight(), 3.0)
    anchor_inches = 0.70 if has_subtitle else 0.46
    y_anchor = 1.0 - anchor_inches / fig_h

    for ncols in range(min(max_cols, len(fitted_labels)), 0, -1):
        ordered_handles = _reorder_legend_row_major(handles, ncols)
        ordered_labels = _reorder_legend_row_major(fitted_labels, ncols)
        legend = fig.legend(
            ordered_handles,
            ordered_labels,
            loc="upper left",
            bbox_to_anchor=(left, y_anchor),
            ncol=ncols,
            frameon=False,
            fontsize=fontsize,
            columnspacing=1.4,
            handlelength=1.4,
            handletextpad=0.5,
            borderpad=0.2,
        )
        fig.canvas.draw()
        if ncols == 1 or legend.get_window_extent(renderer=renderer).width <= avail_w_px:
            for text in legend.get_texts():
                text.set_color(TEXT_PRIMARY)
            return math.ceil(len(fitted_labels) / ncols)
        legend.remove()

    return 0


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
