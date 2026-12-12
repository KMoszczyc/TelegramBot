import math
import os
from dataclasses import dataclass

import cv2
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import networkx as nx
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from great_tables import GT, md

import src.core.utils as core_utils
import src.stats.chart_theme as chart_theme
import src.stats.utils as stats_utils
from src.config.enums import ChartType, ChartView, MetricKind, PeriodFilterMode
from src.config.paths import TEMP_DIR

DEFAULT_TOP_N = 6
DEFAULT_GRID_MAX_PANELS = 12
DEFAULT_HEATMAP_MAX_ROWS = 20


@dataclass(frozen=True)
class ChartOptions:
    """Validated chart display overrides parsed from command flags."""

    view: ChartView = ChartView.AUTO
    top_n: int = DEFAULT_TOP_N
    show_all: bool = False
    explicit_top: bool = False


def create_table_plt(df, title, columns):
    fig, ax = plt.subplots()
    fig.patch.set_visible(False)
    ax.axis("off")
    ax.axis("tight")

    tab = ax.table(cellText=df.values, colLabels=columns, loc="center")
    # plt.title(title)

    fig.tight_layout()
    tab.auto_set_column_width(col=list(range(len(columns))))  # Provide integer list of columns to adjust
    plt.subplots_adjust(top=0.85, bottom=0.1)

    fig.canvas.draw()
    bbox = tab.get_window_extent(fig.canvas.get_renderer())
    bbox = bbox.from_extents(bbox.xmin - 3, bbox.ymin - 3, bbox.xmax + 3, bbox.ymax + 3)
    bbox_inches = bbox.transformed(fig.dpi_scale_trans.inverted())

    path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("jpg")))
    core_utils.create_dir(TEMP_DIR)
    # fig.savefig(path, bbox_inches='tight')
    fig.savefig(path, bbox_inches=bbox_inches)

    return path


def create_table_plotly(df, command_args, columns):
    is_date_range = command_args.period_mode == PeriodFilterMode.DATE_RANGE
    is_date = command_args.period_mode == PeriodFilterMode.DATE_RANGE

    CELL_HEIGHT = 50
    HEADER_CELL_HEIGHT = CELL_HEIGHT * 1.65 if is_date_range else CELL_HEIGHT
    CELL_WIDTH = 280
    WIDTH = (
        CELL_WIDTH * 1.2 + CELL_WIDTH * (len(columns) - 1)
        if is_date_range or is_date
        else CELL_WIDTH * 0.9 + CELL_WIDTH * (len(columns) - 1)
    )
    WIDTHS = (
        [CELL_WIDTH * 1.2] + [CELL_WIDTH] * (len(columns) - 1)
        if is_date_range or is_date
        else [CELL_WIDTH * 0.9] + [CELL_WIDTH] * (len(columns) - 1)
    )

    layout = go.Layout(
        autosize=True, margin={"l": 0, "r": 1, "t": 0, "b": 0}, height=CELL_HEIGHT * len(df) + HEADER_CELL_HEIGHT + 1, width=WIDTH
    )

    fig = go.Figure(
        data=[
            go.Table(
                header=dict(
                    values=list(columns),
                    fill_color="#2E3A46",
                    font=dict(color="#FFFFFF", family="Roboto", size=26),
                    line_color="#4A525A",
                    align="center",
                    height=HEADER_CELL_HEIGHT,
                ),
                cells=dict(
                    values=[df[col] for col in df.columns],
                    fill_color=["#2E3A46"] + ["#1B1F24"] * (len(columns) - 1),
                    font=dict(color="#E0E0E0", family="Roboto", size=26),
                    line_color="#4A525A",
                    align="left",
                    height=CELL_HEIGHT,
                ),
                columnwidth=WIDTHS,
            )
        ],
        layout=layout,
    )

    path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("jpg")))
    core_utils.create_dir(TEMP_DIR)

    fig.write_image(path, engine="kaleido")

    return path


def create_table(df, title, columns, source_notes):
    df.columns = columns
    gt = GT(df).tab_header(title=title).fmt_markdown(columns=columns)

    if source_notes is not None:
        for note in source_notes:
            gt = gt.tab_source_note(source_note=md(note))
    # gt.show()

    path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("png")))
    core_utils.create_dir(TEMP_DIR)
    gt.save(path)
    print("path", path)
    cut_excess_white_space_from_image(path)

    return path


def cut_excess_white_space_from_image(path):
    img = cv2.imread(path)
    img_gray = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
    start_x, start_y = 0, 0
    end_x, end_y = img.shape[1], img.shape[0]

    x_white_sum = 255 * img_gray.shape[1]
    y_white_sum = 255 * img_gray.shape[0]

    print(img_gray)

    for x in range(img_gray.shape[1]):
        if sum(img_gray[:, x]) < y_white_sum:
            start_x = x
            break
    for x in range(img_gray.shape[1] - 1, 0, -1):
        if sum(img_gray[:, x]) < y_white_sum:
            end_x = x
            break

    for y in range(img_gray.shape[0]):
        if sum(img_gray[y, :]) < x_white_sum:
            start_y = y
            break

    for y in range(img_gray.shape[0] - 1, 0, -1):
        if sum(img_gray[y, :]) < x_white_sum:
            end_y = y
            break

    print(x_white_sum, y_white_sum, start_x, start_y, end_x, end_y)

    img = img[start_y:end_y, start_x:end_x]
    cv2.imwrite(path, img)


def create_relationship_graph(reactions_df, col_1, col_2):
    min_node_size = 300
    max_node_size = 10000
    min_edge_width = 1
    max_edge_width = 30

    reaction_map_df = reactions_df.groupby([col_1, col_2]).size().reset_index().rename(columns={0: "count"})
    reaction_map_df = reaction_map_df[reaction_map_df[col_1] != reaction_map_df[col_2]].copy()  # Remove self-likes

    # Combine bi-directional edges into one, sum their counts
    reaction_map_df["pair"] = reaction_map_df.apply(lambda row: tuple(sorted([row[col_1], row[col_2]])), axis=1)
    combined_df = reaction_map_df.groupby("pair", as_index=False)["count"].sum()
    combined_df[["node1", "node2"]] = pd.DataFrame(combined_df["pair"].tolist(), index=combined_df.index)

    # --- Build Graph ---
    G = nx.Graph()
    for _, row in combined_df.iterrows():
        G.add_edge(row["node1"], row["node2"], weight=row["count"])

    # --- Node Size Scaling ---
    node_strength = dict(G.degree(weight="weight"))
    max_strength = max(node_strength.values(), default=1)
    node_sizes = [min_node_size + (node_strength[n] / max_strength) * (max_node_size - min_node_size) for n in G.nodes()]

    # --- Edge Width Scaling ---
    weights = [G[u][v]["weight"] for u, v in G.edges()]
    max_weight = max(weights, default=1)
    edge_widths = [min_edge_width + (w / max_weight) * (max_edge_width - min_edge_width) for w in weights]

    # --- Layout ---
    pos = nx.circular_layout(G)

    # Normalize positions to avoid floating islands
    for node in pos:
        x, y = pos[node]
        pos[node] = (x * 0.8, y * 0.8)

    # --- Plot ---
    fig, ax = plt.subplots(figsize=(22, 18), facecolor="black")
    plt.axis("off")

    # Draw nodes
    nx.draw_networkx_nodes(G, pos, node_color="#e68a00", node_size=node_sizes, alpha=0.95, ax=ax)

    # Draw edges
    nx.draw_networkx_edges(G, pos, width=edge_widths, edge_color="#ffaa00", alpha=0.6, ax=ax)

    # # Draw node labels (slightly above nodes)
    for node, (x, y) in pos.items():
        # Get the degree or total weight of the node (number of reactions)w
        reaction_count = sum([d["weight"] for u, v, d in G.edges(node, data=True)]) if G.has_node(node) else 0
        label = f"{node}\n[{reaction_count}]"  # Display both node name and reaction count
        ax.text(x, y + 0.035, label, fontsize=13, fontweight="bold", color="white", ha="center", va="center")

    # Edge labels (counts) — adjusted alignment
    edge_labels = {(u, v): str(d["weight"]) for u, v, d in G.edges(data=True)}
    nx.draw_networkx_edge_labels(
        G,
        pos,
        edge_labels=edge_labels,
        font_color="lightgray",
        font_size=10,
        font_weight="bold",
        bbox=dict(boxstyle="round,pad=0.25", fc="black", ec="none", alpha=0.5),
        label_pos=0.55,
    )
    ax.set_title("Relationship Network", fontsize=20, color="white", pad=20)
    plt.tight_layout(pad=5)

    path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("jpg")))
    core_utils.create_dir(TEMP_DIR)
    plt.savefig(path, dpi=250, facecolor=fig.get_facecolor())

    return path


def create_bidirectional_relationship_graph(reactions_df, col_1, col_2, graph_label):
    def edge_width_from_weight(weight):
        return min_edge_width + (weight / max_weight) * (max_edge_width - min_edge_width)

    min_node_size = 300
    max_node_size = 10000
    min_edge_width = 1
    max_edge_width = 30

    reaction_map_df = reactions_df.groupby([col_1, col_2]).size().reset_index().rename(columns={0: "count"})
    reaction_map_df = reaction_map_df[reaction_map_df[col_1] != reaction_map_df[col_2]].copy()  # Remove self-likes
    reaction_map_df = reaction_map_df.rename(columns={col_1: "node1", col_2: "node2"})

    # --- Build Graph ---
    # G = nx.Graph()
    G = nx.DiGraph()
    all_nodes = pd.unique(reaction_map_df[["node1", "node2"]].values.ravel())
    G.add_nodes_from(all_nodes)
    for _, row in reaction_map_df.iterrows():
        G.add_edge(row["node1"], row["node2"], weight=row["count"])

    # --- Node Size Scaling ---
    node_strength = dict(G.degree(weight="weight"))
    max_strength = max(node_strength.values(), default=1)
    node_sizes = [min_node_size + (node_strength[n] / max_strength) * (max_node_size - min_node_size) for n in G.nodes()]

    # --- Edge Width Scaling ---
    weights = [G[u][v]["weight"] for u, v in G.edges()]
    max_weight = max(weights, default=1)
    edge_widths = [min_edge_width + (w / max_weight) * (max_edge_width - min_edge_width) for w in weights]

    # --- Layout ---
    pos = nx.circular_layout(G)

    # Normalize positions to avoid floating islands
    for node in pos:
        x, y = pos[node]
        pos[node] = (x * 0.8, y * 0.8)

    # --- Plot ---
    fig, ax = plt.subplots(figsize=(22, 18), facecolor="black")
    plt.axis("off")

    # Draw nodes
    nx.draw_networkx_nodes(G, pos, node_color="#e68a00", node_size=node_sizes, alpha=0.95, ax=ax)

    # Draw edges
    EDGE_OFFSET = 0.02

    for (u, v), w in zip(G.edges(), edge_widths, strict=False):
        x1, y1 = pos[u]
        x2, y2 = pos[v]

        dx = x2 - x1
        dy = y2 - y1

        sign = (1 if u < v else -1) if G.has_edge(v, u) else 0

        ox = oy = 0.0
        if sign != 0:
            if abs(dx) >= abs(dy):
                oy = EDGE_OFFSET * sign  # horizontal → split vertically
            else:
                ox = EDGE_OFFSET * sign  # vertical → split horizontally

        ax.plot([x1 + ox, x2 + ox], [y1 + oy, y2 + oy], linewidth=w, color="#ffaa00", alpha=0.6, zorder=1)

    # # Draw node labels (slightly above nodes)
    for node, (x, y) in pos.items():
        # Get the degree or total weight of the node (number of reactions)w
        reaction_count = sum(d["weight"] for _, _, d in G.in_edges(node, data=True)) + sum(
            d["weight"] for _, _, d in G.out_edges(node, data=True)
        )

        label = f"{node}\n[{reaction_count}]"  # Display both node name and reaction count
        ax.text(x, y + 0.035, label, fontsize=13, fontweight="bold", color="white", ha="center", va="center")

    # Edge labels (counts) — adjusted alignment
    # edge_labels = {(u, v): str(d['weight']) for u, v, d in G.edges(data=True)}
    # nx.draw_networkx_edge_labels(
    #     G, pos,
    #     edge_labels=edge_labels,
    #     font_color='lightgray',
    #     font_size=10,
    #     font_weight='bold',
    #     bbox=dict(boxstyle='round,pad=0.25', fc='black', ec='none', alpha=0.5),
    #     label_pos=0.55
    # )
    for u, v, d in G.edges(data=True):
        x1, y1 = pos[u]
        x2, y2 = pos[v]

        dx = x2 - x1
        dy = y2 - y1

        if G.has_edge(v, u):
            pair = tuple(sorted((u, v)))
            sign = 1 if (u, v) == pair else -1
        else:
            sign = 0

        ox = oy = 0.0
        if sign != 0:
            if abs(dx) >= abs(dy):
                oy = EDGE_OFFSET * sign
            else:
                ox = EDGE_OFFSET * sign

        # # offset labels so they are not in the middle
        # t = 0.5 + 0.15 * sign # 0.4 or 0.6
        # mx = x1 + dx * t + ox
        # my = y1 + dy * t + oy
        # canonical (undirected) edge
        a, b = sorted((u, v))

        xa, ya = pos[a]
        xb, yb = pos[b]

        # choose position along canonical edge
        t = 0.45 if (u, v) == (a, b) else 0.55
        mx = xa + (xb - xa) * t + ox
        my = ya + (yb - ya) * t + oy

        label = f"{d['weight']} →" if x2 >= x1 else f"← {d['weight']}"

        angle = math.degrees(math.atan2(dy, dx))
        if angle < -90 or angle > 90:
            angle += 180

        ax.text(
            mx,
            my,
            label,
            fontsize=10,
            fontweight="bold",
            color="lightgray",
            ha="center",
            va="center",
            rotation=angle,
            bbox=dict(boxstyle="round,pad=0.25", fc="black", ec="none", alpha=0.6),
            zorder=2,
        )

    ax.set_title(graph_label, fontsize=20, color="white", pad=20)
    plt.tight_layout(pad=5)

    path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("jpg")))
    core_utils.create_dir(TEMP_DIR)
    plt.savefig(path, dpi=250, facecolor=fig.get_facecolor())

    return path


def aggregate_daily_counts(df: pd.DataFrame, grouping_col: str, count_col: str, time_col: str = "timestamp") -> pd.DataFrame:
    """Aggregate daily row counts per group without mutating the source DataFrame."""
    if df.empty:
        return pd.DataFrame(columns=["period", grouping_col, count_col])

    ts = df[time_col]
    if getattr(ts.dt, "tz", None) is not None:
        ts = ts.dt.tz_localize(None)
    period = ts.dt.to_period("D")

    grouped = df.assign(period=period).groupby(["period", grouping_col]).size()
    if grouped.empty:
        return pd.DataFrame(columns=["period", grouping_col, count_col])
    return grouped.unstack(fill_value=0).stack().reset_index(name=count_col)


def preprocess_df_for_ploting(df, grouping_col: str, selected_for_grouping: list, x_col: str):
    """Filter plotting data to selected groups and normalize a PeriodIndex to timestamps."""
    filtered_df = df[df[grouping_col].isin(selected_for_grouping)].copy()
    if filtered_df.empty:
        return filtered_df
    filtered_df = filtered_df.set_index(x_col)
    if isinstance(filtered_df.index, pd.PeriodIndex):
        filtered_df.index = filtered_df.index.to_timestamp()
    return filtered_df


def parse_chart_options(named_args: dict) -> tuple[ChartOptions | None, str]:
    """Validate and extract --view, --top, and --all flags from parsed command arguments."""
    raw_view = named_args.get("view")
    view = ChartView.AUTO
    if raw_view is not None:
        normalized = str(raw_view).strip().lower()
        try:
            view = ChartView(normalized)
        except ValueError:
            valid = ", ".join(v.value for v in ChartView)
            return None, f"Invalid --view value '{raw_view}'. Use one of: {valid}."

    explicit_top = "top" in named_args
    top_n = int(named_args["top"]) if explicit_top else DEFAULT_TOP_N
    show_all = "all" in named_args
    return ChartOptions(view=view, top_n=top_n, show_all=show_all, explicit_top=explicit_top), ""


def determine_bucket_freq(days_diff: int) -> tuple[str, str]:
    """Select daily, weekly, or month-end resampling frequency based on timespan length."""
    if days_diff <= 60:
        return "D", "Daily"
    if days_diff <= 365:
        return "W", "Weekly avg"
    return "ME", "Monthly avg"


def prepare_wide_time_series(
    preprocessed_df: pd.DataFrame,
    grouping_col: str,
    y_col: str,
    metric_kind: MetricKind,
) -> pd.DataFrame:
    """Pivot time-series data to a clean wide DatetimeIndex frame, dropping inactive groups."""
    if preprocessed_df.empty:
        return pd.DataFrame()

    wide = preprocessed_df.pivot_table(
        index=preprocessed_df.index,
        columns=grouping_col,
        values=y_col,
        aggfunc="mean",
    )
    wide.index = pd.to_datetime(wide.index)
    if getattr(wide.index, "tz", None) is not None:
        wide.index = wide.index.tz_localize(None)
    wide = wide.sort_index()

    if metric_kind == MetricKind.COUNT:
        active_cols = [col for col in wide.columns if wide[col].fillna(0).sum() > 0]
    else:
        active_cols = [col for col in wide.columns if not wide[col].dropna().empty]

    if not active_cols:
        return pd.DataFrame()

    wide = wide[active_cols]
    if metric_kind == MetricKind.COUNT:
        full_days = pd.date_range(wide.index.min(), wide.index.max(), freq="D")
        wide = wide.reindex(full_days).fillna(0.0)
    return wide


def resample_wide_series(
    wide_df: pd.DataFrame,
    freq: str,
    metric_kind: MetricKind,
) -> tuple[pd.DataFrame, pd.DataFrame | None, pd.DataFrame | None]:
    """Resample wide series to the target frequency, returning (mean_df, min_df, max_df)."""
    if freq == "D" or wide_df.empty:
        return wide_df.copy(), None, None

    resampler = wide_df.resample(freq)
    mean_df = resampler.mean()
    min_df = resampler.min()
    max_df = resampler.max()

    if metric_kind == MetricKind.COUNT:
        mean_df = mean_df.fillna(0.0)
        min_df = min_df.fillna(0.0)
        max_df = max_df.fillna(0.0)

    return mean_df, min_df, max_df


def select_top_groups(
    wide_df: pd.DataFrame,
    top_n: int,
    show_all: bool,
    metric_kind: MetricKind,
    *,
    combine_others: bool = True,
) -> pd.DataFrame:
    """Sort groups descending by activity/average and optionally collapse tail into 'Others'."""
    if wide_df.empty:
        return wide_df.copy()

    scores = wide_df.fillna(0.0).sum(axis=0) if metric_kind == MetricKind.COUNT else wide_df.mean(axis=0, skipna=True).fillna(0.0)

    ordered_cols = list(scores.sort_values(ascending=False).index)
    sorted_df = wide_df[ordered_cols]

    if show_all or len(ordered_cols) <= top_n:
        return sorted_df

    top_cols = ordered_cols[:top_n]
    result = sorted_df[top_cols].copy()

    if combine_others and metric_kind == MetricKind.COUNT:
        rest_cols = ordered_cols[top_n:]
        others = sorted_df[rest_cols].fillna(0.0).sum(axis=1)
        if others.sum() > 0:
            result["Others"] = others

    return result


def resolve_chart_view(
    view: ChartView,
    metric_kind: MetricKind,
    num_series: int,
    show_all: bool,
    chart_type: ChartType = ChartType.MIXED,
) -> ChartView:
    """Resolve AUTO view and legacy ChartType into the concrete multi-series chart view."""
    if view == ChartView.AUTO and chart_type == ChartType.LINE and metric_kind == MetricKind.COUNT:
        return ChartView.LINE

    if view != ChartView.AUTO:
        if view == ChartView.STACKED and metric_kind == MetricKind.RATIO:
            return ChartView.GRID
        return view

    if metric_kind == MetricKind.COUNT:
        return ChartView.GRID if show_all and num_series > 8 else ChartView.STACKED

    return ChartView.LINE if num_series <= 3 else ChartView.GRID


def compute_outlier_safe_ylim(values: pd.Series, metric_kind: MetricKind) -> tuple[float, float]:
    """Compute y-axis limits that prevent extreme single-day ratio spikes from flattening trends."""
    finite = values.dropna().to_numpy(dtype=float)
    finite = finite[np.isfinite(finite)]
    if finite.size == 0:
        return 0.0, 1.0

    min_val = float(np.min(finite))
    max_val = float(np.max(finite))
    ymin = 0.0 if min_val >= 0 else min_val * 1.12

    if metric_kind == MetricKind.RATIO and finite.size >= 20:
        p95 = float(np.percentile(finite, 95))
        p99 = float(np.percentile(finite, 99))
        if p95 > 0 and max_val > 2.2 * p95:
            ymax = min(max_val * 1.05, max(p95 * 1.45, p99 * 1.15))
            return ymin, max(ymax, 0.1)

    ymax = max_val * 1.12 if max_val > 0 else 1.0
    return ymin, ymax


def _plot_isolated_markers(ax, series: pd.Series, color: str, markersize: float = 4.0) -> None:
    """Render dot markers on non-NaN points that have no adjacent valid neighbors."""
    valid = series.notna()
    if not valid.any():
        return
    prev_valid = valid.shift(1, fill_value=False)
    next_valid = valid.shift(-1, fill_value=False)
    isolated = series[valid & ~prev_valid & ~next_valid]
    if not isolated.empty:
        ax.plot(isolated.index, isolated.values, linestyle="None", marker="o", markersize=markersize, color=color, zorder=4)


def _plot_clipped_peaks(ax, series: pd.Series, ymax: float, color: str, max_annotations: int = 2) -> None:
    """Mark points exceeding ymax with upward triangles and value labels so clipped spikes remain visible."""
    valid = series.dropna()
    clipped = valid[valid > ymax]
    if clipped.empty:
        return

    y_marker = ymax * 0.96
    ax.plot(
        clipped.index,
        np.full(len(clipped), y_marker),
        linestyle="None",
        marker="^",
        markersize=5.5,
        color=color,
        zorder=5,
    )

    midpoint = series.index[len(series.index) // 2] if len(series.index) > 0 else clipped.index[0]
    for ts, val in clipped.nlargest(max_annotations).items():
        ha = "right" if ts >= midpoint else "left"
        dx = -5 if ha == "right" else 5
        ax.annotate(
            chart_theme.format_stat_value(float(val)),
            xy=(ts, y_marker),
            xytext=(dx, -3),
            textcoords="offset points",
            ha=ha,
            va="top",
            fontsize=7.5,
            color=chart_theme.TEXT_MUTED,
            zorder=5,
        )


def _apply_single_point_xlim(ax, index: pd.DatetimeIndex) -> None:
    """Add 1-day padding around a single timestamp so bars/markers do not collapse the axis."""
    if len(index) == 1:
        ts = index[0]
        ax.set_xlim(ts - pd.Timedelta(days=1), ts + pd.Timedelta(days=1))


def generate_single_series_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    metric_kind: MetricKind,
):
    """Render a dark-themed single-user chart with rolling trend (short) or min-max band (long)."""
    mean_df, min_df, max_df = resample_wide_series(wide_df, freq, metric_kind)
    raw_series = wide_df.iloc[:, 0]
    series = mean_df.iloc[:, 0]

    overall_avg = float(raw_series.mean(skipna=True)) if not raw_series.dropna().empty else 0.0
    overall_peak = float(raw_series.max(skipna=True)) if not raw_series.dropna().empty else 0.0

    fig, ax = plt.subplots(figsize=(10.5, 5.2))
    handles = []
    labels = []

    if freq == "D":
        if metric_kind == MetricKind.COUNT:
            bar_container = ax.bar(
                series.index,
                series.values,
                width=0.8,
                color=chart_theme.SINGLE_SERIES_COLOR,
                alpha=0.38,
                label="daily",
            )
            handles.append(bar_container)
            labels.append("daily")
        else:
            (line_daily,) = ax.plot(
                series.index,
                series.values,
                color=chart_theme.SINGLE_SERIES_COLOR,
                alpha=0.55,
                linewidth=1.2,
                marker="o",
                markersize=3.5,
                label="daily",
            )
            handles.append(line_daily)
            labels.append("daily")

        if len(series.dropna()) > 1:
            rolling = series.rolling(7, min_periods=1).mean()
            (line_roll,) = ax.plot(
                rolling.index,
                rolling.values,
                color=chart_theme.TREND_ACCENT_COLOR,
                linewidth=2.3,
                label="7d rolling avg",
                zorder=4,
            )
            handles.append(line_roll)
            labels.append("7d rolling avg")
    else:
        assert min_df is not None and max_df is not None
        min_s = min_df.iloc[:, 0]
        max_s = max_df.iloc[:, 0]
        valid_band = series.notna() & min_s.notna() & max_s.notna()

        if valid_band.sum() > 1:
            band = ax.fill_between(
                series.index,
                min_s.values,
                max_s.values,
                where=valid_band.to_numpy(),
                interpolate=True,
                color=chart_theme.SINGLE_SERIES_COLOR,
                alpha=0.22,
                label="daily min–max",
            )
            handles.append(band)
            labels.append("daily min–max")
        elif valid_band.sum() == 1:
            idx_one = series.index[valid_band][0]
            ax.vlines(
                idx_one,
                min_s[valid_band].iloc[0],
                max_s[valid_band].iloc[0],
                color=chart_theme.SINGLE_SERIES_COLOR,
                alpha=0.45,
                linewidth=3,
            )

        (line_avg,) = ax.plot(
            series.index,
            series.values,
            color=chart_theme.SINGLE_SERIES_COLOR,
            linewidth=2.3,
            label=freq_label.lower(),
            zorder=4,
        )
        _plot_isolated_markers(ax, series, chart_theme.SINGLE_SERIES_COLOR, markersize=4.5)
        handles.append(line_avg)
        labels.append(freq_label.lower())

    _apply_single_point_xlim(ax, series.index)
    ymin, ymax = compute_outlier_safe_ylim(series, metric_kind)
    if freq != "D" and max_df is not None and metric_kind == MetricKind.COUNT:
        peak_band = float(max_df.iloc[:, 0].max(skipna=True))
        ymax = max(ymax, peak_band * 1.12)
    ax.set_ylim(ymin, max(ymax, 0.1))

    chart_theme.style_axis(ax, x_label=x_label, y_label=y_label, use_date_axis=True, grid_axis="y")

    stat_unit = "/d" if metric_kind == MetricKind.COUNT else ""
    subtitle_parts = [
        freq_label,
        f"avg {chart_theme.format_stat_value(overall_avg)}{stat_unit}",
        f"peak {chart_theme.format_stat_value(overall_peak)}{stat_unit}",
    ]
    if metric_kind == MetricKind.COUNT:
        subtitle_parts.append(f"total {chart_theme.format_stat_value(float(raw_series.sum()))}")
    subtitle = " · ".join(subtitle_parts)

    legend_rows = chart_theme.place_top_legend(fig, handles, labels, max_cols=4, has_subtitle=True)
    chart_theme.apply_figure_header(fig, title, subtitle, legend_rows=legend_rows)
    return fig


def generate_stacked_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    top_n: int,
    show_all: bool,
):
    """Render Top-N + 'Others' stacked daily bars (short spans) or stacked area (long spans)."""
    collapsed = select_top_groups(wide_df, top_n, show_all, MetricKind.COUNT, combine_others=True)
    mean_df, _, _ = resample_wide_series(collapsed, freq, MetricKind.COUNT)

    cols = list(mean_df.columns)
    colors = [chart_theme.get_series_color(i, str(col)) for i, col in enumerate(cols)]
    legend_labels = [f"{col} ({chart_theme.format_stat_value(float(collapsed[col].mean()))}/d)" for col in cols]

    fig, ax = plt.subplots(figsize=(11, 5.8))
    handles = []

    if freq == "D" or len(mean_df) <= 2:
        bottom = np.zeros(len(mean_df), dtype=float)
        bar_width = 0.82 if freq == "D" else (5.0 if freq == "W" else 20.0)
        for col, color, label in zip(cols, colors, legend_labels, strict=True):
            vals = mean_df[col].fillna(0.0).to_numpy(dtype=float)
            container = ax.bar(mean_df.index, vals, bottom=bottom, width=bar_width, color=color, alpha=0.9, edgecolor="none", label=label)
            handles.append(container)
            bottom += vals
        _apply_single_point_xlim(ax, mean_df.index)
    else:
        ys = [mean_df[col].fillna(0.0).to_numpy(dtype=float) for col in cols]
        polys = ax.stackplot(
            mean_df.index, *ys, labels=legend_labels, colors=colors, alpha=0.88, linewidth=0.4, edgecolor=chart_theme.BG_CANVAS
        )
        handles.extend(polys)

    total_avg = float(wide_df.fillna(0.0).sum(axis=1).mean())
    chart_theme.style_axis(ax, x_label=x_label, y_label=y_label, use_date_axis=True, grid_axis="y")

    shown_top = sum(1 for c in cols if c != "Others")
    scope_desc = f"All {len(cols)}" if show_all else f"Top {shown_top}" + (" + Others" if "Others" in cols else "")
    subtitle = f"{freq_label} · Stacked · {scope_desc} · chat avg {chart_theme.format_stat_value(total_avg)}/d"

    legend_rows = chart_theme.place_top_legend(fig, handles, legend_labels, max_cols=4, has_subtitle=True)
    chart_theme.apply_figure_header(fig, title, subtitle, legend_rows=legend_rows)
    return fig


def generate_small_multiples_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    metric_kind: MetricKind,
    top_n: int,
    show_all: bool,
    explicit_top: bool,
):
    """Render a Small Multiples grid with metric-smart y-scaling and chat-avg reference for ratios."""
    if show_all:
        cap = len(wide_df.columns)
    elif explicit_top:
        cap = top_n
    else:
        cap = max(top_n, DEFAULT_GRID_MAX_PANELS)

    selected = select_top_groups(wide_df, cap, show_all, metric_kind, combine_others=False)
    mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    n_panels = len(cols)
    ncols = 1 if n_panels == 1 else (2 if n_panels <= 10 else 3)
    nrows = math.ceil(n_panels / ncols)

    fig_w = ncols * 4.4 + 0.6
    fig_h = max(4.0, nrows * 2.2 + 1.2)
    fig, axes = plt.subplots(nrows, ncols, figsize=(fig_w, fig_h), sharex=True, squeeze=False)

    is_ratio = metric_kind == MetricKind.RATIO
    chat_avg = mean_df.mean(axis=1, skipna=True) if is_ratio else None
    shared_ylim = compute_outlier_safe_ylim(mean_df.stack(), metric_kind) if is_ratio else None
    locator = mdates.AutoDateLocator(minticks=3, maxticks=6)
    formatter = mdates.ConciseDateFormatter(locator)

    for idx, col in enumerate(cols):
        row_idx, col_idx = divmod(idx, ncols)
        ax = axes[row_idx][col_idx]
        color = chart_theme.get_series_color(idx, str(col))
        series = mean_df[col]

        if is_ratio and chat_avg is not None:
            ax.plot(chat_avg.index, chat_avg.values, color=chart_theme.AVG_LINE_COLOR, linestyle="--", linewidth=1.0, alpha=0.75, zorder=2)

        ax.plot(series.index, series.values, color=color, linewidth=1.8, zorder=3)
        valid = series.notna()
        if valid.sum() > 1:
            ax.fill_between(
                series.index,
                0.0,
                series.values,
                where=valid.to_numpy(),
                interpolate=True,
                color=color,
                alpha=0.18,
                zorder=1,
            )
        _plot_isolated_markers(ax, series, color, markersize=3.8)
        _apply_single_point_xlim(ax, series.index)

        if shared_ylim is not None:
            ax.set_ylim(*shared_ylim)
            _plot_clipped_peaks(ax, series, shared_ylim[1], color)
        else:
            panel_ylim = compute_outlier_safe_ylim(series, metric_kind)
            ax.set_ylim(*panel_ylim)

        chart_theme.style_axis(ax, use_date_axis=False, grid_axis="y", tick_labelsize=8)
        ax.xaxis.set_major_locator(locator)
        ax.xaxis.set_major_formatter(formatter)

        col_avg = float(wide_df[col].mean(skipna=True)) if not wide_df[col].dropna().empty else 0.0
        unit = "/d" if metric_kind == MetricKind.COUNT else ""
        panel_title = f"{col} · avg {chart_theme.format_stat_value(col_avg)}{unit}"
        ax.set_title(panel_title, loc="left", fontsize=9.5, fontweight="bold", color=chart_theme.TEXT_PRIMARY, pad=5)

    for idx in range(n_panels, nrows * ncols):
        row_idx, col_idx = divmod(idx, ncols)
        axes[row_idx][col_idx].set_visible(False)

    fig.supylabel(y_label, color=chart_theme.TEXT_PRIMARY, fontsize=10, x=0.015)
    fig.supxlabel(x_label, color=chart_theme.TEXT_PRIMARY, fontsize=10, y=0.015)

    scale_note = "shared scale · dashed = chat avg" if is_ratio else "independent y-scale"
    shown_note = f"{n_panels} of {len(wide_df.columns)}" if n_panels < len(wide_df.columns) else f"{n_panels} active"
    subtitle = f"{freq_label} · Small multiples ({shown_note}) · {scale_note}"

    bottom_margin = max(0.06, 0.45 / fig_h)
    chart_theme.apply_figure_header(
        fig,
        title,
        subtitle,
        legend_rows=0,
        left=0.075,
        right=0.98,
        bottom=bottom_margin,
        extra_top_inches=0.28,
    )
    fig.subplots_adjust(hspace=0.42, wspace=0.20 if not is_ratio else 0.14)
    return fig


def generate_line_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    metric_kind: MetricKind,
    top_n: int,
    show_all: bool,
):
    """Render a clean multi-series line overlay with top-N filtering and isolated-point markers."""
    selected = select_top_groups(wide_df, top_n, show_all, metric_kind, combine_others=False)
    mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    fig, ax = plt.subplots(figsize=(11, 5.6))
    handles = []
    labels = []

    unit = "/d" if metric_kind == MetricKind.COUNT else ""
    for i, col in enumerate(cols):
        color = chart_theme.get_series_color(i, str(col))
        series = mean_df[col]
        col_avg = float(wide_df[col].mean(skipna=True)) if not wide_df[col].dropna().empty else 0.0
        label = f"{col} ({chart_theme.format_stat_value(col_avg)}{unit})"
        (line,) = ax.plot(series.index, series.values, color=color, linewidth=1.9, alpha=0.92, label=label)
        _plot_isolated_markers(ax, series, color, markersize=4.0)
        handles.append(line)
        labels.append(label)

    _apply_single_point_xlim(ax, mean_df.index)
    ymin, ymax = compute_outlier_safe_ylim(mean_df.stack(), metric_kind)
    ax.set_ylim(ymin, ymax)
    if metric_kind == MetricKind.RATIO:
        for i, col in enumerate(cols):
            _plot_clipped_peaks(ax, mean_df[col], ymax, chart_theme.get_series_color(i, str(col)))

    chart_theme.style_axis(ax, x_label=x_label, y_label=y_label, use_date_axis=True, grid_axis="y")
    shown_note = f"All {len(cols)}" if show_all or len(cols) == len(wide_df.columns) else f"Top {len(cols)} of {len(wide_df.columns)}"
    subtitle = f"{freq_label} · Lines · {shown_note}"

    legend_rows = chart_theme.place_top_legend(fig, handles, labels, max_cols=4, has_subtitle=True)
    chart_theme.apply_figure_header(fig, title, subtitle, legend_rows=legend_rows)
    return fig


def generate_heatmap_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    metric_kind: MetricKind,
    top_n: int,
    show_all: bool,
    explicit_top: bool,
):
    """Render a Users x Time heatmap matrix with dark-friendly color scale and avg labels."""
    if show_all:
        cap = len(wide_df.columns)
    elif explicit_top:
        cap = top_n
    else:
        cap = max(top_n, DEFAULT_HEATMAP_MAX_ROWS)

    selected = select_top_groups(wide_df, cap, show_all, metric_kind, combine_others=False)
    mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    data = mean_df.T.to_numpy(dtype=float)
    finite = data[np.isfinite(data)]

    if finite.size == 0:
        vmax = 1.0
    elif metric_kind == MetricKind.RATIO:
        vmax = float(np.percentile(finite, 98))
        if vmax <= 0:
            vmax = float(np.max(finite))
    else:
        vmax = float(np.max(finite))
    vmax = max(vmax, 1.0 if metric_kind == MetricKind.COUNT else 0.1)

    fig_h = max(4.2, len(cols) * 0.42 + 1.8)
    fig, ax = plt.subplots(figsize=(11.5, fig_h))

    cmap = plt.get_cmap("inferno").copy()
    cmap.set_bad(color=chart_theme.BG_AXES)
    im = ax.imshow(data, aspect="auto", interpolation="nearest", cmap=cmap, vmin=0.0, vmax=vmax)

    unit = "/d" if metric_kind == MetricKind.COUNT else ""
    y_labels = [f"{col} ({chart_theme.format_stat_value(float(wide_df[col].mean(skipna=True)))}{unit})" for col in cols]
    ax.set_yticks(range(len(cols)))
    ax.set_yticklabels(y_labels, fontsize=9)

    n_cols = len(mean_df.index)
    tick_count = min(10, max(1, n_cols))
    tick_positions = np.unique(np.linspace(0, max(0, n_cols - 1), num=tick_count, dtype=int))
    date_fmt = "%Y-%m" if freq == "ME" else "%Y-%m-%d"
    ax.set_xticks(tick_positions)
    ax.set_xticklabels([mean_df.index[pos].strftime(date_fmt) for pos in tick_positions], fontsize=8.5)

    chart_theme.style_axis(ax, x_label=x_label, use_date_axis=False, grid_axis="none", tick_labelsize=9)

    cbar = fig.colorbar(im, ax=ax, pad=0.02, fraction=0.025)
    cbar.outline.set_edgecolor(chart_theme.SPINE_COLOR)
    cbar.ax.tick_params(colors=chart_theme.TEXT_MUTED, labelsize=8.5)
    cbar.set_label(y_label, color=chart_theme.TEXT_PRIMARY, fontsize=9.5)

    shown_note = f"{len(cols)} of {len(wide_df.columns)}" if len(cols) < len(wide_df.columns) else f"{len(cols)} active"
    subtitle = f"{freq_label} · Heatmap ({shown_note})"

    bottom_margin = max(0.08, 0.55 / fig_h)
    chart_theme.apply_figure_header(fig, title, subtitle, legend_rows=0, left=0.19, right=0.92, bottom=bottom_margin)
    return fig


def generate_plot(
    df,
    selected_for_grouping: list,
    grouping_col: str,
    x_col: str,
    y_col: str,
    title: str,
    x_label: str = "time",
    y_label: str = "value",
    chart_type: ChartType = ChartType.MIXED,
    metric_kind: MetricKind = MetricKind.COUNT,
    view: ChartView = ChartView.AUTO,
    top_n: int = DEFAULT_TOP_N,
    show_all: bool = False,
    explicit_top: bool = False,
) -> str | None:
    """Render a dark-themed single-series or multi-group time-series chart to a PNG file."""
    preprocessed_df = preprocess_df_for_ploting(df, grouping_col, selected_for_grouping, x_col)
    if preprocessed_df.empty:
        return None

    wide_df = prepare_wide_time_series(preprocessed_df, grouping_col, y_col, metric_kind)
    if wide_df.empty:
        return None

    days_diff = (wide_df.index.max() - wide_df.index.min()).days
    freq, freq_label = determine_bucket_freq(days_diff)

    fig = None
    try:
        if len(selected_for_grouping) == 1 or wide_df.shape[1] == 1:
            fig = generate_single_series_plot(wide_df, freq, freq_label, title, x_label, y_label, metric_kind)
        else:
            effective_view = resolve_chart_view(view, metric_kind, wide_df.shape[1], show_all, chart_type=chart_type)
            if effective_view == ChartView.STACKED:
                fig = generate_stacked_plot(wide_df, freq, freq_label, title, x_label, y_label, top_n, show_all)
            elif effective_view == ChartView.GRID:
                fig = generate_small_multiples_plot(
                    wide_df, freq, freq_label, title, x_label, y_label, metric_kind, top_n, show_all, explicit_top
                )
            elif effective_view == ChartView.HEATMAP:
                fig = generate_heatmap_plot(wide_df, freq, freq_label, title, x_label, y_label, metric_kind, top_n, show_all, explicit_top)
            else:
                fig = generate_line_plot(wide_df, freq, freq_label, title, x_label, y_label, metric_kind, top_n, show_all)

        path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("png")))
        core_utils.create_dir(TEMP_DIR)
        return chart_theme.save_figure(fig, path)
    finally:
        if fig is not None:
            plt.close(fig)
