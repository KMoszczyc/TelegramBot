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
from scipy.interpolate import PchipInterpolator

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


def prepare_wide_sum(
    preprocessed_df: pd.DataFrame,
    grouping_col: str,
    value_col: str,
    index: pd.DatetimeIndex,
    columns: pd.Index,
) -> pd.DataFrame:
    """Pivot a count/sum column onto the same wide DatetimeIndex and group columns as wide_df."""
    wide = preprocessed_df.pivot_table(
        index=preprocessed_df.index,
        columns=grouping_col,
        values=value_col,
        aggfunc="sum",
    )
    wide.index = pd.to_datetime(wide.index)
    if getattr(wide.index, "tz", None) is not None:
        wide.index = wide.index.tz_localize(None)
    wide = wide.sort_index()
    return wide.reindex(index=index, columns=columns)


def resample_weighted_ratio(num_wide: pd.DataFrame, den_wide: pd.DataFrame, freq: str) -> pd.DataFrame:
    """Resample ratio series by summing numerator and denominator per bucket before dividing."""
    if num_wide.empty or den_wide.empty:
        return pd.DataFrame(index=num_wide.index, columns=num_wide.columns, dtype=float)
    if freq == "D":
        num_sum = num_wide
        den_sum = den_wide
    else:
        num_sum = num_wide.resample(freq).sum(min_count=1)
        den_sum = den_wide.resample(freq).sum(min_count=1)
    return num_sum.divide(den_sum.where(den_sum > 0))


def compute_group_averages(
    wide_df: pd.DataFrame,
    metric_kind: MetricKind,
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
) -> pd.Series:
    """Compute per-group overall averages using true weighted sums when numerator/denominator are supplied."""
    if metric_kind == MetricKind.RATIO and num_wide is not None and den_wide is not None:
        num_totals = num_wide.sum(axis=0, skipna=True)
        den_totals = den_wide.sum(axis=0, skipna=True)
        return num_totals.divide(den_totals.where(den_totals > 0)).reindex(wide_df.columns).fillna(0.0)
    return wide_df.mean(axis=0, skipna=True).fillna(0.0)


def compute_chat_avg_series(
    mean_df: pd.DataFrame,
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
    freq: str = "D",
) -> tuple[pd.Series, float]:
    """Compute per-bucket chat-wide ratio series and overall weighted chat average."""
    if num_wide is not None and den_wide is not None and not num_wide.empty and not den_wide.empty:
        num_bucketed = num_wide if freq == "D" else num_wide.resample(freq).sum(min_count=1)
        den_bucketed = den_wide if freq == "D" else den_wide.resample(freq).sum(min_count=1)
        total_num = num_bucketed.sum(axis=1, min_count=1)
        total_den = den_bucketed.sum(axis=1, min_count=1)
        chat_avg = total_num.divide(total_den.where(total_den > 0)).reindex(mean_df.index)

        total_num_all = float(num_wide.sum(axis=0, skipna=True).sum())
        total_den_all = float(den_wide.sum(axis=0, skipna=True).sum())
        overall_avg = total_num_all / total_den_all if total_den_all > 0 else 0.0
        return chat_avg, overall_avg

    chat_avg = mean_df.mean(axis=1, skipna=True)
    stacked = mean_df.stack().dropna()
    overall_avg = float(stacked.mean()) if not stacked.empty else 0.0
    return chat_avg, overall_avg


def select_top_groups(
    wide_df: pd.DataFrame,
    top_n: int,
    show_all: bool,
    metric_kind: MetricKind,
    *,
    combine_others: bool = True,
    group_scores: pd.Series | None = None,
) -> pd.DataFrame:
    """Sort groups descending by activity/average and optionally collapse tail into 'Others'."""
    if wide_df.empty:
        return wide_df.copy()

    if group_scores is not None:
        scores = group_scores.reindex(wide_df.columns).fillna(0.0)
    elif metric_kind == MetricKind.COUNT:
        scores = wide_df.fillna(0.0).sum(axis=0)
    else:
        scores = wide_df.mean(axis=0, skipna=True).fillna(0.0)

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
    explicit_users: bool = False,
) -> ChartView:
    """Resolve AUTO view and legacy ChartType into the concrete multi-series chart view."""
    if view == ChartView.AUTO and chart_type == ChartType.LINE and metric_kind == MetricKind.COUNT:
        return ChartView.LINE

    if view != ChartView.AUTO:
        if view == ChartView.STACKED and metric_kind == MetricKind.RATIO:
            return ChartView.GRID
        return view

    if metric_kind == MetricKind.COUNT:
        if explicit_users:
            return ChartView.LINE
        return ChartView.GRID if show_all and num_series > 8 else ChartView.STACKED

    return ChartView.LINE if num_series <= 3 else ChartView.GRID


def compute_outlier_safe_ylim(values: pd.Series, metric_kind: MetricKind) -> tuple[float, float]:
    """Compute y-axis limits that prevent extreme ratio spikes from flattening typical trends."""
    finite = values.dropna().to_numpy(dtype=float)
    finite = finite[np.isfinite(finite)]
    if finite.size == 0:
        return 0.0, 1.0

    min_val = float(np.min(finite))
    max_val = float(np.max(finite))
    ymin = 0.0 if min_val >= 0 else min_val * 1.12

    if metric_kind == MetricKind.RATIO and finite.size >= 10:
        p25, p50, p75, p90, p95 = (float(x) for x in np.percentile(finite, [25, 50, 75, 90, 95]))
        iqr = p75 - p25
        pct_cap = max(p95 * 1.18, p90 * 1.35)
        if iqr > 0 or p75 > 0:
            tukey_cap = p75 + 2.0 * iqr if iqr > 0 else pct_cap
            cap = min(pct_cap, max(tukey_cap, p75 * 1.5, p50 * 2.5))
        else:
            cap = pct_cap
        if cap > 0 and max_val > cap * 1.08:
            return ymin, max(cap, 0.1)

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


def _plot_clipped_peaks(
    ax,
    series: pd.Series,
    ymax: float,
    color: str,
    max_annotations: int = 2,
    min_x_spacing_frac: float = 0.18,
) -> None:
    """Mark points exceeding ymax with upward triangles and spaced value labels so clipped spikes remain readable."""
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

    x_nums = mdates.date2num(series.index) if len(series.index) > 0 else np.array([0.0])
    x_span = float(np.max(x_nums) - np.min(x_nums))
    min_x_dist = min_x_spacing_frac * x_span if x_span > 0 else 0.0
    midpoint = series.index[len(series.index) // 2] if len(series.index) > 0 else clipped.index[0]

    placed_x: list[float] = []
    for ts, val in clipped.sort_values(ascending=False).items():
        if len(placed_x) >= max_annotations:
            break
        ts_num = float(mdates.date2num(ts))
        if min_x_dist > 0 and any(abs(ts_num - prev_x) < min_x_dist for prev_x in placed_x):
            continue
        placed_x.append(ts_num)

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


def _format_pct_delta(value: float, reference: float) -> str | None:
    """Format signed percentage difference relative to a positive reference value."""
    if reference <= 0:
        return None
    pct = round(((value - reference) / reference) * 100)
    return f"+{pct}%" if pct > 0 else f"{pct}%"


def _render_ratio_ranking_strip(
    ax,
    cols: list,
    group_avgs: pd.Series,
    overall_chat_avg: float,
    avg_label: str = "chat avg",
) -> None:
    """Render a horizontal ranking bar chart above ratio small multiples for instant cross-user comparison."""
    values = [float(group_avgs[col]) for col in cols]
    colors = [chart_theme.get_series_color(idx, str(col)) for idx, col in enumerate(cols)]
    y_pos = np.arange(len(cols))

    ax.barh(y_pos, values, height=0.66, color=colors, alpha=0.88, edgecolor="none", zorder=3)
    ax.invert_yaxis()
    ax.set_yticks(y_pos)
    ax.set_yticklabels([str(col) for col in cols], fontsize=8.5, fontweight="bold")

    max_ref = max(max(values, default=0.0), overall_chat_avg, 0.1)
    if overall_chat_avg > 0:
        ax.axvline(overall_chat_avg, color=chart_theme.AVG_LINE_COLOR, linestyle="--", linewidth=1.2, alpha=0.9, zorder=4)
        ax.text(
            overall_chat_avg,
            1.03,
            f"{avg_label} {chart_theme.format_stat_value(overall_chat_avg)}",
            transform=ax.get_xaxis_transform(),
            ha="center",
            va="bottom",
            fontsize=7.8,
            color=chart_theme.TEXT_MUTED,
        )

    pad = max_ref * 0.02
    for idx, val in enumerate(values):
        val_str = chart_theme.format_stat_value(val)
        delta = _format_pct_delta(val, overall_chat_avg)
        label = f"{val_str} ({delta})" if delta is not None else val_str
        ax.text(val + pad, idx, label, fontsize=8.2, color=chart_theme.TEXT_PRIMARY, va="center", ha="left", zorder=4)

    ax.set_xlim(0.0, max_ref * 1.28)
    chart_theme.style_axis(ax, use_date_axis=False, grid_axis="x", tick_labelsize=8)
    ax.tick_params(axis="y", colors=chart_theme.TEXT_PRIMARY, length=0)


def _constrain_grid_panel_titles(
    fig,
    panel_title_specs: list[tuple],
    *,
    safety_pad_pt: float = 4.0,
    gap_pt: float = 8.0,
) -> None:
    """Truncate grid subplot titles at word boundaries so they never exceed their subplot width."""
    if not panel_title_specs:
        return

    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    px_per_pt = fig.dpi / 72.0

    for ax, label, suffix, left_title, right_title in panel_title_specs:
        max_width_px = ax.get_window_extent(renderer=renderer).width - safety_pad_pt * px_per_pt
        if right_title is not None:
            max_width_px -= right_title.get_window_extent(renderer=renderer).width + gap_pt * px_per_pt
        chart_theme.fit_text_artist_to_width(left_title, label, suffix, max(0.0, max_width_px), renderer)


def _smooth_stacked_curves(
    index: pd.DatetimeIndex,
    ys: list[np.ndarray],
    points_per_step: int = 8,
) -> tuple[pd.DatetimeIndex, list[np.ndarray]]:
    """Interpolate stacked series with a shape-preserving monotone cubic spline (clamped >= 0)."""
    raw_ys = [np.asarray(y, dtype=float) for y in ys]
    if len(index) < 3 or not raw_ys or points_per_step <= 1:
        return index, raw_ys

    x_days = (index - index[0]).total_seconds().to_numpy(dtype=float) / 86_400.0
    if np.any(np.diff(x_days) <= 0):
        return index, raw_ys

    x_dense = np.linspace(x_days[0], x_days[-1], (len(x_days) - 1) * points_per_step + 1)
    dense_index = index[0] + pd.to_timedelta(x_dense, unit="D")
    smooth_ys = [np.maximum(PchipInterpolator(x_days, y)(x_dense), 0.0) for y in raw_ys]
    return dense_index, smooth_ys


def generate_single_series_plot(
    wide_df: pd.DataFrame,
    freq: str,
    freq_label: str,
    title: str,
    x_label: str,
    y_label: str,
    metric_kind: MetricKind,
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
):
    """Render a dark-themed single-user chart with rolling trend (short) or min-max band (long)."""
    mean_df, min_df, max_df = resample_wide_series(wide_df, freq, metric_kind)
    if metric_kind == MetricKind.RATIO and num_wide is not None and den_wide is not None:
        mean_df = resample_weighted_ratio(num_wide, den_wide, freq)

    raw_series = wide_df.iloc[:, 0]
    series = mean_df.iloc[:, 0]

    group_avgs = compute_group_averages(wide_df, metric_kind, num_wide, den_wide)
    overall_avg = float(group_avgs.iloc[0]) if not group_avgs.empty else 0.0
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
    ymax = max(ymax, 0.1)
    ax.set_ylim(ymin, ymax)
    if metric_kind == MetricKind.RATIO:
        _plot_clipped_peaks(ax, series, ymax, chart_theme.SINGLE_SERIES_COLOR)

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
    explicit_users: bool = False,
    explicit_top: bool = False,
):
    """Render Top-N + 'Others' stacked daily bars (short spans) or smoothed stacked area (long spans)."""
    effective_show_all = show_all or (explicit_users and not explicit_top)
    collapsed = select_top_groups(wide_df, top_n, effective_show_all, MetricKind.COUNT, combine_others=True)
    mean_df, _, _ = resample_wide_series(collapsed, freq, MetricKind.COUNT)

    cols = list(mean_df.columns)
    colors = [chart_theme.get_series_color(i, str(col)) for i, col in enumerate(cols)]
    legend_suffixes = [f" ({chart_theme.format_stat_value(float(collapsed[col].mean()))}/d)" for col in cols]
    legend_labels = [f"{col}{suf}" for col, suf in zip(cols, legend_suffixes, strict=True)]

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
        x_plot, ys_plot = _smooth_stacked_curves(mean_df.index, ys)
        polys = ax.stackplot(
            x_plot,
            *ys_plot,
            labels=legend_labels,
            colors=colors,
            alpha=0.82,
            linewidth=0.0,
            edgecolor="none",
        )
        handles.extend(polys)
        cumulative = np.cumsum(ys_plot, axis=0)
        for cum_y, color in zip(cumulative, colors, strict=True):
            ax.plot(x_plot, cum_y, color=color, linewidth=0.9, alpha=0.92, zorder=3)
        if len(x_plot) > 1:
            ax.margins(x=0.0)
        max_total = float(cumulative[-1].max()) if len(cumulative) > 0 else 0.0
        if max_total > 0:
            ax.set_ylim(0.0, max_total * 1.08)

    total_avg = float(wide_df.fillna(0.0).sum(axis=1).mean())
    chart_theme.style_axis(ax, x_label=x_label, y_label=y_label, use_date_axis=True, grid_axis="y")

    shown_top = sum(1 for c in cols if c != "Others")
    if explicit_users and not explicit_top:
        scope_desc = f"Selected {len(cols)}"
        avg_label = "selected avg"
    else:
        scope_desc = f"All {len(cols)}" if show_all else f"Top {shown_top}" + (" + Others" if "Others" in cols else "")
        avg_label = "chat avg"
    subtitle = f"{freq_label} · Stacked · {scope_desc} · {avg_label} {chart_theme.format_stat_value(total_avg)}/d"

    legend_rows = chart_theme.place_top_legend(
        fig,
        handles,
        legend_labels,
        max_cols=4,
        has_subtitle=True,
        label_suffixes=legend_suffixes,
    )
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
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
    filter_note: str | None = None,
    explicit_users: bool = False,
):
    """Render Small Multiples with vibrant per-user colors and a top ranking bar strip for ratios."""
    effective_show_all = show_all or (explicit_users and not explicit_top)
    if effective_show_all:
        cap = len(wide_df.columns)
    elif explicit_top:
        cap = top_n
    else:
        cap = max(top_n, DEFAULT_GRID_MAX_PANELS)

    is_ratio = metric_kind == MetricKind.RATIO
    group_avgs = compute_group_averages(wide_df, metric_kind, num_wide, den_wide)
    selected = select_top_groups(
        wide_df,
        cap,
        effective_show_all,
        metric_kind,
        combine_others=False,
        group_scores=group_avgs if is_ratio else None,
    )

    if is_ratio and num_wide is not None and den_wide is not None:
        mean_df = resample_weighted_ratio(num_wide[selected.columns], den_wide[selected.columns], freq)
    else:
        mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    n_panels = len(cols)
    ncols = 1 if n_panels == 1 else (2 if n_panels <= 10 else 3)
    nrows = math.ceil(n_panels / ncols)
    fig_w = ncols * 4.4 + 0.6

    has_ranking_strip = is_ratio and n_panels > 1
    if has_ranking_strip:
        bar_h = max(1.6, n_panels * 0.27 + 0.55)
        grid_h = nrows * 2.2
        fig_h = max(4.5, bar_h + grid_h + 1.55)
        fig = plt.figure(figsize=(fig_w, fig_h))
        outer_gs = fig.add_gridspec(2, 1, height_ratios=[bar_h, grid_h], hspace=0.12)
        bar_ax = fig.add_subplot(outer_gs[0])
        panel_gs = outer_gs[1].subgridspec(nrows, ncols, hspace=0.44, wspace=0.14)
        axes = np.empty((nrows, ncols), dtype=object)
        first_ax = None
        for row_idx in range(nrows):
            for col_idx in range(ncols):
                ax = fig.add_subplot(panel_gs[row_idx, col_idx], sharex=first_ax)
                if first_ax is None:
                    first_ax = ax
                axes[row_idx][col_idx] = ax
    else:
        fig_h = max(4.0, nrows * 2.2 + 1.2)
        fig, axes = plt.subplots(nrows, ncols, figsize=(fig_w, fig_h), sharex=True, squeeze=False)
        bar_ax = None

    chat_avg, overall_chat_avg = compute_chat_avg_series(mean_df, num_wide, den_wide, freq) if is_ratio else (None, 0.0)
    shared_ylim = compute_outlier_safe_ylim(mean_df.stack(), metric_kind) if is_ratio else None
    locator = mdates.AutoDateLocator(minticks=3, maxticks=6)
    formatter = mdates.ConciseDateFormatter(locator)
    panel_title_specs = []

    for idx, col in enumerate(cols):
        row_idx, col_idx = divmod(idx, ncols)
        ax = axes[row_idx][col_idx]
        color = chart_theme.get_series_color(idx, str(col))
        series = mean_df[col]
        col_avg = float(group_avgs[col])

        if is_ratio and chat_avg is not None:
            ax.plot(
                chat_avg.index,
                chat_avg.values,
                color=chart_theme.AVG_LINE_COLOR,
                linestyle="--",
                linewidth=1.05,
                alpha=0.80,
                zorder=2,
            )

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
                linewidth=0,
                zorder=1,
            )
        _plot_isolated_markers(ax, series, color, markersize=3.8)
        _apply_single_point_xlim(ax, series.index)
        if len(series) > 1:
            ax.margins(x=0.02)

        if is_ratio:
            assert shared_ylim is not None
            ax.set_ylim(*shared_ylim)
            _plot_clipped_peaks(ax, series, shared_ylim[1], color)
            suffix = f" · {chart_theme.format_stat_value(col_avg)}"
            panel_title = f"{col}{suffix}"
            left_title = ax.set_title(panel_title, loc="left", fontsize=9.5, fontweight="bold", color=chart_theme.TEXT_PRIMARY, pad=5)
            delta_text = _format_pct_delta(col_avg, overall_chat_avg)
            right_title = None
            if delta_text is not None:
                right_title = ax.set_title(delta_text, loc="right", fontsize=8.5, color=chart_theme.TEXT_MUTED, pad=5)
            panel_title_specs.append((ax, str(col), suffix, left_title, right_title))
        else:
            panel_ylim = compute_outlier_safe_ylim(series, metric_kind)
            ax.set_ylim(*panel_ylim)
            suffix = f" · avg {chart_theme.format_stat_value(col_avg)}/d"
            panel_title = f"{col}{suffix}"
            left_title = ax.set_title(panel_title, loc="left", fontsize=9.5, fontweight="bold", color=chart_theme.TEXT_PRIMARY, pad=5)
            panel_title_specs.append((ax, str(col), suffix, left_title, None))

        chart_theme.style_axis(ax, use_date_axis=False, grid_axis="y", tick_labelsize=8)
        ax.xaxis.set_major_locator(locator)
        ax.xaxis.set_major_formatter(formatter)
        if bar_ax is not None and idx + ncols < n_panels:
            ax.tick_params(labelbottom=False)

    for idx in range(n_panels, nrows * ncols):
        row_idx, col_idx = divmod(idx, ncols)
        axes[row_idx][col_idx].set_visible(False)

    avg_label = "selected avg" if explicit_users else "chat avg"
    if bar_ax is not None:
        _render_ratio_ranking_strip(bar_ax, cols, group_avgs, overall_chat_avg, avg_label=avg_label)

    if explicit_users and not explicit_top:
        shown_base = f"Selected {n_panels}"
    else:
        shown_base = f"{n_panels} of {len(wide_df.columns)}" if n_panels < len(wide_df.columns) else f"{n_panels} active"
    shown_note = f"{shown_base} ({filter_note})" if filter_note else shown_base
    if is_ratio:
        scale_note = f"shared scale · dashed = {avg_label} ({chart_theme.format_stat_value(overall_chat_avg)})"
    else:
        scale_note = "independent y-scale"
    subtitle = f"{freq_label} · Small multiples ({shown_note}) · {scale_note}"

    bottom_margin = max(0.055, 0.40 / fig_h)
    chart_theme.apply_figure_header(
        fig,
        title,
        subtitle,
        legend_rows=0,
        left=0.075,
        right=0.98,
        bottom=bottom_margin,
        extra_top_inches=0.38 if bar_ax is not None else 0.28,
    )

    if bar_ax is not None:
        bar_pos = bar_ax.get_position()
        bar_left = max(bar_pos.x0, 0.18)
        bar_ax.set_position([bar_left, bar_pos.y0, bar_pos.x1 - bar_left, bar_pos.height])
        visible_positions = [axes[i // ncols][i % ncols].get_position() for i in range(n_panels)]
        grid_mid_y = (min(p.y0 for p in visible_positions) + max(p.y1 for p in visible_positions)) / 2
        fig.text(0.015, grid_mid_y, y_label, color=chart_theme.TEXT_PRIMARY, fontsize=10, rotation=90, va="center", ha="center")
    else:
        fig.supylabel(y_label, color=chart_theme.TEXT_PRIMARY, fontsize=10, x=0.015)
        fig.subplots_adjust(hspace=0.42, wspace=0.20 if not is_ratio else 0.14)

    if x_label and x_label.strip().lower() != "time":
        fig.supxlabel(x_label, color=chart_theme.TEXT_PRIMARY, fontsize=10, y=0.015)

    _constrain_grid_panel_titles(fig, panel_title_specs)
    if bar_ax is not None:
        chart_theme.constrain_yaxis_labels(fig, bar_ax, [str(c) for c in cols], fontsize=8.5, fontweight="bold")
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
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
    filter_note: str | None = None,
    explicit_users: bool = False,
    explicit_top: bool = False,
):
    """Render a clean multi-series line overlay with top-N filtering and isolated-point markers."""
    effective_show_all = show_all or (explicit_users and not explicit_top)
    is_ratio = metric_kind == MetricKind.RATIO
    group_avgs = compute_group_averages(wide_df, metric_kind, num_wide, den_wide)
    selected = select_top_groups(
        wide_df,
        top_n,
        effective_show_all,
        metric_kind,
        combine_others=False,
        group_scores=group_avgs if is_ratio else None,
    )
    if is_ratio and num_wide is not None and den_wide is not None:
        mean_df = resample_weighted_ratio(num_wide[selected.columns], den_wide[selected.columns], freq)
    else:
        mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    fig, ax = plt.subplots(figsize=(11, 5.6))
    handles = []
    labels = []
    label_suffixes = []

    unit = "/d" if metric_kind == MetricKind.COUNT else ""
    for i, col in enumerate(cols):
        color = chart_theme.get_series_color(i, str(col))
        series = mean_df[col]
        col_avg = float(group_avgs[col])
        suffix = f" ({chart_theme.format_stat_value(col_avg)}{unit})"
        label = f"{col}{suffix}"
        (line,) = ax.plot(series.index, series.values, color=color, linewidth=2.0, alpha=0.94, label=label, zorder=3)
        if metric_kind == MetricKind.COUNT and len(cols) <= 3:
            valid = series.notna()
            if valid.sum() > 1:
                ax.fill_between(
                    series.index,
                    0.0,
                    series.values,
                    where=valid.to_numpy(),
                    interpolate=True,
                    color=color,
                    alpha=0.07,
                    linewidth=0,
                    zorder=1,
                )
        _plot_isolated_markers(ax, series, color, markersize=4.0)
        handles.append(line)
        labels.append(label)
        label_suffixes.append(suffix)

    _apply_single_point_xlim(ax, mean_df.index)
    if len(mean_df) > 1:
        ax.margins(x=0.015)
    ymin, ymax = compute_outlier_safe_ylim(mean_df.stack(), metric_kind)
    ax.set_ylim(ymin, ymax)
    if is_ratio:
        for i, col in enumerate(cols):
            _plot_clipped_peaks(ax, mean_df[col], ymax, chart_theme.get_series_color(i, str(col)))

    chart_theme.style_axis(ax, x_label=x_label, y_label=y_label, use_date_axis=True, grid_axis="y")
    if explicit_users and not explicit_top:
        shown_base = f"Selected {len(cols)}"
    else:
        shown_base = f"All {len(cols)}" if show_all or len(cols) == len(wide_df.columns) else f"Top {len(cols)} of {len(wide_df.columns)}"
    shown_note = f"{shown_base} ({filter_note})" if filter_note else shown_base
    subtitle = f"{freq_label} · Lines · {shown_note}"

    legend_rows = chart_theme.place_top_legend(
        fig,
        handles,
        labels,
        max_cols=4,
        has_subtitle=True,
        label_suffixes=label_suffixes,
    )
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
    num_wide: pd.DataFrame | None = None,
    den_wide: pd.DataFrame | None = None,
    filter_note: str | None = None,
    explicit_users: bool = False,
):
    """Render a Users x Time heatmap matrix with dark-friendly color scale and avg labels."""
    effective_show_all = show_all or (explicit_users and not explicit_top)
    if effective_show_all:
        cap = len(wide_df.columns)
    elif explicit_top:
        cap = top_n
    else:
        cap = max(top_n, DEFAULT_HEATMAP_MAX_ROWS)

    is_ratio = metric_kind == MetricKind.RATIO
    group_avgs = compute_group_averages(wide_df, metric_kind, num_wide, den_wide)
    selected = select_top_groups(
        wide_df,
        cap,
        effective_show_all,
        metric_kind,
        combine_others=False,
        group_scores=group_avgs if is_ratio else None,
    )
    if is_ratio and num_wide is not None and den_wide is not None:
        mean_df = resample_weighted_ratio(num_wide[selected.columns], den_wide[selected.columns], freq)
    else:
        mean_df, _, _ = resample_wide_series(selected, freq, metric_kind)

    cols = list(mean_df.columns)
    data = mean_df.T.to_numpy(dtype=float)
    finite = data[np.isfinite(data)]

    if finite.size == 0:
        vmax = 1.0
    elif is_ratio:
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
    y_suffixes = [f" ({chart_theme.format_stat_value(float(group_avgs[col]))}{unit})" for col in cols]
    y_labels = [f"{col}{suf}" for col, suf in zip(cols, y_suffixes, strict=True)]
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

    if explicit_users and not explicit_top:
        shown_base = f"Selected {len(cols)}"
    else:
        shown_base = f"{len(cols)} of {len(wide_df.columns)}" if len(cols) < len(wide_df.columns) else f"{len(cols)} active"
    shown_note = f"{shown_base} ({filter_note})" if filter_note else shown_base
    subtitle = f"{freq_label} · Heatmap ({shown_note})"

    bottom_margin = max(0.08, 0.55 / fig_h)
    chart_theme.apply_figure_header(fig, title, subtitle, legend_rows=0, left=0.19, right=0.92, bottom=bottom_margin)
    chart_theme.constrain_yaxis_labels(fig, ax, [str(c) for c in cols], suffixes=y_suffixes, fontsize=9)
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
    numerator_col: str | None = None,
    denominator_col: str | None = None,
    filter_note: str | None = None,
    explicit_users: bool = False,
) -> str | None:
    """Render a dark-themed single-series or multi-group time-series chart to a PNG file."""
    preprocessed_df = preprocess_df_for_ploting(df, grouping_col, selected_for_grouping, x_col)
    if preprocessed_df.empty:
        return None

    wide_df = prepare_wide_time_series(preprocessed_df, grouping_col, y_col, metric_kind)
    if wide_df.empty:
        return None

    num_wide = None
    den_wide = None
    if (
        metric_kind == MetricKind.RATIO
        and numerator_col
        and denominator_col
        and numerator_col in preprocessed_df.columns
        and denominator_col in preprocessed_df.columns
    ):
        num_wide = prepare_wide_sum(preprocessed_df, grouping_col, numerator_col, wide_df.index, wide_df.columns)
        den_wide = prepare_wide_sum(preprocessed_df, grouping_col, denominator_col, wide_df.index, wide_df.columns)

    days_diff = (wide_df.index.max() - wide_df.index.min()).days
    freq, freq_label = determine_bucket_freq(days_diff)

    fig = None
    try:
        if len(selected_for_grouping) == 1 or wide_df.shape[1] == 1:
            fig = generate_single_series_plot(
                wide_df, freq, freq_label, title, x_label, y_label, metric_kind, num_wide=num_wide, den_wide=den_wide
            )
        else:
            effective_view = resolve_chart_view(
                view, metric_kind, wide_df.shape[1], show_all, chart_type=chart_type, explicit_users=explicit_users
            )
            if effective_view == ChartView.STACKED:
                fig = generate_stacked_plot(
                    wide_df,
                    freq,
                    freq_label,
                    title,
                    x_label,
                    y_label,
                    top_n,
                    show_all,
                    explicit_users=explicit_users,
                    explicit_top=explicit_top,
                )
            elif effective_view == ChartView.GRID:
                fig = generate_small_multiples_plot(
                    wide_df,
                    freq,
                    freq_label,
                    title,
                    x_label,
                    y_label,
                    metric_kind,
                    top_n,
                    show_all,
                    explicit_top,
                    num_wide=num_wide,
                    den_wide=den_wide,
                    filter_note=filter_note,
                    explicit_users=explicit_users,
                )
            elif effective_view == ChartView.HEATMAP:
                fig = generate_heatmap_plot(
                    wide_df,
                    freq,
                    freq_label,
                    title,
                    x_label,
                    y_label,
                    metric_kind,
                    top_n,
                    show_all,
                    explicit_top,
                    num_wide=num_wide,
                    den_wide=den_wide,
                    filter_note=filter_note,
                    explicit_users=explicit_users,
                )
            else:
                fig = generate_line_plot(
                    wide_df,
                    freq,
                    freq_label,
                    title,
                    x_label,
                    y_label,
                    metric_kind,
                    top_n,
                    show_all,
                    num_wide=num_wide,
                    den_wide=den_wide,
                    filter_note=filter_note,
                    explicit_users=explicit_users,
                    explicit_top=explicit_top,
                )

        path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("png")))
        core_utils.create_dir(TEMP_DIR)
        return chart_theme.save_figure(fig, path)
    finally:
        if fig is not None:
            plt.close(fig)


def _choose_profit_prescale(max_abs_value: int) -> int:
    """Return a power-of-1000 prescale only when values exceed safe float64 precision."""
    if max_abs_value < 10**15:
        return 1
    exp = 3
    while max_abs_value >= 10 ** (exp + 12):
        exp += 3
    return 10**exp


def _symlog_transform(values: np.ndarray, linthresh: float) -> np.ndarray:
    """Apply a smooth signed log10 transform so small and huge swings are both readable."""
    return np.sign(values) * np.log10(1.0 + np.abs(values) / linthresh)


def _choose_linthresh(abs_values: list[float], *, spread_trigger: float, low_factor: float) -> float:
    """Choose a symmetric-log linear threshold that keeps typical values nearly linear."""
    nonzero = [v for v in abs_values if v > 0]
    if not nonzero:
        return 1.0
    max_abs = max(nonzero)
    min_abs = min(nonzero)
    if max_abs / min_abs >= spread_trigger:
        return max(10.0, min_abs * low_factor)
    return max(10.0, max_abs / 3.0)


def _build_symlog_ticks(
    min_val: float,
    max_val: float,
    linthresh: float,
    prescale: int,
    format_credits_fn,
    *,
    max_ticks: int = 7,
) -> tuple[list[float], list[str]]:
    """Build well-spaced symmetric-log tick positions and compact credit labels."""
    span_phi = float(_symlog_transform(np.array([max_val]), linthresh)[0] - _symlog_transform(np.array([min_val]), linthresh)[0])
    min_phi_gap = max(span_phi / max(max_ticks + 1, 2), 0.35)

    raw_candidates: list[float] = [0.0]
    max_abs = max(abs(min_val), abs(max_val), 1.0)
    max_exp = int(math.ceil(math.log10(max_abs))) + 1
    min_exp = max(0, int(math.floor(math.log10(max(linthresh * 0.5, 1.0)))))
    for exp in range(min_exp, max_exp + 1):
        for mult in (1.0, 5.0):
            mag = mult * (10.0**exp)
            if mag < linthresh * 0.7:
                continue
            if -mag >= min_val * 1.02:
                raw_candidates.append(-mag)
            if mag <= max_val * 1.02:
                raw_candidates.append(mag)

    raw_candidates = sorted(set(raw_candidates))
    phis = _symlog_transform(np.array(raw_candidates, dtype=float), linthresh)

    selected: list[tuple[float, float]] = [(0.0, 0.0)]
    for raw, phi in sorted(zip(raw_candidates, phis, strict=True), key=lambda item: (abs(item[0]) == 0, abs(item[0]))):
        if raw == 0.0:
            continue
        if all(abs(phi - sel_phi) >= min_phi_gap for sel_phi, _ in selected):
            selected.append((float(phi), float(raw)))

    selected.sort(key=lambda item: item[0])
    positions = [phi for phi, _ in selected]
    labels = ["0" if raw == 0.0 else format_credits_fn(round(raw * prescale), signed=(raw > 0)) for _, raw in selected]
    return positions, labels


def generate_betstats_chart(report, title: str) -> str:
    """Render a 2-panel dark symlog Matplotlib dashboard for /betstats and return the PNG path."""
    if report is None or report.total_bets == 0:
        return ""

    from fractions import Fraction

    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    from src.models.data.bet_stats import format_compact_credits, format_win_pct

    cum_actual: list[int] = []
    running_actual = 0
    for spin in report.spins:
        running_actual += int(spin.profit)
        cum_actual.append(running_actual)

    abs_candidates = [abs(v) for v in cum_actual]
    abs_candidates.extend(abs(int(r.profit)) for r in report.rows)
    max_abs = max(abs_candidates) if abs_candidates else 0
    prescale = _choose_profit_prescale(max_abs)

    actual_arr = np.array([float(Fraction(v, prescale)) for v in cum_actual], dtype=float)
    profits_arr = np.array([float(Fraction(int(r.profit), prescale)) for r in report.rows], dtype=float)
    x_spins = np.arange(1, len(cum_actual) + 1)

    nonzero_cum = [abs(float(v)) for v in actual_arr if v != 0.0]
    if nonzero_cum and max(nonzero_cum) / min(nonzero_cum) >= 25.0:
        top_linthresh = max(10.0, float(np.percentile(nonzero_cum, 20)))
    else:
        top_linthresh = _choose_linthresh(nonzero_cum, spread_trigger=25.0, low_factor=0.5)

    bot_linthresh = _choose_linthresh([abs(float(v)) for v in profits_arr], spread_trigger=15.0, low_factor=0.35)

    y_phi = _symlog_transform(actual_arr, top_linthresh)
    bar_phi = _symlog_transform(profits_arr, bot_linthresh)

    fig = None
    try:
        fig = Figure(figsize=(10.6, 7.6))
        FigureCanvasAgg(fig)
        gs = fig.add_gridspec(2, 1, height_ratios=[1.25, 1.05], hspace=0.44)
        ax_top = fig.add_subplot(gs[0])
        ax_bot = fig.add_subplot(gs[1])

        subtitle = (
            f"{report.total_bets:,} bets  ·  {report.total_wins:,} wins ({report.win_rate_pct:.1f}%)  ·  "
            f"Staked {format_compact_credits(report.total_bet_sum)}  ·  "
            f"Net {format_compact_credits(report.total_profit, signed=True)}"
        )
        chart_theme.apply_figure_header(
            fig,
            title,
            subtitle=subtitle,
            left=0.20,
            right=0.96,
            bottom=0.09,
            extra_top_inches=0.38,
        )

        ax_top.axhline(0.0, color=chart_theme.SPINE_COLOR, linewidth=0.9, linestyle=":")
        if len(x_spins) == 1:
            dot_color = "#2ECC71" if actual_arr[0] >= 0 else "#F85149"
            ax_top.plot(x_spins, y_phi, marker="o", markersize=8, color=dot_color)
            ax_top.set_xlim(0.5, 1.5)
        else:
            ax_top.plot(x_spins, y_phi, color="#58A6FF", linewidth=2.1)
            ax_top.fill_between(x_spins, 0.0, y_phi, where=y_phi >= 0.0, interpolate=True, color="#2ECC71", alpha=0.18)
            ax_top.fill_between(x_spins, 0.0, y_phi, where=y_phi <= 0.0, interpolate=True, color="#F85149", alpha=0.18)

        end_x = float(x_spins[-1])
        end_y = float(y_phi[-1])
        end_color = "#2ECC71" if actual_arr[-1] >= 0 else "#F85149"
        ax_top.scatter([end_x], [end_y], color=end_color, s=42, zorder=5, edgecolors=chart_theme.BG_CANVAS, linewidths=0.8)
        x_pad = max(len(x_spins) * 0.08, 0.8)
        if len(x_spins) > 1:
            ax_top.set_xlim(1.0, end_x + x_pad)
        ax_top.annotate(
            format_compact_credits(report.total_profit, signed=True),
            xy=(end_x, end_y),
            xytext=(6, 0),
            textcoords="offset points",
            va="center",
            ha="left",
            fontsize=8.5,
            fontweight="bold",
            color=end_color,
        )

        top_min = min(0.0, float(np.min(actual_arr)))
        top_max = max(0.0, float(np.max(actual_arr)))
        top_ticks, top_labels = _build_symlog_ticks(top_min, top_max, top_linthresh, prescale, format_compact_credits)
        ax_top.set_yticks(top_ticks)
        ax_top.set_yticklabels(top_labels)
        top_phi_min = min(0.0, float(np.min(y_phi)))
        top_phi_max = max(0.0, float(np.max(y_phi)))
        top_phi_span = max(top_phi_max - top_phi_min, 0.5)
        ax_top.set_ylim(top_phi_min - top_phi_span * 0.10, top_phi_max + top_phi_span * 0.12)

        ax_top.set_title("Cumulative Net Profit (symlog scale)", loc="left", fontsize=10.5, color=chart_theme.TEXT_PRIMARY, pad=9)
        chart_theme.style_axis(ax_top, x_label="Spin #", y_label="Net Credits", use_date_axis=False, grid_axis="both")

        y_labels = [f"{r.bet_type}  ({r.bets:,} · {format_win_pct(r.win_rate_pct)} W)" for r in report.rows]
        colors = ["#2ECC71" if r.profit >= 0 else "#F85149" for r in report.rows]
        y_pos = np.arange(len(y_labels))

        bars = ax_bot.barh(y_pos, bar_phi, color=colors, height=0.60, edgecolor="none")
        ax_bot.axvline(0.0, color=chart_theme.SPINE_COLOR, linewidth=0.95)
        ax_bot.set_yticks(y_pos)
        ax_bot.set_yticklabels(y_labels, color=chart_theme.TEXT_PRIMARY, fontsize=9.0)
        ax_bot.invert_yaxis()

        min_phi = min([0.0, *bar_phi.tolist()])
        max_phi = max([0.0, *bar_phi.tolist()])
        span_phi = max(max_phi - min_phi, 0.5)
        pad_left = span_phi * 0.18 if min_phi < 0 else span_phi * 0.04
        pad_right = span_phi * 0.18 if max_phi >= 0 else span_phi * 0.06
        ax_bot.set_xlim(min_phi - pad_left, max_phi + pad_right)

        for bar, row, val in zip(bars, report.rows, bar_phi.tolist(), strict=True):
            ann = format_compact_credits(row.profit, signed=True)
            offset = span_phi * 0.02
            if val >= 0:
                ax_bot.text(
                    val + offset,
                    bar.get_y() + bar.get_height() / 2,
                    ann,
                    va="center",
                    ha="left",
                    fontsize=8.5,
                    fontweight="bold",
                    color="#2ECC71" if row.profit >= 0 else "#F85149",
                )
            else:
                ax_bot.text(
                    val - offset,
                    bar.get_y() + bar.get_height() / 2,
                    ann,
                    va="center",
                    ha="right",
                    fontsize=8.5,
                    fontweight="bold",
                    color="#F85149",
                )

        bot_min = min(0.0, float(np.min(profits_arr)))
        bot_max = max(0.0, float(np.max(profits_arr)))
        bot_ticks, bot_labels = _build_symlog_ticks(bot_min, bot_max, bot_linthresh, prescale, format_compact_credits)
        ax_bot.set_xticks(bot_ticks)
        ax_bot.set_xticklabels(bot_labels)

        ax_bot.set_title("Net Profit by Bet Type (symlog scale)", loc="left", fontsize=10.5, color=chart_theme.TEXT_PRIMARY, pad=9)
        chart_theme.style_axis(ax_bot, x_label="Net Credits", use_date_axis=False, grid_axis="x")

        path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("png")))
        core_utils.create_dir(TEMP_DIR)
        return chart_theme.save_figure(fig, path)
    finally:
        if fig is not None:
            fig.clear()
