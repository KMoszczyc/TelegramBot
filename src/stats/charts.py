import math
import os

import cv2
import matplotlib.pyplot as plt
import networkx as nx
import pandas as pd
import plotly.graph_objects as go
from great_tables import GT, md

import src.core.utils as core_utils
import src.stats.utils as stats_utils
from src.config.enums import ChartType, PeriodFilterMode
from src.config.paths import TEMP_DIR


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


def generate_plot(
    df,
    selected_for_grouping: list,
    grouping_col: str,
    x_col: str,
    y_col: str,
    title: str,
    x_label="time",
    y_label="value",
    chart_type=ChartType.MIXED,
) -> str | None:
    """Render a single-series or grouped chart to a temporary JPEG file, or return None if empty."""
    preprocessed_df = preprocess_df_for_ploting(df, grouping_col, selected_for_grouping, x_col)
    if preprocessed_df.empty:
        return None

    if len(selected_for_grouping) == 1:
        fig, ax = generate_mean_plot(preprocessed_df, y_col)
    else:
        fig, ax = generate_grouped_plot(preprocessed_df, x_col, y_col, grouping_col, chart_type=chart_type)

    try:
        ax.set_title(title)
        ax.set_xlabel(x_label)
        ax.set_ylabel(y_label)
        ax.legend(loc="upper left", ncol=5)
        fig.tight_layout()

        path = os.path.abspath(os.path.join(TEMP_DIR, stats_utils.generate_random_filename("jpg")))
        core_utils.create_dir(TEMP_DIR)
        fig.savefig(path, bbox_inches="tight")
        return path
    finally:
        plt.close(fig)


def generate_mean_plot(df, y_col):
    """Plot a single-group series alongside weekly and monthly-end rolling averages."""
    fig, ax = plt.subplots(figsize=(10, 5))
    cmap = plt.get_cmap("tab10")
    marker = "o" if len(df) == 1 else None
    df[y_col].plot(ax=ax, kind="line", label="value", color=cmap(6), marker=marker)

    weekly_data = df[y_col].resample("W").mean()
    if weekly_data.notna().sum() > 1:
        weekly_data.index = weekly_data.index - pd.offsets.Day(3)
        weekly_data.plot(ax=ax, kind="line", label="weekly avg", color=cmap(2))

    monthly_data = df[y_col].resample("ME").mean()
    if monthly_data.notna().sum() > 1:
        monthly_data.index = monthly_data.index - pd.offsets.Day(15)
        monthly_data.plot(ax=ax, kind="line", label="monthly avg", color=cmap(3))

    return fig, ax


def generate_grouped_plot(df, x_col, y_col, grouping_col, chart_type):
    """Plot multi-group series as stacked daily bars (<=90d) or resampled lines (>90d)."""
    cmap = plt.get_cmap("tab20")
    days_diff = (df.index.max() - df.index.min()).days
    if days_diff > 90 or chart_type == ChartType.LINE:
        fig, ax = plt.subplots(figsize=(10, 5))
        for i, (key, grp) in enumerate(df.groupby(grouping_col)):
            series = grp[y_col].resample("W").mean() if days_diff > 180 else grp[y_col]
            series.plot(ax=ax, kind="line", label=key, color=cmap(i % cmap.N))
        return fig, ax

    pivot_df = df.pivot_table(index=x_col, columns=grouping_col, values=y_col, fill_value=0)
    pivot_df.index = pivot_df.index.strftime("%Y-%m-%d")
    fig, ax = plt.subplots(figsize=(10, 7))
    pivot_df.plot(ax=ax, kind="bar", stacked=True, cmap=cmap)
    ax.tick_params(axis="x", labelrotation=70, labelsize=6)
    plt.setp(ax.get_xticklabels(), ha="right")
    return fig, ax
