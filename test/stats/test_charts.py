import warnings
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.config.enums import ChartType, ChartView, MetricKind
from src.stats import chart_theme, charts


@pytest.mark.parametrize(
    ("timestamps", "users", "expected_rows"),
    [
        pytest.param([], [], 0, id="empty_df"),
        pytest.param(
            pd.to_datetime(["2026-01-01 10:00+01:00", "2026-01-01 11:00+01:00", "2026-01-02 09:00+01:00"]).tz_convert(TIMEZONE),
            ["alice", "bob", "alice"],
            4,
            id="tz_aware_multiple_users",
        ),
        pytest.param(
            pd.to_datetime(["2026-01-01 10:00", "2026-01-02 10:00"]),
            ["alice", "alice"],
            2,
            id="naive_single_user",
        ),
    ],
)
def test_aggregate_daily_counts(timestamps, users, expected_rows):
    df = pd.DataFrame({"timestamp": timestamps, "final_username": users})
    original_df = df.copy()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", UserWarning)
        result = charts.aggregate_daily_counts(df, "final_username", "message_count")

    assert list(result.columns) == ["period", "final_username", "message_count"]
    assert len(result) == expected_rows
    assert df.equals(original_df)
    assert not any("timezone information" in str(w.message) for w in caught)


@pytest.mark.parametrize(
    ("selected", "expected_len"),
    [
        pytest.param(["alice"], 2, id="selected_user"),
        pytest.param(["nobody"], 0, id="missing_user_empty"),
    ],
)
def test_preprocess_df_for_ploting(selected, expected_len):
    periods = pd.period_range("2026-01-01", periods=2, freq="D")
    df = pd.DataFrame({"period": periods, "final_username": ["alice", "alice"], "message_count": [3, 5]})

    processed = charts.preprocess_df_for_ploting(df, "final_username", selected, "period")

    assert len(processed) == expected_len
    if expected_len > 0:
        assert isinstance(processed.index, pd.DatetimeIndex)
    assert "period" in df.columns


@pytest.mark.parametrize(
    ("days", "users", "chart_type", "expect_file"),
    [
        pytest.param(1, ["alice"], ChartType.MIXED, True, id="single_user_1_day"),
        pytest.param(14, ["alice"], ChartType.MIXED, True, id="single_user_14_days"),
        pytest.param(365, ["alice"], ChartType.MIXED, True, id="single_user_1_year_me_resample"),
        pytest.param(10, ["alice", "bob"], ChartType.MIXED, True, id="multi_user_stacked_bar"),
        pytest.param(120, ["alice", "bob"], ChartType.MIXED, True, id="multi_user_line_over_90d"),
        pytest.param(220, ["alice", "bob"], ChartType.MIXED, True, id="multi_user_weekly_resample_over_180d"),
        pytest.param(10, ["alice", "bob"], ChartType.LINE, True, id="multi_user_forced_line"),
        pytest.param(100, [f"user_{i}" for i in range(25)], ChartType.MIXED, True, id="over_20_users_color_wrap"),
        pytest.param(0, ["alice"], ChartType.MIXED, False, id="empty_single_user_returns_none"),
        pytest.param(0, ["alice", "bob"], ChartType.MIXED, False, id="empty_multi_user_returns_none"),
    ],
)
def test_generate_plot_renders_and_closes_figures(tmp_path, monkeypatch, days, users, chart_type, expect_file):
    monkeypatch.setattr(charts, "TEMP_DIR", str(tmp_path))
    plt.close("all")

    if days == 0:
        raw_df = pd.DataFrame(columns=["timestamp", "final_username"])
    else:
        dates = pd.date_range("2025-01-01", periods=days, freq="D", tz=TIMEZONE)
        step = max(1, days // 30) if len(users) > 2 else 1
        sampled_dates = dates[::step]
        if sampled_dates[-1] != dates[-1]:
            sampled_dates = sampled_dates.append(pd.DatetimeIndex([dates[-1]]))
        rows = [(ts, user) for ts in sampled_dates for user in users]
        raw_df = pd.DataFrame(rows, columns=["timestamp", "final_username"])

    counts = charts.aggregate_daily_counts(raw_df, "final_username", "message_count")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        path = charts.generate_plot(
            counts,
            users,
            "final_username",
            "period",
            "message_count",
            "Spamchart test",
            chart_type=chart_type,
        )

    assert not any("'M' is deprecated" in str(w.message) for w in caught)
    assert plt.get_fignums() == []
    if expect_file:
        assert path is not None
        assert Path(path).exists()
        assert Path(path).stat().st_size > 0
    else:
        assert path is None


@pytest.mark.parametrize(
    ("raw_title", "expected"),
    [
        pytest.param("Spamchart  (total):", "Spamchart (total)", id="double_space_and_colon"),
        pytest.param("Funmeter chart for Lechu (past 1 years):  ", "Funmeter chart for Lechu (past 1 years)", id="trailing_spaces"),
        pytest.param("Clean Title", "Clean Title", id="already_clean"),
    ],
)
def test_format_chart_title(raw_title, expected):
    assert chart_theme.format_chart_title(raw_title) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(0.0, "0", id="zero"),
        pytest.param(1e-12, "0", id="near_zero"),
        pytest.param(0.846, "0.85", id="small_ratio"),
        pytest.param(42.34, "42.3", id="medium_count"),
        pytest.param(1234.6, "1,235", id="large_count"),
    ],
)
def test_format_stat_value(value, expected):
    assert chart_theme.format_stat_value(value) == expected


@pytest.mark.parametrize(
    ("index", "label", "expected"),
    [
        pytest.param(0, "Others", chart_theme.OTHERS_COLOR, id="others_always_muted"),
        pytest.param(0, "Lechu", chart_theme.PALETTE[0], id="first_palette_color"),
        pytest.param(len(chart_theme.PALETTE) + 2, "Kuba", chart_theme.PALETTE[2], id="wraps_palette"),
    ],
)
def test_get_series_color(index, label, expected):
    assert chart_theme.get_series_color(index, label) == expected


def test_chart_theme_axis_legend_header_and_save(tmp_path):
    fig, ax = plt.subplots(figsize=(8, 4))
    dates = pd.date_range("2026-01-01", periods=5, freq="D")
    (line,) = ax.plot(dates, [1, 2, 3, 2, 1], label="alice")
    chart_theme.style_axis(ax, x_label="time", y_label="messages", use_date_axis=True, grid_axis="y")
    rows = chart_theme.place_top_legend(fig, [line], ["alice"], max_cols=4, has_subtitle=True)
    chart_theme.apply_figure_header(fig, "Spamchart  (total):", "Daily", legend_rows=rows)
    out_path = str(tmp_path / "theme_test.png")
    saved = chart_theme.save_figure(fig, out_path)
    plt.close(fig)

    assert rows == 1
    assert saved == out_path
    assert Path(saved).exists()
    assert Path(saved).stat().st_size > 0
    assert ax.get_facecolor() != (1.0, 1.0, 1.0, 1.0)


@pytest.mark.parametrize(
    ("named_args", "expected_view", "expected_top", "expected_all", "expected_explicit_top", "expect_err"),
    [
        pytest.param({}, ChartView.AUTO, charts.DEFAULT_TOP_N, False, False, False, id="defaults"),
        pytest.param({"view": "GRID", "top": 4, "all": None}, ChartView.GRID, 4, True, True, False, id="all_flags"),
        pytest.param({"view": "heatmap"}, ChartView.HEATMAP, charts.DEFAULT_TOP_N, False, False, False, id="heatmap"),
        pytest.param({"view": "bogus"}, None, None, None, None, True, id="invalid_view"),
    ],
)
def test_parse_chart_options(named_args, expected_view, expected_top, expected_all, expected_explicit_top, expect_err):
    options, error = charts.parse_chart_options(named_args)
    if expect_err:
        assert options is None
        assert "Invalid --view value" in error
    else:
        assert error == ""
        assert options is not None
        assert options.view == expected_view
        assert options.top_n == expected_top
        assert options.show_all is expected_all
        assert options.explicit_top is expected_explicit_top


@pytest.mark.parametrize(
    ("days_diff", "expected_freq", "expected_label"),
    [
        pytest.param(0, "D", "Daily", id="single_day"),
        pytest.param(60, "D", "Daily", id="boundary_60d"),
        pytest.param(61, "W", "Weekly avg", id="boundary_61d"),
        pytest.param(365, "W", "Weekly avg", id="boundary_365d"),
        pytest.param(366, "ME", "Monthly avg", id="boundary_366d"),
        pytest.param(1500, "ME", "Monthly avg", id="multi_year"),
    ],
)
def test_determine_bucket_freq(days_diff, expected_freq, expected_label):
    assert charts.determine_bucket_freq(days_diff) == (expected_freq, expected_label)


@pytest.mark.parametrize(
    ("metric_kind", "expect_zero_fill"),
    [
        pytest.param(MetricKind.COUNT, True, id="count_zero_fills_gaps"),
        pytest.param(MetricKind.RATIO, False, id="ratio_preserves_nan_gaps"),
    ],
)
def test_prepare_wide_time_series(metric_kind, expect_zero_fill):
    df = pd.DataFrame(
        {
            "period": pd.to_datetime(["2026-01-01", "2026-01-04", "2026-01-01"]),
            "final_username": ["alice", "alice", "inactive"],
            "val": [10.0, 20.0, 0.0 if metric_kind == MetricKind.COUNT else float("nan")],
        }
    ).set_index("period")

    wide = charts.prepare_wide_time_series(df, "final_username", "val", metric_kind)

    assert list(wide.columns) == ["alice"]
    if expect_zero_fill:
        assert len(wide) == 4
        assert wide.loc[pd.Timestamp("2026-01-02"), "alice"] == 0.0
    else:
        assert len(wide) == 2
        assert wide["alice"].isna().sum() == 0


@pytest.mark.parametrize("freq", ["D", "W", "ME"])
def test_resample_wide_series(freq):
    idx = pd.date_range("2025-01-01", periods=90, freq="D")
    wide = pd.DataFrame({"alice": range(90)}, index=idx, dtype=float)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        mean_df, min_df, max_df = charts.resample_wide_series(wide, freq, MetricKind.COUNT)

    assert not any("'M' is deprecated" in str(w.message) for w in caught)
    assert not mean_df.empty
    if freq == "D":
        assert min_df is None and max_df is None
    else:
        assert min_df is not None and max_df is not None
        assert (max_df["alice"] >= mean_df["alice"]).all()
        assert (mean_df["alice"] >= min_df["alice"]).all()


@pytest.mark.parametrize(
    ("metric_kind", "top_n", "show_all", "combine_others", "expected_cols"),
    [
        pytest.param(MetricKind.COUNT, 2, False, True, ["top1", "top2", "Others"], id="count_top2_others"),
        pytest.param(MetricKind.COUNT, 2, True, True, ["top1", "top2", "mid", "low"], id="count_show_all"),
        pytest.param(MetricKind.RATIO, 2, False, True, ["top1", "top2"], id="ratio_no_others"),
        pytest.param(MetricKind.COUNT, 2, False, False, ["top1", "top2"], id="count_no_others"),
    ],
)
def test_select_top_groups(metric_kind, top_n, show_all, combine_others, expected_cols):
    idx = pd.date_range("2026-01-01", periods=3, freq="D")
    wide = pd.DataFrame(
        {"low": [1.0, 1.0, 1.0], "top1": [10.0, 10.0, 10.0], "mid": [3.0, 3.0, 3.0], "top2": [7.0, 7.0, 7.0]},
        index=idx,
    )

    result = charts.select_top_groups(wide, top_n, show_all, metric_kind, combine_others=combine_others)
    assert list(result.columns) == expected_cols


@pytest.mark.parametrize(
    ("view", "metric_kind", "num_series", "show_all", "chart_type", "explicit_users", "expected"),
    [
        pytest.param(ChartView.AUTO, MetricKind.COUNT, 12, False, ChartType.MIXED, False, ChartView.STACKED, id="auto_count_stacked"),
        pytest.param(ChartView.AUTO, MetricKind.COUNT, 12, True, ChartType.MIXED, False, ChartView.GRID, id="auto_count_all_grid"),
        pytest.param(ChartView.AUTO, MetricKind.COUNT, 3, False, ChartType.MIXED, True, ChartView.LINE, id="explicit_users_count_line"),
        pytest.param(
            ChartView.STACKED, MetricKind.COUNT, 3, False, ChartType.MIXED, True, ChartView.STACKED, id="explicit_users_override_stacked"
        ),
        pytest.param(ChartView.AUTO, MetricKind.RATIO, 12, False, ChartType.MIXED, False, ChartView.GRID, id="auto_ratio_grid"),
        pytest.param(ChartView.AUTO, MetricKind.RATIO, 3, False, ChartType.MIXED, True, ChartView.LINE, id="explicit_users_ratio_few_line"),
        pytest.param(
            ChartView.AUTO, MetricKind.RATIO, 5, False, ChartType.MIXED, True, ChartView.GRID, id="explicit_users_ratio_many_grid"
        ),
        pytest.param(ChartView.STACKED, MetricKind.RATIO, 10, False, ChartType.MIXED, False, ChartView.GRID, id="ratio_rejects_stacked"),
        pytest.param(ChartView.HEATMAP, MetricKind.COUNT, 10, False, ChartType.MIXED, False, ChartView.HEATMAP, id="explicit_heatmap"),
        pytest.param(ChartView.AUTO, MetricKind.COUNT, 5, False, ChartType.LINE, False, ChartView.LINE, id="legacy_chart_type_line"),
    ],
)
def test_resolve_chart_view(view, metric_kind, num_series, show_all, chart_type, explicit_users, expected):
    assert (
        charts.resolve_chart_view(view, metric_kind, num_series, show_all, chart_type=chart_type, explicit_users=explicit_users) == expected
    )


@pytest.mark.parametrize(
    ("values", "metric_kind", "expect_clipped", "max_allowed"),
    [
        pytest.param(pd.Series([0.5, 0.7, 0.8] * 10), MetricKind.RATIO, False, None, id="normal_ratios"),
        pytest.param(pd.Series([0.5, 0.7, 0.8] * 10 + [12.0]), MetricKind.RATIO, True, None, id="extreme_ratio_spike"),
        pytest.param(pd.Series([0.5, 0.7, 0.8] * 19 + [2.5]), MetricKind.RATIO, True, None, id="moderate_p99_spike_clipped"),
        pytest.param(
            pd.Series([0.4, 0.5, 0.7, 0.9] * 23 + [0.6, 0.8, 3.5, 4.0, 4.5, 5.0, 5.5, 6.0]),
            MetricKind.RATIO,
            True,
            2.2,
            id="skewed_spike_weeks_iqr_capped",
        ),
        pytest.param(pd.Series([10.0, 20.0, 200.0] * 10), MetricKind.COUNT, False, None, id="counts_never_clipped"),
    ],
)
def test_compute_outlier_safe_ylim(values, metric_kind, expect_clipped, max_allowed):
    ymin, ymax = charts.compute_outlier_safe_ylim(values, metric_kind)
    assert ymin == 0.0
    if expect_clipped:
        assert ymax < float(values.max())
    else:
        assert ymax >= float(values.max())
    if max_allowed is not None:
        assert ymax < max_allowed


@pytest.mark.parametrize(
    ("value", "reference", "expected"),
    [
        pytest.param(1.5, 1.0, "+50%", id="positive"),
        pytest.param(0.5, 1.0, "-50%", id="negative"),
        pytest.param(1.0, 1.0, "0%", id="zero"),
        pytest.param(1.0, 0.0, None, id="non_positive_ref"),
    ],
)
def test_format_pct_delta(value, reference, expected):
    assert charts._format_pct_delta(value, reference) == expected


@pytest.mark.parametrize(
    ("values", "ymax", "expect_artists"),
    [
        pytest.param([0.5, 1.0, 1.8], 2.0, False, id="no_clipped_points"),
        pytest.param([0.5, 3.5, 4.2, 5.1], 2.0, True, id="clipped_spikes_marked_and_capped"),
    ],
)
def test_plot_clipped_peaks(values, ymax, expect_artists):
    fig, ax = plt.subplots()
    try:
        series = pd.Series(values, index=pd.date_range("2026-01-01", periods=len(values), freq="D"))
        charts._plot_clipped_peaks(ax, series, ymax=ymax, color="#58A6FF", max_annotations=2)
        if expect_artists:
            assert len(ax.lines) == 1
            assert len(ax.texts) == 2
        else:
            assert len(ax.lines) == 0
            assert len(ax.texts) == 0
    finally:
        plt.close(fig)


def test_plot_clipped_peaks_avoids_adjacent_label_overlap():
    fig, ax = plt.subplots()
    try:
        idx = pd.date_range("2026-01-01", periods=30, freq="D")
        values = [0.5] * 30
        values[27] = 4.2
        values[28] = 5.1
        series = pd.Series(values, index=idx)
        charts._plot_clipped_peaks(ax, series, ymax=2.0, color="#3FB950", max_annotations=2)
        assert len(ax.lines) == 1
        assert len(ax.texts) == 1
        assert ax.texts[0].get_text() == "5.10"
    finally:
        plt.close(fig)


def test_weighted_ratio_helpers():
    dates = pd.to_datetime(["2025-01-05", "2025-01-10", "2025-02-05"])
    df = pd.DataFrame(
        [
            {"period": dates[0], "final_username": "alice", "message_count": 1, "reaction_count": 5, "ratio": 5.0},
            {"period": dates[1], "final_username": "alice", "message_count": 9, "reaction_count": 0, "ratio": 0.0},
            {"period": dates[0], "final_username": "bob", "message_count": 10, "reaction_count": 20, "ratio": 2.0},
            {"period": dates[2], "final_username": "alice", "message_count": 5, "reaction_count": 10, "ratio": 2.0},
        ]
    )
    pre = charts.preprocess_df_for_ploting(df, "final_username", ["alice", "bob"], "period")
    wide = charts.prepare_wide_time_series(pre, "final_username", "ratio", MetricKind.RATIO)
    num_wide = charts.prepare_wide_sum(pre, "final_username", "reaction_count", wide.index, wide.columns)
    den_wide = charts.prepare_wide_sum(pre, "final_username", "message_count", wide.index, wide.columns)

    monthly = charts.resample_weighted_ratio(num_wide, den_wide, "ME")
    assert monthly.loc[pd.Timestamp("2025-01-31"), "alice"] == pytest.approx(0.5)
    assert monthly.loc[pd.Timestamp("2025-02-28"), "alice"] == pytest.approx(2.0)

    avgs = charts.compute_group_averages(wide, MetricKind.RATIO, num_wide, den_wide)
    assert avgs["alice"] == pytest.approx(15 / 15)
    assert avgs["bob"] == pytest.approx(2.0)

    chat_avg, overall_avg = charts.compute_chat_avg_series(monthly, num_wide, den_wide, "ME")
    assert chat_avg.loc[pd.Timestamp("2025-01-31")] == pytest.approx(25 / 20)
    assert overall_avg == pytest.approx(35 / 25)


def test_generate_small_multiples_ratio_visuals(tmp_path, monkeypatch):
    monkeypatch.setattr(charts, "TEMP_DIR", str(tmp_path))
    plt.close("all")

    dates = pd.date_range("2025-01-01", periods=20, freq="D")
    rows = []
    for ts in dates:
        rows.append((ts.to_period("D"), "alice", 10, 20, 2.0))
        rows.append((ts.to_period("D"), "bob", 10, 5, 0.5))
        rows.append((ts.to_period("D"), "carol", 10, 10, 1.0))
        rows.append((ts.to_period("D"), "dave", 10, 12, 1.2))
    df = pd.DataFrame(rows, columns=["period", "final_username", "message_count", "reaction_count", "ratio"])

    pre = charts.preprocess_df_for_ploting(df, "final_username", ["alice", "bob", "carol", "dave"], "period")
    wide = charts.prepare_wide_time_series(pre, "final_username", "ratio", MetricKind.RATIO)
    num_wide = charts.prepare_wide_sum(pre, "final_username", "reaction_count", wide.index, wide.columns)
    den_wide = charts.prepare_wide_sum(pre, "final_username", "message_count", wide.index, wide.columns)

    fig = charts.generate_small_multiples_plot(
        wide,
        "D",
        "Daily",
        "Funmeter chart",
        "time",
        "funratio",
        MetricKind.RATIO,
        top_n=6,
        show_all=False,
        explicit_top=False,
        num_wide=num_wide,
        den_wide=den_wide,
        filter_note="≥ 10 msgs",
    )
    try:
        axes = [ax for ax in fig.get_axes() if ax.get_visible()]
        bar_ax, panel_axes = axes[0], axes[1:]
        assert len(bar_ax.patches) == 4
        assert len(bar_ax.lines) == 1
        assert len(panel_axes) == 4
        assert panel_axes[0].get_title(loc="left") == "alice · 2.00"
        assert panel_axes[0].get_title(loc="right") == "+70%"
        assert panel_axes[-1].get_title(loc="left") == "bob · 0.50"
        assert panel_axes[-1].get_title(loc="right") == "-57%"
        assert len(panel_axes[0].collections) == 1
        for idx, patch in enumerate(bar_ax.patches):
            assert patch.get_facecolor()[:3] == pytest.approx(plt.matplotlib.colors.to_rgb(chart_theme.get_series_color(idx)))
        subtitle_texts = [t.get_text() for t in fig.texts]
        assert any("≥ 10 msgs" in txt and "green/red" not in txt for txt in subtitle_texts)
    finally:
        plt.close(fig)


@pytest.mark.parametrize(
    ("days", "users", "metric_kind", "view", "show_all", "top_n", "explicit_top"),
    [
        pytest.param(30, ["alice"], MetricKind.COUNT, ChartView.AUTO, False, 6, False, id="single_count_short"),
        pytest.param(30, ["alice"], MetricKind.RATIO, ChartView.AUTO, False, 6, False, id="single_ratio_short"),
        pytest.param(420, ["alice"], MetricKind.COUNT, ChartView.AUTO, False, 6, False, id="single_count_long_minmax"),
        pytest.param(420, ["alice"], MetricKind.RATIO, ChartView.AUTO, False, 6, False, id="single_ratio_long_minmax"),
        pytest.param(
            30, [f"user_{i}" for i in range(10)], MetricKind.COUNT, ChartView.AUTO, False, 6, False, id="multi_count_stacked_bars"
        ),
        pytest.param(
            450, [f"user_{i}" for i in range(10)], MetricKind.COUNT, ChartView.AUTO, False, 6, False, id="multi_count_stacked_area"
        ),
        pytest.param(450, [f"user_{i}" for i in range(10)], MetricKind.COUNT, ChartView.AUTO, True, 6, False, id="multi_count_all_grid"),
        pytest.param(450, [f"user_{i}" for i in range(10)], MetricKind.RATIO, ChartView.AUTO, False, 6, False, id="multi_ratio_grid"),
        pytest.param(450, [f"user_{i}" for i in range(14)], MetricKind.RATIO, ChartView.LINE, False, 4, True, id="multi_ratio_line_top4"),
        pytest.param(450, [f"user_{i}" for i in range(10)], MetricKind.COUNT, ChartView.HEATMAP, False, 6, False, id="multi_count_heatmap"),
        pytest.param(450, [f"user_{i}" for i in range(10)], MetricKind.RATIO, ChartView.HEATMAP, False, 6, False, id="multi_ratio_heatmap"),
    ],
)
def test_generate_plot_views_and_ratios(tmp_path, monkeypatch, days, users, metric_kind, view, show_all, top_n, explicit_top):
    monkeypatch.setattr(charts, "TEMP_DIR", str(tmp_path))
    plt.close("all")

    dates = pd.date_range("2025-01-01", periods=days, freq="D")
    sampled = dates[:: max(1, days // 45)]
    rows = []
    for u_idx, user in enumerate(users):
        if u_idx == len(users) - 1 and len(users) > 2:
            # Isolated single active day to verify sparse-user marker handling
            rows.append((sampled[0].to_period("D"), user, 5.0 if metric_kind == MetricKind.RATIO else 4))
            continue
        for d_idx, ts in enumerate(sampled):
            val = float((u_idx + 1) * (1 + (d_idx % 5)))
            if metric_kind == MetricKind.RATIO and d_idx == 2 and u_idx == 0:
                val = 15.0  # Extreme outlier spike
            rows.append((ts.to_period("D"), user, val))

    df = pd.DataFrame(rows, columns=["period", "final_username", "val"])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        path = charts.generate_plot(
            df,
            users,
            "final_username",
            "period",
            "val",
            "Test  Chart:",
            x_label="time",
            y_label="value",
            metric_kind=metric_kind,
            view=view,
            top_n=top_n,
            show_all=show_all,
            explicit_top=explicit_top,
        )

    assert not any("'M' is deprecated" in str(w.message) for w in caught)
    assert plt.get_fignums() == []
    assert path is not None
    assert path.endswith(".png")
    assert Path(path).exists()
    assert Path(path).stat().st_size > 0


@pytest.mark.parametrize(
    ("items", "ncols", "expected"),
    [
        pytest.param(["a"], 4, ["a"], id="single_item"),
        pytest.param(["a", "b", "c", "d"], 4, ["a", "b", "c", "d"], id="one_full_row"),
        pytest.param(["a", "b", "c", "d", "e"], 4, ["a", "e", "b", "c", "d"], id="five_items_four_cols"),
        pytest.param(["a", "b", "c", "d", "e", "f", "g"], 4, ["a", "e", "b", "f", "c", "g", "d"], id="seven_items_four_cols"),
        pytest.param(["a", "b", "c", "d", "e", "f", "g", "h"], 4, ["a", "e", "b", "f", "c", "g", "d", "h"], id="eight_items_four_cols"),
    ],
)
def test_reorder_legend_row_major(items, ncols, expected):
    assert chart_theme._reorder_legend_row_major(items, ncols) == expected


@pytest.mark.parametrize(
    ("periods", "values", "expected_len", "expect_smoothed"),
    [
        pytest.param(2, [[1.0, 5.0]], 2, False, id="too_few_points_passthrough"),
        pytest.param(4, [[0.0, 10.0, 0.0, 8.0], [2.0, 0.0, 6.0, 1.0]], 25, True, id="pchip_clamped_nonnegative"),
    ],
)
def test_smooth_stacked_curves(periods, values, expected_len, expect_smoothed):
    index = pd.date_range("2026-01-01", periods=periods, freq="7D")
    ys = [np.array(v, dtype=float) for v in values]

    out_index, out_ys = charts._smooth_stacked_curves(index, ys, points_per_step=8)

    assert len(out_index) == expected_len
    assert len(out_ys) == len(ys)
    for out_y in out_ys:
        assert len(out_y) == expected_len
        assert np.all(out_y >= 0.0)
    if expect_smoothed:
        assert out_index[0] == index[0]
        assert out_index[-1] == index[-1]
        assert out_ys[0][0] == pytest.approx(values[0][0])
        assert out_ys[0][-1] == pytest.approx(values[0][-1])


def test_smooth_stacked_curves_non_increasing_fallback():
    index = pd.DatetimeIndex(["2026-01-03", "2026-01-01", "2026-01-05"])
    ys = [np.array([1.0, 2.0, 3.0])]

    out_index, out_ys = charts._smooth_stacked_curves(index, ys)

    assert len(out_index) == 3
    assert np.array_equal(out_ys[0], ys[0])


@pytest.mark.parametrize(
    ("view", "user_count"),
    [
        pytest.param(ChartView.AUTO, 2, id="explicit_2_users_auto_line"),
        pytest.param(ChartView.STACKED, 8, id="explicit_8_users_stacked_no_others"),
        pytest.param(ChartView.GRID, 8, id="explicit_8_users_grid"),
        pytest.param(ChartView.HEATMAP, 8, id="explicit_8_users_heatmap"),
    ],
)
def test_generate_plot_explicit_users_shows_all_selected(tmp_path, monkeypatch, view, user_count):
    monkeypatch.setattr(charts, "TEMP_DIR", str(tmp_path))
    plt.close("all")

    users = [f"user_{i}" for i in range(user_count)]
    dates = pd.date_range("2025-01-01", periods=120, freq="4D")
    rows = [(ts.to_period("D"), user, i + 1) for ts in dates for i, user in enumerate(users)]
    df = pd.DataFrame(rows, columns=["period", "final_username", "val"])

    path = charts.generate_plot(
        df,
        users,
        "final_username",
        "period",
        "val",
        "Spamchart for selected:",
        y_label="messages daily",
        metric_kind=MetricKind.COUNT,
        view=view,
        top_n=3,
        explicit_users=True,
    )

    assert path is not None
    assert Path(path).exists()
    assert Path(path).stat().st_size > 0
    assert plt.get_fignums() == []


@pytest.mark.parametrize(
    ("label", "max_chars", "expected"),
    [
        pytest.param("Ozjasz, Boczek, Bartosiak", 25, "Ozjasz, Boczek, Bartosiak", id="exact_full_length"),
        pytest.param("Ozjasz, Boczek, Bartosiak", 12, "Ozjasz", id="mid_word_backs_up_and_strips_comma"),
        pytest.param("Króliki i koty i pieski", 15, "Króliki i koty", id="exact_word_boundary_at_space"),
        pytest.param("Alpha - Beta Gamma", 10, "Alpha", id="strips_trailing_dash_separator"),
        pytest.param("SuperLongSingleWordWithoutSpaces", 12, "SuperLongSin", id="single_word_falls_back_to_char_cut"),
        pytest.param("   Leading", 4, "   L", id="whitespace_only_before_word_keeps_prefix"),
    ],
)
def test_trim_prefix_to_word_boundary(label, max_chars, expected):
    assert chart_theme._trim_prefix_to_word_boundary(label, max_chars) == expected


@pytest.mark.parametrize(
    ("label", "suffix", "max_width_px", "expect_truncated", "expect_suffix_preserved"),
    [
        pytest.param("General", " · avg 44.8/d", 360.0, False, True, id="short_unchanged"),
        pytest.param(
            "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk",
            " · avg 22.5/d",
            320.0,
            True,
            True,
            id="multi_word_truncated_with_suffix",
        ),
        pytest.param(
            "SingleSuperLongUnbrokenTopicIdentifierName1234567890",
            " (10.0/d)",
            220.0,
            True,
            True,
            id="single_word_fallback_keeps_suffix",
        ),
        pytest.param("Very long topic name", " · avg 9999.9/d", 65.0, True, False, id="tight_width_falls_back_to_full_string"),
        pytest.param("General", " · avg 44.8/d", 0.0, True, False, id="zero_width_returns_empty"),
    ],
)
def test_fit_text_artist_to_width(label, suffix, max_width_px, expect_truncated, expect_suffix_preserved):
    fig, _ = plt.subplots(figsize=(6, 3))
    try:
        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        artist = fig.text(0.1, 0.5, "", fontsize=9.5, fontweight="bold")
        result = chart_theme.fit_text_artist_to_width(artist, label, suffix, max_width_px, renderer)

        if max_width_px <= 0:
            assert result == ""
            assert artist.get_text() == ""
            return

        assert artist.get_text() == result
        assert artist.get_window_extent(renderer=renderer).width <= max_width_px + 1.0
        if expect_truncated:
            assert result.endswith(suffix) if expect_suffix_preserved else result.endswith("…")
            assert "…" in result
            if expect_suffix_preserved and " " in label:
                prefix_before_ellipsis = result[: result.index("…")]
                if prefix_before_ellipsis:
                    next_char = label[len(prefix_before_ellipsis)]
                    assert next_char.isspace() or next_char in ",;:-"
        else:
            assert result == f"{label}{suffix}"
    finally:
        plt.close(fig)


@pytest.mark.parametrize(
    ("items", "expected_rows", "expected_truncated_indices"),
    [
        pytest.param(
            [("alice", " (10.0/d)"), ("bob", " (8.00/d)"), ("carol", " (5.00/d)"), ("dave", " (2.00/d)")],
            1,
            set(),
            id="short_labels_stay_4_cols_untouched",
        ),
        pytest.param(
            [
                ("General", " (54.3/d)"),
                ("Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk", " (52.0/d)"),
                ("Mieszkalnictwo i wykończeniówka", " (9.77/d)"),
                ("Nintendo i inne (chujowe) gry", " (8.00/d)"),
                ("Trumpy, Rachonie, Tuski, telewizje Republika", " (7.52/d)"),
                ("Absolute cinema", " (5.90/d)"),
                ("Others", " (25.1/d)"),
            ],
            3,
            {1, 4},
            id="mixed_polish_topics_trim_only_longest",
        ),
    ],
)
def test_place_top_legend_adaptive_truncation(items, expected_rows, expected_truncated_indices):
    fig, ax = plt.subplots(figsize=(11, 5.8))
    try:
        handles = [plt.Line2D([0], [0]) for _ in items]
        suffixes = [suf for _, suf in items]
        labels = [f"{name}{suf}" for name, suf in items]

        rows = chart_theme.place_top_legend(
            fig,
            handles,
            labels,
            max_cols=4,
            has_subtitle=True,
            left=0.08,
            right=0.97,
            label_suffixes=suffixes,
        )
        assert rows == expected_rows
        assert fig.texts == []

        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        avail_right_px = 0.97 * fig.get_figwidth() * fig.dpi
        legend_bbox = fig.legends[0].get_window_extent(renderer=renderer)
        assert legend_bbox.x1 <= avail_right_px + 2.0

        rendered_texts = [t.get_text() for t in fig.legends[0].get_texts()]
        for idx, (name, suf) in enumerate(items):
            expected_full = f"{name}{suf}"
            if idx in expected_truncated_indices:
                match = [txt for txt in rendered_texts if txt.endswith(suf) and "…" in txt]
                assert len(match) == 1
                assert len(match[0]) < len(expected_full)
            else:
                assert expected_full in rendered_texts
    finally:
        plt.close(fig)


@pytest.mark.parametrize(
    ("labels", "suffixes"),
    [
        pytest.param(
            ["General", "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk"],
            None,
            id="plain_labels",
        ),
        pytest.param(
            ["General", "Nieruchomości / Budownictwo i wykończeniówka długi opis"],
            [" (54.3/d)", " (16.3/d)"],
            id="labels_with_stat_suffixes",
        ),
    ],
)
def test_constrain_yaxis_labels_persists_through_save(tmp_path, labels, suffixes):
    fig, ax = plt.subplots(figsize=(11.5, 4.5))
    try:
        ax.barh(range(len(labels)), [10.0] * len(labels))
        ax.set_yticks(range(len(labels)))
        initial = [f"{lbl}{suffixes[i]}" if suffixes else lbl for i, lbl in enumerate(labels)]
        ax.set_yticklabels(initial, fontsize=9)
        fig.subplots_adjust(left=0.19, right=0.92)

        fitted = chart_theme.constrain_yaxis_labels(fig, ax, labels, suffixes=suffixes, fontsize=9)
        assert fig.texts == []
        assert len(fitted) == len(labels)

        saved = chart_theme.save_figure(fig, str(tmp_path / "yaxis_fit.png"))
        assert Path(saved).exists()

        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        tick_texts = [t.get_text() for t in ax.get_yticklabels()]
        assert tick_texts == fitted
        for tick in ax.get_yticklabels():
            assert tick.get_window_extent(renderer=renderer).x0 >= 0.0
        if suffixes:
            for tick_txt, suf in zip(tick_texts, suffixes, strict=True):
                assert tick_txt.endswith(suf)
    finally:
        plt.close(fig)


@pytest.mark.parametrize(
    ("metric_kind", "group_names"),
    [
        pytest.param(
            MetricKind.COUNT,
            ["General"],
            id="count_1_col",
        ),
        pytest.param(
            MetricKind.COUNT,
            [
                "General",
                "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk i pozostali",
                "Nieruchomości / Budownictwo i wykończeniówka bardzo długi temat",
                "Króliki i koty i pieski i ptaki i inne zwierzaki domowe",
            ],
            id="count_2_col",
        ),
        pytest.param(
            MetricKind.COUNT,
            [
                "General",
                "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk i pozostali",
                "Nieruchomości / Budownictwo i wykończeniówka bardzo długi temat",
                "Robota",
                "Nintendo i inne (chujowe) gry",
                "Smrodzimy",
                "Jedzeniowa",
                "Pedalarze",
                "Nosal promocja!",
                "Króliki i koty i pieski i ptaki i inne zwierzaki domowe",
                "Absolute cinema",
            ],
            id="count_3_col",
        ),
        pytest.param(
            MetricKind.RATIO,
            [
                "General",
                "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk i pozostali",
                "Nieruchomości / Budownictwo i wykończeniówka bardzo długi temat",
                "Króliki i koty i pieski i ptaki i inne zwierzaki domowe",
            ],
            id="ratio_2_col_with_ranking_strip",
        ),
        pytest.param(
            MetricKind.RATIO,
            [f"Bardzo długi temat numer {i} z wieloma słowami do ucięcia" for i in range(11)],
            id="ratio_3_col_with_ranking_strip",
        ),
    ],
)
def test_generate_small_multiples_constrains_long_titles(tmp_path, metric_kind, group_names):
    dates = pd.date_range("2025-01-01", periods=30, freq="D")
    rows = []
    for ts in dates:
        for idx, name in enumerate(group_names):
            msg_cnt = 10 + idx * 3
            react_cnt = (idx + 1) * 5
            val = float(react_cnt) / float(msg_cnt) if metric_kind == MetricKind.RATIO else float(msg_cnt)
            rows.append((ts.to_period("D"), name, msg_cnt, react_cnt, val))

    df = pd.DataFrame(rows, columns=["period", "topic_name", "message_count", "reaction_count", "val"])
    pre = charts.preprocess_df_for_ploting(df, "topic_name", group_names, "period")
    wide = charts.prepare_wide_time_series(pre, "topic_name", "val", metric_kind)
    num_wide = (
        charts.prepare_wide_sum(pre, "topic_name", "reaction_count", wide.index, wide.columns) if metric_kind == MetricKind.RATIO else None
    )
    den_wide = (
        charts.prepare_wide_sum(pre, "topic_name", "message_count", wide.index, wide.columns) if metric_kind == MetricKind.RATIO else None
    )

    fig = charts.generate_small_multiples_plot(
        wide,
        "D",
        "Daily",
        "Topic chart",
        "time",
        "funratio" if metric_kind == MetricKind.RATIO else "messages daily",
        metric_kind,
        top_n=12,
        show_all=False,
        explicit_top=False,
        num_wide=num_wide,
        den_wide=den_wide,
    )
    try:
        saved = chart_theme.save_figure(fig, str(tmp_path / "grid.png"))
        assert Path(saved).exists()

        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        visible_axes = [ax for ax in fig.get_axes() if ax.get_visible()]

        if metric_kind == MetricKind.RATIO and len(group_names) > 1:
            bar_ax, panel_axes = visible_axes[0], visible_axes[1:]
            for tick in bar_ax.get_yticklabels():
                assert tick.get_window_extent(renderer=renderer).x0 >= 0.0
        else:
            panel_axes = visible_axes

        for ax in panel_axes:
            ax_bbox = ax.get_window_extent(renderer=renderer)
            left_title = ax._left_title
            left_bbox = left_title.get_window_extent(renderer=renderer)
            assert left_bbox.x1 <= ax_bbox.x1 + 1.0

            left_txt = left_title.get_text()
            if metric_kind == MetricKind.COUNT:
                assert "/d" in left_txt
            right_txt = ax.get_title(loc="right")
            if right_txt:
                right_bbox = ax._right_title.get_window_extent(renderer=renderer)
                assert left_bbox.x1 < right_bbox.x0

        if "General" in group_names:
            assert any(ax.get_title(loc="left").startswith("General ·") for ax in panel_axes)
    finally:
        plt.close(fig)


@pytest.mark.parametrize(
    ("view", "metric_kind"),
    [
        pytest.param(ChartView.STACKED, MetricKind.COUNT, id="stacked_legend"),
        pytest.param(ChartView.LINE, MetricKind.COUNT, id="line_legend"),
        pytest.param(ChartView.HEATMAP, MetricKind.COUNT, id="heatmap_yaxis"),
    ],
)
def test_other_charts_constrain_long_labels(tmp_path, view, metric_kind):
    topics = [
        "General",
        "Ozjasz, Boczek, Bartosiak, Wałęsa, Ferdek, Paździoch, Tusk",
        "Mieszkalnictwo i wykończeniówka",
        "Nintendo i inne (chujowe) gry",
        "Trumpy, Rachonie, Tuski, telewizje Republika",
        "Absolute cinema",
        "Bardzo długi temat dodatkowy z mnóstwem słów do przycięcia",
    ]
    dates = pd.date_range("2025-01-01", periods=20, freq="D")
    rows = [(ts.to_period("D"), topic, (len(topics) - idx) * 5) for ts in dates for idx, topic in enumerate(topics)]
    df = pd.DataFrame(rows, columns=["period", "topic_name", "val"])
    pre = charts.preprocess_df_for_ploting(df, "topic_name", topics, "period")
    wide = charts.prepare_wide_time_series(pre, "topic_name", "val", metric_kind)

    if view == ChartView.STACKED:
        fig = charts.generate_stacked_plot(wide, "D", "Daily", "Topic spamchart", "time", "messages daily", top_n=6, show_all=False)
    elif view == ChartView.LINE:
        fig = charts.generate_line_plot(
            wide, "D", "Daily", "Topic spamchart", "time", "messages daily", metric_kind, top_n=6, show_all=False
        )
    else:
        fig = charts.generate_heatmap_plot(
            wide, "D", "Daily", "Topic spamchart", "time", "messages daily", metric_kind, top_n=6, show_all=False, explicit_top=False
        )

    try:
        saved = chart_theme.save_figure(fig, str(tmp_path / f"{view.value}.png"))
        assert Path(saved).exists()

        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        if view in (ChartView.STACKED, ChartView.LINE):
            assert len(fig.legends) == 1
            legend_bbox = fig.legends[0].get_window_extent(renderer=renderer)
            assert legend_bbox.x1 <= 0.97 * fig.get_figwidth() * fig.dpi + 2.0
            texts = [t.get_text() for t in fig.legends[0].get_texts()]
            assert all("/d)" in txt for txt in texts)
            assert any(txt.startswith("General (") for txt in texts)
        else:
            ax = fig.get_axes()[0]
            for tick in ax.get_yticklabels():
                assert tick.get_window_extent(renderer=renderer).x0 >= 0.0
                assert "/d)" in tick.get_text()
    finally:
        plt.close(fig)
