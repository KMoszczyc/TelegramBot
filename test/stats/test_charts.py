import warnings
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.config.enums import ChartType
from src.stats import charts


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
