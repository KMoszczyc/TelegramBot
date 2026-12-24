import json
import os
import re
from datetime import datetime
from fractions import Fraction
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from src.config.constants import BETSTATS_CALLBACK_PREFIX, TIMEZONE
from src.config.enums import CreditActionType, PeriodFilterMode
from src.models.data import bet_stats
from src.models.data.command_args import CommandArgs
from src.stats import charts

TZ = ZoneInfo(TIMEZONE)


def _make_ch_row(
    row_id: int,
    timestamp: str,
    user_id: int,
    credit_change: int,
    bet_type: str | None,
    success: bool | int,
    metadata: dict | str | None = None,
    action_type: str = CreditActionType.BET.value,
) -> dict:
    meta_val = json.dumps(metadata) if isinstance(metadata, dict) else metadata
    return {
        "id": row_id,
        "timestamp": timestamp,
        "user_id": user_id,
        "target_user_id": None,
        "credit_change": credit_change,
        "action_type": action_type,
        "bet_type": bet_type,
        "success": success,
        "metadata": meta_val,
    }


def _make_cmd_row(timestamp: str, user_id: int, command_name: str, args: list[str] | None) -> dict:
    params = json.dumps({"args": args}) if args is not None else None
    return {
        "timestamp": timestamp,
        "user_id": user_id,
        "command_name": command_name,
        "params": params,
        "thread_id": None,
    }


@pytest.mark.parametrize(
    ("bet_type", "expected_prob", "expected_mult"),
    [
        pytest.param("red", Fraction(18, 37), 1, id="red"),
        pytest.param("black", Fraction(18, 37), 1, id="black"),
        pytest.param("green", Fraction(1, 37), 35, id="green"),
        pytest.param("odd", Fraction(18, 37), 1, id="odd"),
        pytest.param("even", Fraction(18, 37), 1, id="even"),
        pytest.param("high", Fraction(18, 37), 1, id="high"),
        pytest.param("low", Fraction(18, 37), 1, id="low"),
        pytest.param("single_number", Fraction(1, 37), 35, id="single_number"),
        pytest.param("RED", Fraction(18, 37), 1, id="uppercase_red"),
        pytest.param("unknown", Fraction(0, 1), 1, id="unknown"),
    ],
)
def test_pure_wheel_odds(bet_type, expected_prob, expected_mult):
    assert bet_stats.get_pure_wheel_win_prob(bet_type) == expected_prob
    assert bet_stats.get_pure_wheel_payout_multiplier(bet_type) == expected_mult


@pytest.mark.parametrize(
    ("bet_type", "bet_size", "expected"),
    [
        pytest.param("red", 37, Fraction(-1, 1), id="red_37"),
        pytest.param("green", 37, Fraction(-1, 1), id="green_37"),
        pytest.param("high", 100, Fraction(-100, 37), id="high_100"),
        pytest.param("red", 37 * 10**60, Fraction(-(10**60), 1), id="huge_int"),
    ],
)
def test_compute_pure_expected_profit(bet_type, bet_size, expected):
    assert bet_stats.compute_pure_expected_profit(bet_type, bet_size) == expected


@pytest.mark.parametrize(
    ("raw_meta", "expected"),
    [
        pytest.param(None, {}, id="none"),
        pytest.param("", {}, id="empty_str"),
        pytest.param("not-json", {}, id="bad_json"),
        pytest.param("[1, 2]", {}, id="json_list"),
        pytest.param('{"bet_size": 10}', {"bet_size": 10}, id="valid_json"),
        pytest.param({"all_in": True}, {"all_in": True}, id="dict_passthrough"),
        pytest.param(float("nan"), {}, id="nan"),
    ],
)
def test_parse_bet_metadata(raw_meta, expected):
    assert bet_stats.parse_bet_metadata(raw_meta) == expected


@pytest.mark.parametrize(
    ("bet_type", "base_change", "won", "meta", "expected"),
    [
        pytest.param("red", 50, True, {"bet_size": 50}, 50, id="explicit_metadata"),
        pytest.param("red", 200, True, {}, 200, id="legacy_red_win"),
        pytest.param("red", -200, False, {}, 200, id="legacy_red_loss"),
        pytest.param("green", 3500, True, {}, 100, id="legacy_green_win_div_35"),
        pytest.param("green", -100, False, {}, 100, id="legacy_green_loss"),
        pytest.param("single_number", 700, True, {}, 20, id="legacy_single_win_div_35"),
    ],
)
def test_derive_bet_size(bet_type, base_change, won, meta, expected):
    assert bet_stats.derive_bet_size(bet_type, base_change, won, meta) == expected


@pytest.mark.parametrize(
    ("params_raw", "expected"),
    [
        pytest.param('{"args": ["red", "all"]}', "red", id="type_then_all"),
        pytest.param('{"args": ["all", "BLACK"]}', "black", id="all_then_type_upper"),
        pytest.param('{"args": ["--flag", "all", "green"]}', "green", id="ignores_flag"),
        pytest.param('{"args": ["red", "100"]}', None, id="numeric_bet"),
        pytest.param('{"args": ["all", "invalid"]}', None, id="invalid_bet_type"),
        pytest.param('{"args": ["all"]}', None, id="too_short"),
        pytest.param(None, None, id="none"),
        pytest.param("bad json", None, id="bad_json"),
    ],
)
def test_parse_bet_command_all_in(params_raw, expected):
    assert bet_stats.parse_bet_command_all_in(params_raw) == expected


def test_normalize_merges_legacy_null_critical_rows_and_keeps_base_outcome():
    ch_df = pd.DataFrame(
        [
            _make_ch_row(1, "2026-01-05T00:30:43.087374+01:00", 101, -5, "red", 0),
            _make_ch_row(2, "2026-01-05T00:30:43.092885+01:00", 101, 25, None, 0),
            _make_ch_row(3, "2026-01-05T01:33:49.204220+01:00", 101, 5, "red", 1),
            _make_ch_row(4, "2026-01-05T01:33:49.210220+01:00", 101, -10, None, 0),
            _make_ch_row(5, "2026-01-05T02:00:00.000000+01:00", 101, 99, None, 0),
            _make_ch_row(
                6,
                "2026-12-24T12:00:00+01:00",
                102,
                140,
                "green",
                1,
                metadata={
                    "bet_size": 2,
                    "all_in": True,
                    "rolled_number": 0,
                    "rolled_result": "green",
                    "event": "critical_success",
                    "base_change": 70,
                    "critical_change": 70,
                },
            ),
            _make_ch_row(7, "2026-12-24T12:05:00+01:00", 102, 50, None, 1, action_type=CreditActionType.GIFT.value),
        ]
    )

    norm = bet_stats.normalize_bet_history(ch_df)
    assert len(norm) == 3
    assert norm["bet_type"].isna().sum() == 0

    first = norm.iloc[0]
    assert first["bet_type"] == "red"
    assert first["bet_size"] == 5
    assert first["won"] is False or bool(first["won"]) is False
    assert first["base_change"] == -5
    assert first["critical_change"] == 25
    assert first["profit"] == 20
    assert bool(first["has_critical"]) is True

    second = norm.iloc[1]
    assert bool(second["won"]) is True
    assert second["bet_size"] == 5
    assert second["critical_change"] == -10
    assert second["profit"] == -5

    third = norm.iloc[2]
    assert third["bet_type"] == "green"
    assert third["bet_size"] == 2
    assert third["profit"] == 140
    assert third["rolled_number"] == 0
    assert bool(third["all_in"]) is True


def test_match_historical_all_ins_exact_and_shifted_offsets():
    ch_df = pd.DataFrame(
        [
            _make_ch_row(1, "2026-01-05T10:00:05+01:00", 101, -50, "red", 0),
            _make_ch_row(2, "2026-01-05T12:00:05+01:00", 101, 100, "black", 1),
            _make_ch_row(3, "2026-01-05T14:00:05+01:00", 101, -10, "odd", 0),
        ]
    )
    cmds_df = pd.DataFrame(
        [
            _make_cmd_row("2026-01-05T10:00:00+01:00", 101, "bet", ["red", "all"]),
            _make_cmd_row("2026-01-05T11:00:00+01:00", 101, "bet", ["all", "black"]),
            _make_cmd_row("2026-01-05T13:55:00+01:00", 101, "bet", ["odd", "all"]),
        ]
    )

    norm = bet_stats.normalize_bet_history(ch_df, cmds_df)
    assert norm["all_in"].tolist() == [True, True, False]


def test_build_report_preserves_legacy_pairing_across_time_filter():
    ch_df = pd.DataFrame(
        [
            _make_ch_row(1, "2026-01-04T23:59:58+01:00", 101, -10, "red", 0),
            _make_ch_row(2, "2026-01-05T00:00:01+01:00", 101, 30, None, 0),
            _make_ch_row(3, "2026-01-05T10:00:00+01:00", 102, 20, "high", 1),
        ]
    )
    norm = bet_stats.normalize_bet_history(ch_df)
    args = CommandArgs(
        period_mode=PeriodFilterMode.DATE_RANGE,
        start_dt=datetime(2026, 1, 4, 0, 0, tzinfo=TZ),
        end_dt=datetime(2026, 1, 5, 23, 59, tzinfo=TZ),
    )
    report = bet_stats.build_bet_stats_report(norm, args)
    assert report.total_bets == 2
    assert report.critical_count == 1
    assert report.critical_net == 30
    assert report.total_profit == 40
    assert report.total_bet_sum == 30


@pytest.mark.parametrize(
    ("value", "signed", "expected"),
    [
        pytest.param(0, False, "0", id="zero"),
        pytest.param(0, True, "0", id="zero_signed"),
        pytest.param(175, True, "+175", id="small_pos_signed"),
        pytest.param(-175, True, "-175", id="small_neg"),
        pytest.param(1240, False, "1.24k", id="thousands_2dp"),
        pytest.param(-16900, True, "-16.9k", id="neg_tens_k"),
        pytest.param(20000, False, "20k", id="exact_k_strips_dot_zero"),
        pytest.param(125400, False, "125k", id="hundreds_k"),
        pytest.param(999950, False, "1M", id="rounding_carry_to_M"),
        pytest.param(1_500_000, True, "+1.5M", id="millions_1dp_trimmed"),
        pytest.param(5_015_916_126, False, "5.02B", id="billions_2dp"),
        pytest.param(-1_459_999_894, True, "-1.46B", id="neg_billions_2dp"),
        pytest.param(4_000_000_000_000, False, "4T", id="trillions"),
        pytest.param(677_000_000, False, "677M", id="hundreds_M"),
        pytest.param(123 * 10**38, True, "+1.2e40", id="huge_scientific"),
    ],
)
def test_format_compact_credits(value, signed, expected):
    assert bet_stats.format_compact_credits(value, signed=signed) == expected


@pytest.mark.parametrize(
    ("pct", "expected"),
    [
        pytest.param(0.0, "0%", id="zero"),
        pytest.param(3.626, "3.6%", id="rare_green_1dp"),
        pytest.param(9.94, "9.9%", id="under_10_1dp"),
        pytest.param(46.1, "46%", id="normal_int"),
        pytest.param(100.0, "100%", id="hundred"),
    ],
)
def test_format_win_pct(pct, expected):
    assert bet_stats.format_win_pct(pct) == expected


@pytest.mark.parametrize(
    ("pct", "signed", "expected"),
    [
        pytest.param(14.4, True, "+14%", id="pos"),
        pytest.param(-100.0, True, "-100%", id="neg_100"),
        pytest.param(0.0, True, "0%", id="zero"),
        pytest.param(3500.0, True, "+3.5k%", id="huge_green_pct"),
        pytest.param(48.6, False, "49%", id="unsigned"),
    ],
)
def test_format_compact_pct(pct, signed, expected):
    assert bet_stats.format_compact_pct(pct, signed=signed) == expected


def test_render_betstats_html_mobile_width_and_wheel_roll_autohide():
    ch_df = pd.DataFrame(
        [
            _make_ch_row(1, "2026-01-05T10:00:00+01:00", 1, -100, "red", 0),
            _make_ch_row(2, "2026-01-05T10:01:00+01:00", 1, 100, "red", 1),
            _make_ch_row(3, "2026-01-05T10:02:00+01:00", 2, -1000, "green", 0),
            _make_ch_row(4, "2026-01-05T10:03:00+01:00", 3, 50, "high", 1),
            _make_ch_row(5, "2026-01-05T10:04:00+01:00", 4, -50, "low", 0),
        ]
    )
    cmds_df = pd.DataFrame(
        [
            _make_cmd_row("2026-01-05T09:59:56+01:00", 1, "bet", ["red", "all"]),
            _make_cmd_row("2026-01-05T10:00:56+01:00", 1, "bet", ["red", "all"]),
            _make_cmd_row("2026-01-05T10:01:56+01:00", 2, "bet", ["all", "green"]),
            _make_cmd_row("2026-01-05T10:02:56+01:00", 3, "bet", ["high", "all"]),
            _make_cmd_row("2026-01-05T10:03:56+01:00", 4, "bet", ["low", "all"]),
        ]
    )
    norm = bet_stats.normalize_bet_history(ch_df, cmds_df)
    report = bet_stats.build_bet_stats_report(norm, CommandArgs())
    users_map = {1: "Alice", 2: "Bob", 3: "Charlie", 4: "Dana"}
    session = bet_stats.build_betstats_session(headline="Bet Stats", show_usernames=True, users_map=users_map, report=report)

    html_text = bet_stats.render_betstats_html(session)
    assert "Wheel Rolls" not in html_text
    assert "Top All-In:" in html_text
    assert "Alice 2× (100%)" in html_text
    assert "Expected Profit" not in html_text
    assert "Luck:" not in html_text
    assert "Streaks (1:1):" in html_text
    assert "Max Green Drought:" in html_text

    rich_html = bet_stats.render_betstats_rich_html(session)
    assert "<table bordered striped compact>" in rich_html
    assert "<thead>" not in rich_html
    assert "<tbody>" not in rich_html
    assert "Expected Profit" not in rich_html
    assert "Luck:" not in rich_html
    assert "Prof%" not in rich_html
    assert "🟢 green" in rich_html
    assert "🔴 red" in rich_html

    pre_match = re.search(r"<pre>(.*?)</pre>", html_text, flags=re.DOTALL)
    assert pre_match is not None
    for line in pre_match.group(1).splitlines():
        assert len(line) <= 44, f"Line too wide ({len(line)}): {line!r}"

    caption = bet_stats.render_betstats_chart_caption(session)
    assert len(caption) <= 1024
    assert "Bet Stats" in caption
    assert "Expected Profit" not in caption


def test_compute_streaks_separates_green_drought_from_even_money_streaks():
    rows = [_make_ch_row(i + 1, f"2026-01-05T10:{i // 60:02d}:{i % 60:02d}+01:00", 1, -10, "green", 0) for i in range(126)]
    rows.extend(
        [
            _make_ch_row(200, "2026-01-05T11:00:00+01:00", 2, 10, "red", 1),
            _make_ch_row(201, "2026-01-05T11:01:00+01:00", 2, 10, "black", 1),
            _make_ch_row(202, "2026-01-05T11:02:00+01:00", 2, -10, "odd", 0),
        ]
    )
    norm = bet_stats.normalize_bet_history(pd.DataFrame(rows))
    streaks = bet_stats.compute_streaks_and_extremes(norm)
    assert streaks.has_even_money_bets is True
    assert streaks.longest_win_streak == 2
    assert streaks.longest_win_user_id == 2
    assert streaks.longest_loss_streak == 1
    assert streaks.longest_loss_user_id == 2
    assert streaks.max_green_drought == 126
    assert streaks.max_green_drought_user_id == 1


def test_render_betstats_html_shows_wheel_rolls_when_tracked():
    ch_df = pd.DataFrame(
        [
            _make_ch_row(1, "2026-12-24T10:00:00+01:00", 1, 10, "red", 1, {"bet_size": 10, "rolled_number": 1, "rolled_result": "red"}),
            _make_ch_row(2, "2026-12-24T10:01:00+01:00", 1, -10, "red", 0, {"bet_size": 10, "rolled_number": 0, "rolled_result": "green"}),
        ]
    )
    norm = bet_stats.normalize_bet_history(ch_df)
    report = bet_stats.build_bet_stats_report(norm, CommandArgs(user_id=1))
    session = bet_stats.build_betstats_session(headline="Bet Stats [Alice]", show_usernames=False, users_map={1: "Alice"}, report=report)

    html_text = bet_stats.render_betstats_html(session)
    assert "Wheel Rolls:" in html_text
    assert "Hot Numbers:" in html_text
    assert "0 (1×)" in html_text
    assert "(Alice)" not in html_text


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        pytest.param(f"{BETSTATS_CALLBACK_PREFIX}abc12345:view:stats", ("abc12345", bet_stats.BetStatsView.STATS), id="stats"),
        pytest.param(f"{BETSTATS_CALLBACK_PREFIX}abc12345:view:chart", ("abc12345", bet_stats.BetStatsView.CHART), id="chart"),
        pytest.param(f"{BETSTATS_CALLBACK_PREFIX}abc12345:view:invalid", None, id="invalid_view"),
        pytest.param(f"{BETSTATS_CALLBACK_PREFIX}:view:stats", None, id="empty_session"),
        pytest.param("recap:abc12345:tab:all", None, id="wrong_prefix"),
        pytest.param(None, None, id="none"),
    ],
)
def test_parse_betstats_callback_data(data, expected):
    assert bet_stats.parse_betstats_callback_data(data) == expected


def test_build_betstats_keyboard_marks_active_view():
    report = bet_stats.build_bet_stats_report(pd.DataFrame(), CommandArgs())
    session = bet_stats.build_betstats_session(headline="Test", show_usernames=True, users_map={}, report=report)
    kb_stats = bet_stats.build_betstats_keyboard(session)
    row_stats = kb_stats.inline_keyboard[0]
    assert row_stats[0].text.startswith("•")
    assert not row_stats[1].text.startswith("•")
    assert bet_stats.parse_betstats_callback_data(row_stats[1].callback_data) == (session.session_id, bet_stats.BetStatsView.CHART)

    session.active_view = bet_stats.BetStatsView.CHART
    kb_chart = bet_stats.build_betstats_keyboard(session)
    row_chart = kb_chart.inline_keyboard[0]
    assert not row_chart[0].text.startswith("•")
    assert row_chart[1].text.startswith("•")


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param([], id="empty_returns_empty_str"),
        pytest.param([_make_ch_row(1, "2026-01-05T10:00:00+01:00", 1, 50, "red", 1)], id="single_spin"),
        pytest.param(
            [
                _make_ch_row(1, "2026-01-05T10:00:00+01:00", 1, 100, "red", 1),
                _make_ch_row(2, "2026-01-05T10:01:00+01:00", 1, -50, "green", 0),
                _make_ch_row(3, "2026-01-05T10:02:00+01:00", 2, -25, "black", 0),
            ],
            id="multi_spin_multi_type",
        ),
        pytest.param(
            [
                _make_ch_row(1, "2026-01-05T10:00:00+01:00", 1, 100, "black", 1),
                _make_ch_row(2, "2026-01-05T10:01:00+01:00", 1, -118_000, "red", 0),
                _make_ch_row(3, "2026-01-05T10:02:00+01:00", 1, 3_500_000, "even", 1),
                _make_ch_row(4, "2026-01-05T10:03:00+01:00", 1, -419_000_000, "odd", 0),
            ],
            id="multi_magnitude_symlog",
        ),
        pytest.param(
            [
                _make_ch_row(1, "2026-01-05T10:00:00+01:00", 1, 10**30, "red", 1),
                _make_ch_row(2, "2026-01-05T10:01:00+01:00", 1, -(10**29), "green", 0),
            ],
            id="huge_credit_amounts",
        ),
    ],
)
def test_generate_betstats_chart(rows):
    ch_df = pd.DataFrame(rows) if rows else pd.DataFrame()
    norm = bet_stats.normalize_bet_history(ch_df)
    report = bet_stats.build_bet_stats_report(norm, CommandArgs())
    path = charts.generate_betstats_chart(report, "Bet Stats Test")
    if not rows:
        assert path == ""
        return
    try:
        assert os.path.exists(path)
        assert os.path.getsize(path) > 0
    finally:
        if os.path.exists(path):
            os.remove(path)


@pytest.mark.parametrize(
    "bet_type, expected_prob, expected_mult",
    [
        pytest.param("dozen", Fraction(12, 37), 2, id="dozen"),
        pytest.param("column", Fraction(12, 37), 2, id="column"),
    ],
)
def test_dozen_and_column_pure_wheel_odds(bet_type, expected_prob, expected_mult):
    assert bet_stats.get_pure_wheel_win_prob(bet_type) == expected_prob
    assert bet_stats.get_pure_wheel_payout_multiplier(bet_type) == expected_mult


def test_compute_spin_pure_wheel_metrics_multi_hedged_and_combo():
    hedged_meta = {
        "bets": [
            {"key": "red", "bet_type": "red", "stake": 5000},
            {"key": "black", "bet_type": "black", "stake": 5000},
        ]
    }
    win_prob, ev = bet_stats.compute_spin_pure_wheel_metrics("multi", 10_000, hedged_meta)
    assert win_prob == Fraction(0, 37)
    assert ev == Fraction(-10_000, 37)

    combo_meta = {
        "bets": [
            {"key": "low", "bet_type": "low", "stake": 5000},
            {"key": "n17", "bet_type": "single_number", "target": 17, "stake": 1000},
        ]
    }
    win_prob_c, ev_c = bet_stats.compute_spin_pure_wheel_metrics("multi", 6000, combo_meta)
    assert win_prob_c == Fraction(18, 37)
    assert ev_c == Fraction(-6000, 37)


def test_bet_stats_multi_dozen_column_excluded_from_1to1_streaks_and_table_width():
    rows = [
        _make_ch_row(
            1,
            "2026-01-05T10:00:00+01:00",
            1,
            2000,
            "dozen",
            1,
            metadata=json.dumps(
                {
                    "bet_size": 1000,
                    "all_in": False,
                    "rolled_number": 5,
                    "rolled_result": "red",
                    "bets": [{"key": "d1", "bet_type": "dozen", "target": 1, "stake": 1000, "won": True, "net": 2000}],
                }
            ),
        ),
        _make_ch_row(
            2,
            "2026-01-05T10:01:00+01:00",
            1,
            -1000,
            "column",
            0,
            metadata=json.dumps(
                {
                    "bet_size": 1000,
                    "all_in": False,
                    "rolled_number": 5,
                    "rolled_result": "red",
                    "bets": [{"key": "c1", "bet_type": "column", "target": 1, "stake": 1000, "won": False, "net": -1000}],
                }
            ),
        ),
        _make_ch_row(
            3,
            "2026-01-05T10:02:00+01:00",
            1,
            0,
            "multi",
            0,
            metadata=json.dumps(
                {
                    "bet_size": 1000,
                    "all_in": False,
                    "rolled_number": 17,
                    "rolled_result": "black",
                    "bets": [
                        {"key": "red", "bet_type": "red", "stake": 500, "won": False, "net": -500},
                        {"key": "black", "bet_type": "black", "stake": 500, "won": True, "net": 500},
                    ],
                }
            ),
        ),
    ]
    norm = bet_stats.normalize_bet_history(pd.DataFrame(rows))
    report = bet_stats.build_bet_stats_report(norm, CommandArgs())

    assert report.total_bets == 3
    assert report.streaks.has_even_money_bets is False
    assert report.streaks.longest_win_streak == 0
    assert report.streaks.longest_loss_streak == 0
    assert {r.bet_type for r in report.rows} == {"dozen", "column", "multi"}

    table = bet_stats._render_breakdown_table(report)
    for line in table.splitlines():
        assert len(line) <= bet_stats.TABLE_WIDTH
