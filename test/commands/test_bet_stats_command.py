import os
from collections import OrderedDict
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from src.commands.credit_commands import CreditCommands
from src.config.enums import CreditActionType, MessageType
from src.models.core.bot_state import BotState
from src.models.data import bet_stats


def _build_credit_commands(ch_df: pd.DataFrame, cmds_df: pd.DataFrame | None = None) -> CreditCommands:
    cmd = CreditCommands.__new__(CreditCommands)
    cmd.users_df = pd.DataFrame(
        [
            {"user_id": 1, "first_name": "Alice", "last_name": "", "username": "alice", "final_username": "Alice", "nicknames": []},
            {"user_id": 2, "first_name": "Bob", "last_name": "", "username": "bob", "final_username": "Bob", "nicknames": []},
        ]
    )
    cmd.users_map = {1: "Alice", 2: "Bob"}
    cmd.credits = MagicMock()
    cmd.credits.db = MagicMock()
    cmd.credits.db.load_table.return_value = ch_df
    cmd.command_logger = MagicMock()
    cmd.command_logger.command_usage_df = cmds_df if cmds_df is not None else pd.DataFrame()
    bot_state = BotState.__new__(BotState)
    bot_state.betstats_cache = OrderedDict()
    cmd.bot_state = bot_state
    return cmd


def _sample_ch_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "id": 1,
                "timestamp": "2026-01-05T10:00:00+01:00",
                "user_id": 1,
                "target_user_id": None,
                "credit_change": 50,
                "action_type": CreditActionType.BET.value,
                "bet_type": "red",
                "success": 1,
                "metadata": None,
            },
            {
                "id": 2,
                "timestamp": "2026-01-05T10:05:00+01:00",
                "user_id": 2,
                "target_user_id": None,
                "credit_change": -25,
                "action_type": CreditActionType.BET.value,
                "bet_type": "green",
                "success": 0,
                "metadata": None,
            },
        ]
    )


@pytest.mark.asyncio
async def test_cmd_bet_stats_default_sends_html_table(mocker):
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)
    cmd = _build_credit_commands(_sample_ch_df())
    update = MagicMock()
    context = MagicMock()
    context.args = []

    await cmd.cmd_bet_stats(update, context)

    send_mock.assert_awaited_once()
    call = send_mock.call_args
    assert call.args[2] == MessageType.TEXT
    assert "<pre>" in call.args[3]
    assert call.kwargs["reply_markup"] is not None
    assert len(cmd.bot_state.betstats_cache) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("flag", [pytest.param("--chart", id="long_flag"), pytest.param("-c", id="short_flag")])
async def test_cmd_bet_stats_chart_flag_sends_image(mocker, flag):
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)
    cmd = _build_credit_commands(_sample_ch_df())
    update = MagicMock()
    context = MagicMock()
    context.args = [flag]

    await cmd.cmd_bet_stats(update, context)

    send_mock.assert_awaited_once()
    call = send_mock.call_args
    assert call.args[2] == MessageType.IMAGE
    chart_path = call.kwargs["path"]
    try:
        assert os.path.exists(chart_path)
    finally:
        if os.path.exists(chart_path):
            os.remove(chart_path)


@pytest.mark.asyncio
async def test_cmd_bet_stats_empty_returns_friendly_message(mocker):
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)
    cmd = _build_credit_commands(pd.DataFrame())
    update = MagicMock()
    context = MagicMock()
    context.args = []

    await cmd.cmd_bet_stats(update, context)

    send_mock.assert_awaited_once()
    assert send_mock.call_args.args[2] == MessageType.TEXT
    assert "No bets found" in send_mock.call_args.args[3]


@pytest.mark.asyncio
async def test_btn_betstats_callback_toggles_views_and_handles_noop_and_expired(mocker):
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)
    cmd = _build_credit_commands(_sample_ch_df())
    update = MagicMock()
    context = MagicMock()
    context.args = []
    await cmd.cmd_bet_stats(update, context)

    session = next(iter(cmd.bot_state.betstats_cache.values()))
    send_mock.reset_mock()

    noop_query = MagicMock()
    noop_query.data = f"betstats:{session.session_id}:view:stats"
    noop_query.answer = AsyncMock()
    update.callback_query = noop_query
    await cmd.btn_betstats_callback(update, context)
    send_mock.assert_not_awaited()
    noop_query.answer.assert_awaited_once()

    chart_query = MagicMock()
    chart_query.data = f"betstats:{session.session_id}:view:chart"
    chart_query.message = MagicMock()
    chart_query.message.delete = AsyncMock()
    chart_query.answer = AsyncMock()
    update.callback_query = chart_query
    await cmd.btn_betstats_callback(update, context)
    assert session.active_view == bet_stats.BetStatsView.CHART
    assert session.is_media_message is True
    assert send_mock.call_args.args[2] == MessageType.IMAGE
    chart_query.message.delete.assert_awaited_once()
    chart_path = session.chart_path

    try:
        send_mock.reset_mock()
        stats_query = MagicMock()
        stats_query.data = f"betstats:{session.session_id}:view:stats"
        stats_query.message = MagicMock()
        stats_query.message.delete = AsyncMock()
        stats_query.answer = AsyncMock()
        update.callback_query = stats_query
        await cmd.btn_betstats_callback(update, context)
        assert session.active_view == bet_stats.BetStatsView.STATS
        assert session.is_media_message is False
        assert send_mock.call_args.args[2] == MessageType.TEXT
        stats_query.message.delete.assert_awaited_once()
    finally:
        if chart_path and os.path.exists(chart_path):
            os.remove(chart_path)

    expired_query = MagicMock()
    expired_query.data = "betstats:deadbeef:view:chart"
    expired_query.answer = AsyncMock()
    update.callback_query = expired_query
    await cmd.btn_betstats_callback(update, context)
    assert "expired" in expired_query.answer.call_args.args[0].lower()
