from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.commands.credit_commands import CreditCommands
from src.config.enums import RouletteBetType
from src.models.core.bot_state import BotState
from src.models.games.roulette import Roulette, RouletteSessionPhase

CHAT_ID = -100
USER_ID = 111


def _build_credit_commands(balance: int = 10_000) -> CreditCommands:
    cmd = CreditCommands.__new__(CreditCommands)
    cmd.credits = MagicMock()
    cmd.credits.credits = {USER_ID: balance}
    cmd.credits.update_credit_history = MagicMock()
    cmd.roulette = Roulette(cmd.credits)
    cmd.event_manager = MagicMock()
    cmd.event_manager.get_random_event.return_value = None
    cmd.bot_state = BotState.__new__(BotState)
    cmd._roulette_locks = {}
    cmd.active_tournaments = {}
    return cmd


def _make_update(user_id: int = USER_ID, first_name: str = "Alice", message_id: int = 10, text: str = ""):
    update = MagicMock()
    update.effective_chat.id = CHAT_ID
    update.effective_user.id = user_id
    update.effective_user.first_name = first_name
    update.effective_user.last_name = ""
    update.message.message_id = message_id
    update.message.message_thread_id = None
    update.message.text = text
    update.message.reply_to_message = None
    update.effective_message = update.message
    return update


def _make_context(args: list[str] | None = None):
    context = MagicMock()
    context.args = args or []
    sent = MagicMock()
    sent.message_id = 42
    context.bot.send_message = AsyncMock(return_value=sent)
    context.bot.edit_message_text = AsyncMock()
    context.bot.edit_message_reply_markup = AsyncMock()
    return context


@pytest.mark.asyncio
async def test_cmd_bet_zero_and_one_arg_open_slips_and_close_previous():
    cmd = _build_credit_commands(balance=10_000)
    context = _make_context(args=[])
    update = _make_update()

    await cmd.cmd_bet(update, context)
    first_session = cmd.bot_state.get_active_roulette_session(CHAT_ID, USER_ID)
    assert first_session is not None
    assert first_session.message_id == 42
    assert first_session.mode.value == "chips"

    sent2 = MagicMock()
    sent2.message_id = 43
    context.bot.send_message = AsyncMock(return_value=sent2)
    context.args = ["5000"]
    await cmd.cmd_bet(update, context)

    assert first_session.phase == RouletteSessionPhase.CLOSED
    context.bot.edit_message_reply_markup.assert_awaited_once_with(chat_id=CHAT_ID, message_id=42, reply_markup=None)
    second_session = cmd.bot_state.get_active_roulette_session(CHAT_ID, USER_ID)
    assert second_session is not None
    assert second_session.message_id == 43
    assert second_session.mode.value == "split"
    assert second_session.pool_amount == 5000


@pytest.mark.asyncio
async def test_cmd_bet_two_arg_keeps_legacy_instant_flow_without_buttons():
    cmd = _build_credit_commands(balance=10_000)
    context = _make_context(args=["odd", "1000"])
    update = _make_update()

    with (
        patch("src.commands.credit_commands.asyncio.sleep", new=AsyncMock()),
        patch("src.models.games.roulette.random.choice", return_value=7),
        patch("src.commands.credit_commands.core_utils.roll", return_value=False),
    ):
        await cmd.cmd_bet(update, context)

    assert context.bot.send_message.await_count == 2
    assert context.bot.send_message.await_args_list[0].kwargs.get("reply_markup") is None
    assert context.bot.send_message.await_args_list[1].kwargs.get("reply_markup") is None
    assert cmd.credits.credits[USER_ID] == 11_000
    cmd.credits.update_credit_history.assert_called_once()


@pytest.mark.asyncio
async def test_btn_roulette_callback_full_spin_rebet_and_edit_flow():
    cmd = _build_credit_commands(balance=10_000)
    context = _make_context(args=["2000"])
    await cmd.cmd_bet(_make_update(), context)
    session = cmd.bot_state.get_active_roulette_session(CHAT_ID, USER_ID)
    assert session is not None
    sid = session.session_id

    # Wrong user rejected
    wrong_query = MagicMock()
    wrong_query.data = f"rl:{sid}:p:low"
    wrong_query.from_user.id = 999
    wrong_query.answer = AsyncMock()
    wrong_update = _make_update(user_id=999)
    wrong_update.callback_query = wrong_query
    await cmd.btn_roulette_callback(wrong_update, context)
    assert "not your" in wrong_query.answer.await_args.args[0].lower()

    # Select low + odd (1000 each)
    for key in ("low", "odd"):
        q = MagicMock()
        q.data = f"rl:{sid}:p:{key}"
        q.from_user.id = USER_ID
        q.message.chat_id = CHAT_ID
        q.message.message_id = 42
        q.answer = AsyncMock()
        q.edit_message_text = AsyncMock()
        u = _make_update()
        u.callback_query = q
        await cmd.btn_roulette_callback(u, context)

    # Spin -> in-place edit -> 5s sleep -> result with Rebet/Edit
    spin_q = MagicMock()
    spin_q.data = f"rl:{sid}:spin"
    spin_q.from_user.id = USER_ID
    spin_q.message.chat_id = CHAT_ID
    spin_q.message.message_id = 42
    spin_q.answer = AsyncMock()
    spin_q.edit_message_text = AsyncMock()
    spin_u = _make_update()
    spin_u.callback_query = spin_q
    with (
        patch("src.commands.credit_commands.asyncio.sleep", new=AsyncMock()),
        patch("src.models.games.roulette.random.choice", return_value=7),
        patch("src.commands.credit_commands.core_utils.roll", return_value=False),
    ):
        await cmd.btn_roulette_callback(spin_u, context)

    assert session.phase == RouletteSessionPhase.FINISHED
    assert cmd.credits.credits[USER_ID] == 12_000
    assert cmd.credits.update_credit_history.call_args.args[3] == RouletteBetType.MULTI

    # Rebet strips old buttons and posts a new message
    rebet_msg = MagicMock()
    rebet_msg.message_id = 99
    context.bot.send_message = AsyncMock(return_value=rebet_msg)
    rebet_q = MagicMock()
    rebet_q.data = f"rl:{sid}:rebet"
    rebet_q.from_user.id = USER_ID
    rebet_q.message.chat_id = CHAT_ID
    rebet_q.message.message_id = 42
    rebet_q.answer = AsyncMock()
    rebet_q.edit_message_reply_markup = AsyncMock()
    rebet_u = _make_update()
    rebet_u.callback_query = rebet_q
    with (
        patch("src.commands.credit_commands.asyncio.sleep", new=AsyncMock()),
        patch("src.models.games.roulette.random.choice", return_value=20),
        patch("src.commands.credit_commands.core_utils.roll", return_value=False),
    ):
        await cmd.btn_roulette_callback(rebet_u, context)

    rebet_q.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)
    assert session.phase == RouletteSessionPhase.CLOSED
    rebet_session = cmd.bot_state.get_roulette_session_by_message(CHAT_ID, 99)
    assert rebet_session is not None
    assert rebet_session.phase == RouletteSessionPhase.FINISHED

    # Edit strips buttons and opens a fresh pre-filled slip message
    edit_msg = MagicMock()
    edit_msg.message_id = 100
    context.bot.send_message = AsyncMock(return_value=edit_msg)
    edit_q = MagicMock()
    edit_q.data = f"rl:{rebet_session.session_id}:edit"
    edit_q.from_user.id = USER_ID
    edit_q.message.chat_id = CHAT_ID
    edit_q.message.message_id = 99
    edit_q.answer = AsyncMock()
    edit_q.edit_message_reply_markup = AsyncMock()
    edit_u = _make_update()
    edit_u.callback_query = edit_q
    await cmd.btn_roulette_callback(edit_u, context)

    edit_q.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)
    edited_session = cmd.bot_state.get_roulette_session_by_message(CHAT_ID, 100)
    assert edited_session is not None
    assert edited_session.phase == RouletteSessionPhase.BETTING
    assert len(edited_session.selected_placements) == 2


@pytest.mark.asyncio
async def test_handle_roulette_custom_amount_reply_and_armed():
    cmd = _build_credit_commands(balance=50_000)
    context = _make_context(args=["1000"])
    await cmd.cmd_bet(_make_update(), context)
    session = cmd.bot_state.get_active_roulette_session(CHAT_ID, USER_ID)
    assert session is not None

    # Direct reply updates pool
    reply_update = _make_update(text="25000")
    reply_update.message.reply_to_message = MagicMock(message_id=42)
    await cmd.handle_roulette_custom_amount_message(reply_update, context)
    assert session.pool_amount == 25_000
    context.bot.edit_message_text.assert_awaited()

    # Arm [Custom] and verify non-numeric text is ignored while numeric text updates pool
    session.awaiting_custom_amount = True
    context.bot.edit_message_text.reset_mock()
    await cmd.handle_roulette_custom_amount_message(_make_update(text="hello world"), context)
    assert session.awaiting_custom_amount is True
    context.bot.edit_message_text.assert_not_awaited()

    await cmd.handle_roulette_custom_amount_message(_make_update(text="12000"), context)
    assert session.pool_amount == 12_000
    assert session.awaiting_custom_amount is False
    context.bot.edit_message_text.assert_awaited_once()
