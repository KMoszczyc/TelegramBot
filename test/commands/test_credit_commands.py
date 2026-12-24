from collections import defaultdict
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
import telegram

from src.commands.credit_commands import CreditCommands
from src.models.events.random_event import RandomFailureEvent, RandomSuccessEvent
from src.models.quizzes.quiz_replay import build_replay_keyboard


@pytest.fixture()
def users_df():
    data = [("A", None, "a", "user_a"), ("B", None, "b", "user_b")]
    return pd.DataFrame(data, columns=["first_name", "last_name", "username", "final_username"], index=[111, 222])


@pytest.fixture()
def db():
    return MagicMock()


@pytest.fixture()
def command_logger():
    return MagicMock()


@pytest.fixture()
def job_persistance():
    return MagicMock()


@pytest.fixture()
def credits():
    c = MagicMock()
    c.update_credits.return_value = (2000, True)
    return c


@pytest.fixture()
def bot_state():
    bs = MagicMock()
    bs.quiz_cache = {}
    bs.map_quiz_cache = {}
    bs.flag_quiz_cache = {}
    bs.capital_quiz_cache = {}
    bs.quiz_replay_cache = defaultdict(dict)
    return bs


@pytest.fixture()
def assets():
    a = MagicMock()
    a.famous_people_trivia_df = pd.DataFrame([{"name_pl": "Jan Kowalski", "description": "some desc"}])
    return a


@pytest.fixture()
def commands(command_logger, job_persistance, bot_state, credits, db, assets):
    return CreditCommands(command_logger, job_persistance, bot_state, credits, db, assets)


@pytest.fixture()
def update():
    u = MagicMock()
    u.effective_chat.id = 999
    u.effective_user.id = 111
    u.message.message_thread_id = 42
    u.message.text = ""
    u.message.reply_photo = AsyncMock()
    u.message.reply_text = AsyncMock()
    return u


@pytest.fixture()
def context():
    ctx = MagicMock()
    ctx.args = []
    ctx.bot = MagicMock()
    ctx.bot.send_message = AsyncMock()
    ctx.bot.edit_message_text = AsyncMock()
    ctx.bot.edit_message_caption = AsyncMock()
    ctx.bot.edit_message_reply_markup = AsyncMock()
    ctx.job_queue = MagicMock()
    job_mock = MagicMock()
    ctx.job_queue.run_once.return_value = job_mock
    return ctx


@pytest.mark.asyncio
async def test_handle_map_quiz_answer_ignores_user_not_in_cache(commands, update, context):
    await commands.handle_map_quiz_answer(update, context)
    commands.credits.update_credits.assert_not_called()


@pytest.mark.asyncio
async def test_handle_map_quiz_answer_ignores_wrong_thread(commands, update, context):
    commands.bot_state.map_quiz_cache[111] = {"thread_id": 99, "person": {}, "job": MagicMock()}
    await commands.handle_map_quiz_answer(update, context)
    commands.credits.update_credits.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("user_answer,is_correct", [("jan kowalski", True), ("kowalski", True), ("kowal", False), ("jan", True)])
async def test_handle_map_quiz_answer_logic(mocker, commands, update, context, user_answer, is_correct):
    job_mock = MagicMock()
    person = {"name_pl": "Jan Kowalski", "description": "A brave man."}
    commands.bot_state.map_quiz_cache[111] = {"thread_id": 42, "person": person, "job": job_mock}
    update.message.text = user_answer

    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.handle_map_quiz_answer(update, context)

    job_mock.schedule_removal.assert_called_once()
    assert 111 not in commands.bot_state.map_quiz_cache

    if is_correct:
        commands.credits.update_credits.assert_called_once()
    else:
        commands.credits.update_credits.assert_not_called()


@pytest.mark.asyncio
async def test_cmd_guess_person_on_a_map_valid(mocker, commands, update, context):
    person = {
        "name_pl": "Maria Skłodowska",
        "category": "nauka",
        "description": "Maria Skłodowska - fizyk. Noblista.",
        "latitude": 52.0,
        "longitude": 21.0,
    }
    mocker.patch("src.models.quizzes.map_quiz.MapQuiz.guess_random_person_on_map", return_value=("fake_map.jpg", person))
    update.message.reply_photo.return_value.message_id = 777

    await commands.cmd_guess_person_on_a_map(update, context)

    update.message.reply_photo.assert_called_once()
    kwargs = update.message.reply_photo.call_args.kwargs
    assert kwargs["photo"] == "fake_map.jpg"
    assert kwargs["parse_mode"] == "MarkdownV2"
    button = kwargs["reply_markup"].inline_keyboard[0][0]
    assert button.callback_data == "quiztip:111"
    assert "Tip 1/" in button.text

    assert 111 in commands.bot_state.map_quiz_cache
    cached = commands.bot_state.map_quiz_cache[111]
    assert cached["message_id"] == 777
    assert cached["has_photo"] is True
    assert cached["person"] == person
    assert cached["tips_given"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("cache_name", ["map_quiz_cache", "flag_quiz_cache", "capital_quiz_cache"])
async def test_cmd_guess_person_blocked_by_active_quizzes(mocker, commands, update, context, cache_name):
    getattr(commands.bot_state, cache_name)[111] = {"thread_id": 42}
    mock_send = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_guess_person_on_a_map(update, context)

    mock_send.assert_called_once()
    assert "already have an active quiz" in mock_send.call_args[0][3]


@pytest.mark.asyncio
async def test_map_quiz_tip_button_edits_caption_in_place(commands, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk. Noblista z Polski."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "continent_specified": False,
        "tips_given": 0,
        "tip_lines": [],
        "message_id": 777,
        "has_photo": True,
        "base_text": "Difficulty: Easy",
        "job": MagicMock(),
    }
    tip_update = MagicMock()
    tip_update.callback_query.data = "quiztip:111"
    tip_update.callback_query.from_user.id = 111
    tip_update.callback_query.message.message_id = 777
    tip_update.callback_query.answer = AsyncMock()

    await commands.btn_quiz_tip_callback(tip_update, context)

    tip_update.callback_query.answer.assert_called_once_with()
    context.bot.edit_message_caption.assert_called_once()
    caption = context.bot.edit_message_caption.call_args.kwargs["caption"]
    assert "Tip 1/" in caption
    assert commands.bot_state.map_quiz_cache[111]["tips_given"] == 1


@pytest.mark.asyncio
async def test_map_quiz_tip_button_falls_back_to_reply_when_caption_too_long(commands, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk. Noblista z Polski."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "continent_specified": False,
        "tips_given": 0,
        "tip_lines": [],
        "message_id": 777,
        "has_photo": True,
        "base_text": "x" * 1020,
        "job": MagicMock(),
    }
    tip_update = MagicMock()
    tip_update.callback_query.data = "quiztip:111"
    tip_update.callback_query.from_user.id = 111
    tip_update.callback_query.message.message_id = 777
    tip_update.callback_query.answer = AsyncMock()

    await commands.btn_quiz_tip_callback(tip_update, context)

    context.bot.edit_message_caption.assert_not_called()
    context.bot.send_message.assert_called_once()
    assert context.bot.send_message.call_args.kwargs["reply_to_message_id"] == 777


@pytest.mark.asyncio
async def test_handle_map_quiz_answer_removes_tip_button(commands, update, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "message_id": 777,
        "job": MagicMock(),
    }
    update.message.text = "jan kowalski"

    await commands.handle_map_quiz_answer(update, context)

    context.bot.edit_message_reply_markup.assert_called_once_with(chat_id=999, message_id=777, reply_markup=None)


@pytest.mark.asyncio
async def test_map_quiz_timeout_removes_tip_button(commands, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "message_id": 777,
        "job": MagicMock(),
    }
    context.job.data = 111

    await commands.map_quiz_timeout(context)

    context.bot.edit_message_reply_markup.assert_called_once_with(chat_id=999, message_id=777, reply_markup=None)


@pytest.mark.asyncio
async def test_handle_map_quiz_answer_typed_tip(commands, update, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk. Noblista."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "continent_specified": False,
        "tips_given": 0,
        "tip_lines": [],
        "message_id": 777,
        "has_photo": True,
        "base_text": "Difficulty: Easy",
        "job": MagicMock(),
    }
    update.message.text = "!tip"

    await commands.handle_map_quiz_answer(update, context)

    context.bot.edit_message_caption.assert_called_once()
    assert commands.bot_state.map_quiz_cache[111]["tips_given"] == 1


@pytest.mark.asyncio
async def test_handle_map_quiz_answer_typed_tip_no_more_tips(commands, update, context):
    person = {"name_pl": "Jan Kowalski", "description": "Jan Kowalski - fizyk."}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "continent_specified": False,
        "tips_given": 10,
        "tip_lines": [],
        "message_id": 777,
        "has_photo": True,
        "base_text": "Difficulty: Easy",
        "job": MagicMock(),
    }
    update.message.text = "!tip"

    await commands.handle_map_quiz_answer(update, context)

    context.bot.send_message.assert_called_once()
    assert "No more tips available for this person" in context.bot.send_message.call_args.kwargs["text"]


@pytest.mark.asyncio
async def test_cmd_tournament_missing_buyin_arg(mocker, commands, update, context):
    context.args = ["roulette"]
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    send_mock.assert_called_once()
    message = send_mock.call_args[0][3]
    assert "Missing required argument" in message


@pytest.mark.asyncio
async def test_cmd_tournament_valid_args(mocker, commands, update, context):
    context.args = ["roulette", "100"]
    commands.credits.credits = {111: 500}
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    send_mock.assert_called_once()
    assert 999 in commands.active_tournaments


@pytest.mark.asyncio
async def test_handle_tournament_message_start_command(mocker, commands, update, context):
    context.args = ["roulette", "100"]
    commands.credits.credits = {111: 500, 222: 500}
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)
    t = commands.active_tournaments[999]

    # Non-host tries to start
    update.effective_user.id = 222
    update.message.text = "start"
    await commands.handle_tournament_message(update, context)
    assert t.state.value == "joining"

    # Host tries to start when < 2 players
    update.effective_user.id = 111
    update.message.text = "start"
    await commands.handle_tournament_message(update, context)
    assert t.state.value == "joining"

    # Player 2 joins
    update.effective_user.id = 222
    update.message.text = "join"
    await commands.handle_tournament_message(update, context)
    assert len(t.players) == 2

    # Host starts early
    update.effective_user.id = 111
    update.message.text = "start"
    await commands.handle_tournament_message(update, context)
    assert t.state.value == "starting"

    # Countdown finished
    job_mock = MagicMock()
    job_mock.data = {"chat_id": 999, "thread_id": 42}
    context.job = job_mock
    await commands._on_start_countdown_finished(context)
    assert t.state.value == "betting"


@pytest.mark.asyncio
async def test_cmd_tournament_wait_arg(mocker, commands, update, context):
    context.args = ["roulette", "100", "--wait", "120"]
    commands.credits.credits = {111: 500}
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    context.job_queue.run_once.assert_called_once()
    timeout_arg = context.job_queue.run_once.call_args[0][1]
    assert timeout_arg == 120


@pytest.mark.asyncio
async def test_btn_quiz_replay_callback_unauthorized_user(commands, context):
    update = MagicMock()
    update.callback_query = MagicMock()
    update.callback_query.data = "quizreplay:quiz:111"
    update.callback_query.from_user.id = 222
    update.callback_query.answer = AsyncMock()
    commands.cmd_quiz = AsyncMock()

    await commands.btn_quiz_replay_callback(update, context)

    update.callback_query.answer.assert_awaited_once_with("Start your own quiz with /quiz!")
    commands.cmd_quiz.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quiz_type, method_name, cached_args",
    [
        ("quiz", "cmd_quiz", ["--difficulty", "hard"]),
        ("map", "cmd_guess_person_on_a_map", ["--category", "Science"]),
        ("flag", "cmd_guess_flag", ["--continent", "Europe"]),
        ("capital", "cmd_guess_capital", ["--difficulty", "easy"]),
        ("topcountries", "cmd_guess_top_countries", ["--difficulty", "medium"]),
        ("city", "cmd_guess_city", ["--difficulty", "easy"]),
    ],
)
async def test_btn_quiz_replay_callback_dispatches_with_cached_args(commands, context, quiz_type, method_name, cached_args):
    update = MagicMock()
    query = MagicMock()
    query.data = f"quizreplay:{quiz_type}:111"
    query.from_user.id = 111
    query.answer = AsyncMock()
    query.edit_message_reply_markup = AsyncMock()
    query.message = MagicMock()
    update.callback_query = query

    commands.bot_state.quiz_replay_cache[111][quiz_type] = cached_args
    mock_method = AsyncMock()
    setattr(commands, method_name, mock_method)

    await commands.btn_quiz_replay_callback(update, context)

    query.answer.assert_awaited_once()
    query.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)
    assert context.args == cached_args
    mock_method.assert_awaited_once()
    called_update, called_context = mock_method.call_args[0]
    assert called_update.message is query.message
    assert called_update.effective_user.id == 111
    assert called_context is context


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "quiz_type, method_name, transient_error",
    [
        ("city", "cmd_guess_city", telegram.error.TimedOut("Timed out")),
        ("city", "cmd_guess_city", telegram.error.NetworkError("Network down")),
        ("map", "cmd_guess_person_on_a_map", telegram.error.TimedOut("Timed out")),
    ],
)
async def test_btn_quiz_replay_callback_network_error_restores_button(commands, context, quiz_type, method_name, transient_error):
    update = MagicMock()
    query = MagicMock()
    query.data = f"quizreplay:{quiz_type}:111"
    query.from_user.id = 111
    query.answer = AsyncMock()
    query.edit_message_reply_markup = AsyncMock()
    query.message = MagicMock()
    update.callback_query = query

    mock_method = AsyncMock(side_effect=transient_error)
    setattr(commands, method_name, mock_method)

    await commands.btn_quiz_replay_callback(update, context)

    # First removes reply_markup, then on error restores it
    assert query.edit_message_reply_markup.await_count == 2
    query.edit_message_reply_markup.assert_awaited_with(reply_markup=build_replay_keyboard(quiz_type, 111))


@pytest.mark.asyncio
async def test_btn_quiz_replay_callback_unexpected_error_restores_button(commands, context):
    update = MagicMock()
    query = MagicMock()
    query.data = "quizreplay:city:111"
    query.from_user.id = 111
    query.answer = AsyncMock()
    query.edit_message_reply_markup = AsyncMock()
    query.message = MagicMock()
    update.callback_query = query

    mock_method = AsyncMock(side_effect=RuntimeError("Unexpected crash"))
    commands.cmd_guess_city = mock_method

    await commands.btn_quiz_replay_callback(update, context)

    assert query.edit_message_reply_markup.await_count == 2
    query.edit_message_reply_markup.assert_awaited_with(reply_markup=build_replay_keyboard("city", 111))


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["timeout", "wrong", "correct"])
async def test_btn_quiz_callback_attaches_replay_button(mocker, commands, context, outcome):
    from datetime import datetime, timedelta

    from src.models.quizzes.quiz_model import QuizModel

    update = MagicMock()
    query = MagicMock()
    query.message.message_id = 123
    query.from_user.id = 111
    query.edit_message_reply_markup = AsyncMock()

    now = datetime(2026, 1, 1, 12, 0, 0)
    mocker.patch("src.commands.credit_commands.core_utils.get_dt_now", return_value=now)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=False)
    mock_send = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    if outcome == "timeout":
        start_dt = now - timedelta(seconds=50)
        seconds_to_answer = 10
        query.data = "4"
    elif outcome == "wrong":
        start_dt = now - timedelta(seconds=2)
        seconds_to_answer = 10
        query.data = "3"
    else:
        start_dt = now - timedelta(seconds=2)
        seconds_to_answer = 10
        query.data = "4"

    quiz = QuizModel(
        quiz_id=1,
        user_id=111,
        question="What is 2+2?",
        difficulty="easy",
        type="multiple",
        correct_answer="4",
        display_answer="4",
        start_dt=start_dt,
        seconds_to_answer=seconds_to_answer,
    )
    commands.bot_state.quiz_cache[123] = quiz
    update.callback_query = query

    await commands.btn_quiz_callback(update, context)

    mock_send.assert_awaited_once()
    reply_markup = mock_send.call_args.kwargs.get("reply_markup")
    assert reply_markup is not None
    assert reply_markup.inline_keyboard[0][0].callback_data == "quizreplay:quiz:111"


@pytest.mark.asyncio
async def test_btn_quiz_callback_formats_large_credit_balance(mocker, commands, update, context):
    from datetime import datetime, timedelta

    from src.models.quizzes.quiz_model import QuizModel

    now = datetime(2026, 1, 1, 12, 0, 0)
    mocker.patch("src.commands.credit_commands.core_utils.get_dt_now", return_value=now)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=False)
    mock_send = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)
    commands.credits.update_credits.return_value = (1_234_567_890, True)
    quiz = QuizModel(
        quiz_id=1,
        user_id=111,
        question="What is 2+2?",
        difficulty="easy",
        type="multiple",
        correct_answer="4",
        display_answer="4",
        start_dt=now - timedelta(seconds=2),
        seconds_to_answer=10,
    )
    commands.bot_state.quiz_cache[123] = quiz
    query = MagicMock()
    query.data = "4"
    query.message.message_id = 123
    query.from_user.id = 111
    query.answer = AsyncMock()
    query.edit_message_reply_markup = AsyncMock()
    update.callback_query = query

    await commands.btn_quiz_callback(update, context)

    assert "1\\.234\\.567\\.890" in mock_send.call_args.args[3]


@pytest.mark.asyncio
@pytest.mark.parametrize("is_correct, user_answer", [(True, "jan kowalski"), (False, "adam mickiewicz")])
async def test_handle_map_quiz_answer_attaches_replay_button(commands, update, context, is_correct, user_answer):
    job_mock = MagicMock()
    person = {"name_pl": "Jan Kowalski", "category": "Science", "description": "some desc"}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "tips_given": 0,
        "job": job_mock,
    }
    update.message.text = user_answer

    await commands.handle_map_quiz_answer(update, context)

    job_mock.schedule_removal.assert_called_once()
    assert 111 not in commands.bot_state.map_quiz_cache
    context.bot.send_message.assert_called_once()
    reply_markup = context.bot.send_message.call_args.kwargs.get("reply_markup")
    assert reply_markup is not None
    assert reply_markup.inline_keyboard[0][0].callback_data == "quizreplay:map:111"


@pytest.mark.asyncio
async def test_map_quiz_timeout_attaches_replay_button(commands, context):
    person = {"name_pl": "Jan Kowalski", "category": "Science", "description": "some desc"}
    commands.bot_state.map_quiz_cache[111] = {
        "chat_id": 999,
        "thread_id": 42,
        "person": person,
        "difficulty": "easy",
        "category_specified": False,
        "tips_given": 0,
        "job": MagicMock(),
    }
    context.job = MagicMock()
    context.job.data = 111

    await commands.map_quiz_timeout(context)

    assert 111 not in commands.bot_state.map_quiz_cache
    context.bot.send_message.assert_called_once()
    reply_markup = context.bot.send_message.call_args.kwargs.get("reply_markup")
    assert reply_markup is not None
    assert reply_markup.inline_keyboard[0][0].callback_data == "quizreplay:map:111"


@pytest.mark.asyncio
async def test_cmd_bet_all_amount_resolves_to_full_wallet(mocker, commands, update, context):
    amount = 20_000_000
    commands.credits.credits = {111: amount}
    commands.roulette.play = MagicMock(return_value=(0, "No win", False))
    context.args = ["green", "all"]
    mocker.patch("src.commands.credit_commands.asyncio.sleep", new_callable=AsyncMock)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=False)
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_bet(update, context)

    commands.roulette.play.assert_called_once_with(111, amount, "green", all_in=True, record_history=False)
    send_mock.assert_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "initial_balance", "rolled", "roll_triggers_crit", "crit_event", "expected_change", "expected_balance", "expected_meta_keys"),
    [
        pytest.param(
            ["red", "100"],
            500,
            1,  # red -> win (+100)
            False,
            None,
            100,
            600,
            {"bet_size": 100, "all_in": False, "rolled_number": 1, "rolled_result": "red"},
            id="normal_win_single_row",
        ),
        pytest.param(
            ["red", "100"],
            500,
            1,  # red -> win (+100) + 3x bonus (+300) = +400
            True,
            RandomSuccessEvent("Triple bonus!", lambda amount: amount * 3),
            400,
            900,
            {
                "bet_size": 100,
                "all_in": False,
                "rolled_number": 1,
                "rolled_result": "red",
                "event": "critical_success",
                "base_change": 100,
                "critical_change": 300,
            },
            id="critical_success_combined_row",
        ),
        pytest.param(
            ["red", "100"],
            500,
            2,  # black -> lose (-100) + -2*abs(-100) (-200) = -300
            True,
            RandomFailureEvent("Double loss!", lambda amount: -amount * 2),
            -300,
            200,
            {
                "bet_size": 100,
                "all_in": False,
                "rolled_number": 2,
                "rolled_result": "black",
                "event": "critical_failure",
                "base_change": -100,
                "critical_change": -200,
            },
            id="critical_failure_negative_sign_fix",
        ),
        pytest.param(
            ["red", "all"],
            200,
            2,  # black -> lose (-200), wallet at 0 -> extra loss clamped to 0
            True,
            RandomFailureEvent("Double loss!", lambda amount: -amount * 2),
            -200,
            0,
            {
                "bet_size": 200,
                "all_in": True,
                "rolled_number": 2,
                "rolled_result": "black",
                "event": "critical_failure",
                "base_change": -200,
                "critical_change": 0,
            },
            id="critical_failure_all_in_clamps_wallet_at_zero",
        ),
    ],
)
async def test_cmd_bet_records_single_combined_credit_history_row(
    mocker,
    commands,
    update,
    context,
    args,
    initial_balance,
    rolled,
    roll_triggers_crit,
    crit_event,
    expected_change,
    expected_balance,
    expected_meta_keys,
):
    commands.credits.credits = {111: initial_balance}
    commands.credits.update_credit_history = MagicMock()
    context.args = args
    mocker.patch("src.commands.credit_commands.asyncio.sleep", new_callable=AsyncMock)
    mocker.patch("src.models.games.roulette.random.choice", return_value=rolled)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=roll_triggers_crit)
    if crit_event is not None:
        mocker.patch.object(commands.event_manager, "get_random_event", return_value=crit_event)
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_bet(update, context)

    assert commands.credits.credits[111] == expected_balance
    commands.credits.update_credit_history.assert_called_once()
    call_args = commands.credits.update_credit_history.call_args
    assert call_args.args[0] == 111
    assert call_args.args[1] == expected_change
    assert call_args.kwargs["metadata"] == expected_meta_keys


@pytest.mark.asyncio
async def test_cmd_gift_all_amount_resolves_to_full_wallet(mocker, commands, users_df, update, context):
    amount = 20_000_000
    commands.users_df = users_df
    commands.users_map = {111: "user_a", 222: "user_b"}
    commands.credits.credits = {111: amount}
    commands.credits.gift_credits.return_value = "Gifted"
    context.args = ["user_b", "all"]
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_gift_credits(update, context)

    commands.credits.gift_credits.assert_called_once_with(
        source_user_id=111,
        target_user_id=222,
        amount=amount,
        users_map=commands.users_map,
    )
    send_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_cmd_steal_unbounded_credit_amount_accepts_over_ten_million(mocker, commands, users_df, update, context):
    amount = 20_000_000
    commands.users_df = users_df
    commands.users_map = {111: "user_a", 222: "user_b"}
    commands.bot_state.update_steal_credits_limits.return_value = True
    commands.credits.validate_steal.return_value = (True, "")
    commands.credits.calculate_steal_chance.return_value = 0.1
    commands.credits.steal_credits.return_value = ("Stolen", True)
    context.args = ["user_b", str(amount)]
    mocker.patch("src.commands.credit_commands.asyncio.sleep", new_callable=AsyncMock)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=False)
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_steal_credits(update, context)

    commands.credits.validate_steal.assert_called_once_with(target_user_id=222, amount=amount, users_map=commands.users_map)
    commands.credits.steal_credits.assert_called_once_with(
        user_id=111,
        target_user_id=222,
        amount=amount,
        users_map=commands.users_map,
    )
    send_mock.assert_awaited()


@pytest.mark.asyncio
async def test_cmd_steal_all_amount_is_rejected(mocker, commands, users_df, update, context):
    commands.users_df = users_df
    context.args = ["user_b", "all"]
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_steal_credits(update, context)

    commands.credits.steal_credits.assert_not_called()
    assert "all' value is not valid here." in send_mock.call_args.args[3]
    send_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_cmd_steal_waiting_message_formats_large_amount(mocker, commands, users_df, update, context):
    amount = 1_234_567_890
    commands.users_df = users_df
    commands.users_map = {111: "user_a", 222: "user_b"}
    commands.bot_state.update_steal_credits_limits.return_value = True
    commands.credits.validate_steal.return_value = (True, "")
    commands.credits.calculate_steal_chance.return_value = 0.1
    commands.credits.steal_credits.return_value = ("Stolen", True)
    context.args = ["user_b", str(amount)]
    mocker.patch("src.commands.credit_commands.asyncio.sleep", new_callable=AsyncMock)
    mocker.patch("src.commands.credit_commands.core_utils.roll", return_value=False)
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_steal_credits(update, context)

    assert "1\\.234\\.567\\.890" in send_mock.call_args_list[0].args[3]


@pytest.mark.asyncio
async def test_tournament_start_message_formats_large_buy_in(mocker, commands, users_df, update, context):
    amount = 1_234_567_890
    commands.users_df = users_df
    commands.credits.credits = {111: amount * 2}
    context.args = ["roulette", str(amount)]
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    assert "1\\.234\\.567\\.890" in send_mock.call_args.args[3]


@pytest.mark.asyncio
async def test_tournament_buy_in_error_formats_large_balance(mocker, commands, users_df, update, context):
    amount = 1_234_567_890
    commands.users_df = users_df
    commands.credits.credits = {111: amount - 1}
    context.args = ["roulette", str(amount)]
    send_mock = mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    assert "1.234.567.889" in send_mock.call_args.args[3]
    assert "1.234.567.890" in send_mock.call_args.args[3]
    send_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_cmd_poker_all_amount_uses_full_wallet(mocker, commands, update, context):
    from src.models.tournaments.poker_tournament import PokerTournament

    amount = 20_000_000
    commands.credits.credits = {111: amount}
    context.args = ["all"]
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_poker(update, context)

    assert 999 in commands.active_tournaments
    tournament = commands.active_tournaments[999]
    assert isinstance(tournament, PokerTournament)
    assert tournament.buy_in == amount
    assert commands.credits.credits[111] == 0


@pytest.mark.asyncio
async def test_cmd_tournament_accepts_scientific_buy_in_above_old_cap(mocker, commands, update, context):
    amount = 10**10
    commands.credits.credits = {111: amount}
    context.args = ["roulette", "1e10"]
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    assert 999 in commands.active_tournaments
    assert commands.active_tournaments[999].buy_in == amount
    assert commands.credits.credits[111] == 0


@pytest.mark.asyncio
async def test_tournament_round_and_wait_limits_remain_clamped(mocker, commands, update, context):
    commands.credits.credits = {111: 100}
    context.args = ["roulette", "100", "--rounds", "999", "--wait", "999"]
    mocker.patch("src.commands.credit_commands.core_utils.send_message", new_callable=AsyncMock)

    await commands.cmd_tournament(update, context)

    assert commands.active_tournaments[999].max_rounds == 50
    assert context.job_queue.run_once.call_args.args[1] == 300


@pytest.mark.asyncio
async def test_poker_raise_preset_callback_resolves_short_key(commands, update, context):
    from src.config.enums import PokerAction, TournamentState
    from src.models.tournaments.poker_tournament import PokerActionResult, PokerTournament

    amount = 10**100
    commands.credits.credits = {111: amount}
    tournament = PokerTournament(
        chat_id=999,
        thread_id=42,
        host_user_id=111,
        host_username="user_a",
        credits_obj=commands.credits,
        buy_in=amount,
        max_rounds=5,
        auto_runout=False,
        auto_bot_turns=False,
    )
    player = tournament.players[111]
    player.tournament_credits = amount
    player.current_bet = 0
    tournament.state = TournamentState.BETTING
    tournament.current_turn_user_id = 111
    tournament.current_street_bet = 10**99
    tournament.min_raise_increment = 10**99
    tournament.pot = 10**100
    expected_raise = tournament.get_raise_presets(111)["min"]
    tournament.process_action = MagicMock(return_value=PokerActionResult(False, "Invalid test raise"))
    commands.active_tournaments[999] = tournament

    query = MagicMock()
    query.data = "poker:raise:min"
    query.answer = AsyncMock()
    update.callback_query = query
    update.effective_user.id = 111

    callback_error = None
    try:
        await commands.btn_poker_callback(update, context)
    except ValueError as error:
        callback_error = error

    assert callback_error is None
    tournament.process_action.assert_called_once_with(
        111,
        PokerAction.RAISE,
        raise_to_amount=expected_raise,
    )
    query.answer.assert_awaited_once()
