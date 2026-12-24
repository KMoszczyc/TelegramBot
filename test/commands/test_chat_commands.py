from unittest.mock import AsyncMock, MagicMock, patch

import pandas as pd
import pytest

from src.commands.chat_commands import ChatCommands
from src.config.enums import ChartView, EmojiType, ErrorMessage, MessageType, MetricKind, Table
from src.models.core.bot_state import BotState

# ---------------------------------------------------------------------------
# Fixture data
# ---------------------------------------------------------------------------

TIMEZONE = "Europe/Warsaw"

# fmt: off
USERS_DATA = [
    ("Alice", None, "alice", "user_a", ["nick_a"]),
    ("Bob", None, "bob", "user_b", ["nick_b1", "nick_b2"]),
    ("Charlie", None, "charlie", "user_c", []),
]
USERS_COLS = ["first_name", "last_name", "username", "final_username", "nicknames"]
USER_IDS = [111, 222, 333]

CHAT_DATA = [
    (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "hello world",   None, ["👍", "😂"],  [222, 333], "text"),
    (2, pd.Timestamp("2025-01-10 11:00", tz=TIMEZONE), 222, "user_b", "foo bar baz",   None, ["👍"],        [111],      "text"),
    (3, pd.Timestamp("2025-01-10 12:00", tz=TIMEZONE), 333, "user_c", "test message",  None, [],            [],         "text"),
    (4, pd.Timestamp("2025-01-10 13:00", tz=TIMEZONE), 111, "user_a", "",              None, [],            [],         "image"),
    (5, pd.Timestamp("2025-01-10 14:00", tz=TIMEZONE), 222, "user_b", "another text",  None, ["❤️"],       [111],      "text"),
    (6, pd.Timestamp("2025-01-11 09:00", tz=TIMEZONE), 111, "user_a", "morning msg",   None, ["👎"],        [222],      "text"),
    (7, pd.Timestamp("2025-01-11 10:00", tz=TIMEZONE), 333, "user_c", "video caption", None, ["👍", "👍"], [111, 222], "video"),
    (8, pd.Timestamp("2025-01-11 11:00", tz=TIMEZONE), 222, "user_b", "last one",      None, [],            [],         "video_note"),
]
CHAT_COLS = ["message_id", "timestamp", "user_id", "final_username", "text", "image_text", "reaction_emojis", "reaction_user_ids", "message_type"]

REACTIONS_DATA = [
    (1, pd.Timestamp("2025-01-10 10:05", tz=TIMEZONE), "user_a", "user_b", "hello world", "👍"),
    (1, pd.Timestamp("2025-01-10 10:06", tz=TIMEZONE), "user_a", "user_c", "hello world", "😂"),
    (2, pd.Timestamp("2025-01-10 11:05", tz=TIMEZONE), "user_b", "user_a", "foo bar baz", "👍"),
    (5, pd.Timestamp("2025-01-10 14:05", tz=TIMEZONE), "user_b", "user_a", "another text", "❤️"),
    (6, pd.Timestamp("2025-01-11 09:05", tz=TIMEZONE), "user_a", "user_b", "morning msg", "👎"),
    (7, pd.Timestamp("2025-01-11 10:05", tz=TIMEZONE), "user_c", "user_a", "video caption", "👍"),
    (7, pd.Timestamp("2025-01-11 10:06", tz=TIMEZONE), "user_c", "user_b", "video caption", "👍"),
]
REACTIONS_COLS = ["message_id", "timestamp", "reacted_to_username", "reacting_username", "text", "emoji"]

CWEL_DATA = [
    (pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), "user_a", "user_b", 1, 1),
    (pd.Timestamp("2025-01-10 11:00", tz=TIMEZONE), "user_a", "user_c", 2, 1),
    (pd.Timestamp("2025-01-11 09:00", tz=TIMEZONE), "user_b", "user_a", 3, 1),
]
CWEL_COLS = ["timestamp", "receiver_username", "giver_username", "reply_message_id", "value"]
# fmt: on


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def users_df():
    return pd.DataFrame(USERS_DATA, columns=USERS_COLS, index=USER_IDS)


@pytest.fixture()
def chat_df():
    return pd.DataFrame(CHAT_DATA, columns=CHAT_COLS)


@pytest.fixture()
def reactions_df():
    return pd.DataFrame(REACTIONS_DATA, columns=REACTIONS_COLS)


@pytest.fixture()
def cwel_df():
    return pd.DataFrame(CWEL_DATA, columns=CWEL_COLS)


@pytest.fixture()
def topics_df():
    return pd.DataFrame(
        [
            (1, "General", pd.Timestamp("2025-01-01 00:00", tz=TIMEZONE), True),
            (10, "🎮 Gry", pd.Timestamp("2025-01-05 00:00", tz=TIMEZONE), False),
            (20, "🔥 Memy", pd.Timestamp("2025-01-05 00:00", tz=TIMEZONE), False),
        ],
        columns=["thread_id", "title", "created_at", "is_general"],
    )


@pytest.fixture()
def db(users_df, chat_df, reactions_df, cwel_df, topics_df):
    class FakeDB:
        def __init__(self):
            self._tables = {
                Table.USERS: users_df,
                Table.CLEANED_CHAT_HISTORY: chat_df,
                Table.REACTIONS: reactions_df,
                Table.CWEL: cwel_df,
                Table.TOPICS: topics_df,
            }
            self._pending_ids: list[int] = []

        def load_table(self, table):
            return self._tables[table]

        def pop_updated_message_ids(self) -> list[int]:
            ids, self._pending_ids = self._pending_ids, []
            return ids

        def get_updated_message_ids(self) -> list[int]:
            return list(self._pending_ids)

        def clear_updated_message_ids(self, message_ids) -> None:
            clear_set = set(message_ids)
            self._pending_ids = [mid for mid in self._pending_ids if mid not in clear_set]

        def record_updated_message_ids(self, message_ids) -> None:
            self._pending_ids.extend(int(mid) for mid in message_ids)

        def load_rows_by_message_ids(self, table, message_ids):
            df = self._tables[table]
            return df[df["message_id"].isin(message_ids)].copy()

    return FakeDB()


@pytest.fixture()
def command_logger():
    cl = MagicMock()
    cl.get_commands.return_value = ["summary", "fun"]
    usage_df = pd.DataFrame(
        [
            (pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "summary", "user_a"),
            (pd.Timestamp("2025-01-10 11:00", tz=TIMEZONE), 222, "fun", "user_b"),
            (pd.Timestamp("2025-01-10 12:00", tz=TIMEZONE), 111, "summary", "user_a"),
        ],
        columns=["timestamp", "user_id", "command_name", "username"],
    )
    cl.preprocess_data.return_value = usage_df
    return cl


@pytest.fixture()
def job_persistance():
    return MagicMock()


@pytest.fixture()
def bot_state():
    bs = MagicMock(spec=BotState)
    return bs


@pytest.fixture()
def assets():
    a = MagicMock()
    return a


@pytest.fixture()
def chat_commands(command_logger, job_persistance, bot_state, db, assets):
    with patch("src.commands.chat_commands.WordStats"):
        cmds = ChatCommands(command_logger, job_persistance, bot_state, db, assets)
    cmds.ytdl = MagicMock()
    return cmds


@pytest.fixture()
def update():
    u = MagicMock()
    u.effective_chat.id = 999
    u.effective_user.id = 111
    u.message.message_thread_id = None
    u.message.message_id = 123
    u.message.reply_to_message = None
    u.message.from_user.id = 111
    return u


@pytest.fixture()
def context():
    ctx = MagicMock()
    ctx.args = []
    ctx.bot = MagicMock()
    ctx.bot.send_message = AsyncMock()
    ctx.job_queue = MagicMock()
    return ctx


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def sent_text(context) -> str:
    return context.bot.send_message.await_args.kwargs["text"]


def sent_kwargs(context) -> dict:
    return context.bot.send_message.await_args.kwargs


# ---------------------------------------------------------------------------
# Error path: parse error short-circuits
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name, extra_kwargs",
    [
        pytest.param("cmd_messages_by_reactions", {}, id="messages_by_reactions"),
        pytest.param("cmd_last_messages", {}, id="last_messages"),
        pytest.param("cmd_fun", {}, id="fun"),
        pytest.param("cmd_wholesome", {}, id="wholesome"),
        pytest.param("cmd_funchart", {}, id="funchart"),
        pytest.param("cmd_spamchart", {}, id="spamchart"),
        pytest.param("cmd_monologuechart", {}, id="monologuechart"),
        pytest.param("cmd_likechart", {}, id="likechart"),
        pytest.param("cmd_relationship_graph", {}, id="relationship_graph"),
        pytest.param("cmd_topcwel", {}, id="topcwel"),
    ],
)
async def test_preprocess_error_short_circuits(mocker, chat_commands, update, context, method_name, extra_kwargs):
    ca = MagicMock(error="err")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)

    await getattr(chat_commands, method_name)(update, context, **extra_kwargs)

    assert sent_text(context) == "err"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name",
    [
        pytest.param("cmd_add_nickname", id="add_nickname"),
        pytest.param("cmd_set_username", id="set_username"),
        pytest.param("cmd_command_usage", id="command_usage"),
        pytest.param("cmd_cwel", id="cwel"),
        pytest.param("cmd_remind", id="remind"),
        pytest.param("cmd_play", id="play"),
        pytest.param("cmd_wordstats", id="wordstats"),
    ],
)
async def test_parse_only_error_short_circuits(mocker, chat_commands, update, context, method_name):
    ca = MagicMock(error="parse_err")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)

    await getattr(chat_commands, method_name)(update, context)

    assert sent_text(context) == "parse_err"


# ---------------------------------------------------------------------------
# cmd_display_users
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_display_users(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_display_users(update, context)

    text = sent_text(context)
    assert "user_a" in text
    assert "user_b" in text
    assert "user_c" in text
    assert "nick_a" in text


# ---------------------------------------------------------------------------
# cmd_add_nickname
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_add_nickname_happy_path(mocker, chat_commands, update, context):
    ca = MagicMock(error="", string="new_nick")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)
    mocker.patch("src.commands.chat_commands.core_utils.save_df")

    await chat_commands.cmd_add_nickname(update, context)

    text = sent_text(context)
    assert "new_nick" in text
    assert "added" in text


@pytest.mark.asyncio
async def test_cmd_add_nickname_max_reached(mocker, chat_commands, update, context):
    ca = MagicMock(error="", string="new_nick")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)
    mocker.patch("src.commands.chat_commands.MAX_NICKNAMES_NUM", 1)

    await chat_commands.cmd_add_nickname(update, context)

    text = sent_text(context)
    assert "limit" in text.lower() or "not added" in text.lower()


# ---------------------------------------------------------------------------
# cmd_set_username — disabled message
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_set_username_disabled(mocker, chat_commands, update, context):
    context.args = ["newname"]
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_set_username(update, context)

    text = sent_text(context)
    assert "disabled" in text.lower()


# ---------------------------------------------------------------------------
# cmd_messages_by_reactions
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_messages_by_reactions_happy_path(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")

    await chat_commands.cmd_messages_by_reactions(update, context, EmojiType.ALL)

    text = sent_text(context)
    assert "hello world" in text or "Cinco" in text


@pytest.mark.asyncio
async def test_cmd_messages_by_reactions_text_filter(mocker, chat_commands, update, context):
    context.args = ["--text", "hello"]
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")

    await chat_commands.cmd_messages_by_reactions(update, context, EmojiType.ALL)

    text = sent_text(context)
    assert "foo bar" not in text


# ---------------------------------------------------------------------------
# cmd_last_messages
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_last_messages_happy_path(mocker, chat_commands, update, context, chat_df):
    ca = MagicMock(error="", number=3, user=None)
    mocker.patch.object(chat_commands, "preprocess_input", return_value=(chat_df.copy(), pd.DataFrame(), ca))
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")

    await chat_commands.cmd_last_messages(update, context)

    text = sent_text(context)
    assert "Last 3 messages" in text


@pytest.mark.asyncio
async def test_cmd_last_messages_too_long(mocker, chat_commands, update, context, chat_df):
    ca = MagicMock(error="", number=100, user=None)
    mocker.patch.object(chat_commands, "preprocess_input", return_value=(chat_df.copy(), pd.DataFrame(), ca))
    mocker.patch(
        "src.commands.chat_commands.stats_utils.dt_to_str",
        return_value="X" * 600,
    )

    await chat_commands.cmd_last_messages(update, context)

    text = sent_text(context)
    assert text == ErrorMessage.TOO_MUCH_TEXT


# ---------------------------------------------------------------------------
# cmd_summary — image-based output
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_summary_sends_image(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")
    mocker.patch("src.commands.chat_commands.stats_utils.text_to_word_length_sum", return_value=5)
    mocker.patch("src.commands.chat_commands.stats_utils.filter_by_shifted_time_df", return_value=pd.DataFrame())
    mocker.patch("src.commands.chat_commands.stats_utils.filter_emoji_by_emoji_type", return_value=pd.DataFrame(columns=REACTIONS_COLS))
    mocker.patch("src.commands.chat_commands.charts.create_table_plotly", return_value="/fake/path.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)
    mocker.patch("src.commands.chat_commands.core_utils.generate_period_headline", return_value="Total")

    await chat_commands.cmd_summary(update, context)

    mock_send.assert_awaited_once()
    call_args = mock_send.await_args
    assert call_args.args[2] == MessageType.IMAGE


# ---------------------------------------------------------------------------
# cmd_fun / cmd_wholesome
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_fun_lists_users(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_fun(update, context)

    text = sent_text(context)
    assert "user_a" in text or "user_b" in text


@pytest.mark.asyncio
async def test_cmd_wholesome_lists_users(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_wholesome(update, context)

    text = sent_text(context)
    assert "user_a" in text or "user_b" in text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name",
    [
        pytest.param("cmd_fun", id="fun"),
        pytest.param("cmd_wholesome", id="wholesome"),
        pytest.param("cmd_command_usage", id="command_usage"),
        pytest.param("cmd_topcwel", id="topcwel"),
    ],
)
async def test_markdown_code_block_commands_have_balanced_fences(chat_commands, update, context, method_name):
    await getattr(chat_commands, method_name)(update, context)

    text = sent_text(context)
    assert text.startswith("``` ")
    assert text.endswith("```")
    assert text.count("```") == 2


# ---------------------------------------------------------------------------
# Chart commands — verify image sent
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name",
    [
        pytest.param("cmd_funchart", id="funchart"),
        pytest.param("cmd_spamchart", id="spamchart"),
        pytest.param("cmd_likechart", id="likechart"),
    ],
)
async def test_chart_commands_send_image(mocker, chat_commands, update, context, method_name):
    mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await getattr(chat_commands, method_name)(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.await_args.args[2] == MessageType.IMAGE


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name",
    [
        pytest.param("cmd_funchart", id="funchart"),
        pytest.param("cmd_spamchart", id="spamchart"),
        pytest.param("cmd_likechart", id="likechart"),
        pytest.param("cmd_monologuechart", id="monologuechart"),
        pytest.param("cmd_command_usage_chart", id="command_usage_chart"),
    ],
)
async def test_chart_commands_empty_data_send_no_data_error(mocker, chat_commands, update, context, method_name):
    mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value=None)
    if method_name == "cmd_monologuechart":
        mocker.patch.object(
            chat_commands,
            "calculate_monologue_index_metric_periodized",
            return_value=pd.DataFrame(columns=["period", "final_username", "monologue_index_periodized", "monologue_index_acc"]),
        )

    await getattr(chat_commands, method_name)(update, context)

    assert sent_text(context) == ErrorMessage.NO_DATA_FOR_PERIOD


@pytest.mark.asyncio
async def test_cmd_monologuechart_sends_image(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_monologuechart(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.await_args.args[2] == MessageType.IMAGE


@pytest.mark.asyncio
async def test_cmd_relationship_graph_sends_image(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.charts.create_bidirectional_relationship_graph", return_value="/fake/graph.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_relationship_graph(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.await_args.args[2] == MessageType.IMAGE


@pytest.mark.asyncio
async def test_cmd_relationship_graph_empty_reactions(mocker, chat_commands, update, context, chat_df):
    empty_reactions = pd.DataFrame(columns=REACTIONS_COLS)
    ca = MagicMock(error="")
    mocker.patch.object(chat_commands, "preprocess_input", return_value=(chat_df.copy(), empty_reactions, ca))

    await chat_commands.cmd_relationship_graph(update, context)

    assert sent_text(context) == ErrorMessage.NO_DATA_FOR_PERIOD


# ---------------------------------------------------------------------------
# cmd_command_usage
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_command_usage_lists_counts(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_command_usage(update, context)

    text = sent_text(context)
    assert "summary" in text
    assert "fun" in text


@pytest.mark.asyncio
async def test_cmd_command_usage_chart_sends_image(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_command_usage_chart(update, context)

    mock_send.assert_awaited_once()


@pytest.mark.asyncio
async def test_cmd_command_usage_chart_nonexistent_command(mocker, chat_commands, update, context):
    context.args = ["--command", "fake_cmd"]

    await chat_commands.cmd_command_usage_chart(update, context)

    text = sent_text(context)
    assert "does not exist" in text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "args",
    [
        ["1w"],
        ["user_a", "month"],
        ["user_a", "1w", "-c", "fun"],
    ],
)
async def test_cmd_command_usage_chart_accepts_inline_args(mocker, chat_commands, update, context, args):
    context.args = args
    mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_command_usage_chart(update, context)

    mock_send.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("flag", ["--user", "-u", "--period", "-p"])
async def test_cmd_command_usage_chart_rejects_removed_named_args(mocker, chat_commands, update, context, flag):
    context.args = [flag, "1w"]

    await chat_commands.cmd_command_usage_chart(update, context)

    text = sent_text(context)
    assert text != ""


@pytest.mark.asyncio
async def test_cmd_command_usage_chart_accepts_topici(mocker, chat_commands, update, context):
    context.args = ["--topici"]
    chat_commands.command_logger.preprocess_data.return_value = pd.DataFrame(
        {
            "timestamp": [pd.Timestamp("2025-01-06 12:00", tz=TIMEZONE)],
            "user_id": [111],
            "username": ["user_a"],
            "command_name": ["fun"],
            "thread_id": pd.array([10], dtype="Int64"),
        }
    )
    mock_send = mocker.patch.object(chat_commands, "_send_generated_chart", new_callable=AsyncMock)

    await chat_commands.cmd_command_usage_chart(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.call_args.kwargs["grouping_col"] == "topic_name"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method_name", "expected_metric_kind", "args"),
    [
        pytest.param("cmd_spamchart", MetricKind.COUNT, ["--view", "grid", "--top", "4", "--all"], id="spamchart_flags"),
        pytest.param("cmd_likechart", MetricKind.COUNT, ["-v", "heatmap", "-t", "5", "-a"], id="likechart_short_aliases"),
        pytest.param("cmd_command_usage_chart", MetricKind.COUNT, ["-v", "line", "--top", "3"], id="commandschart_flags"),
        pytest.param("cmd_funchart", MetricKind.RATIO, ["--view", "grid", "--all"], id="funchart_flags"),
        pytest.param("cmd_monologuechart", MetricKind.RATIO, ["-v", "line", "--top", "4"], id="monologuechart_flags"),
    ],
)
async def test_chart_commands_forward_metric_kind_and_options(
    mocker, chat_commands, update, context, method_name, expected_metric_kind, args
):
    context.args = args
    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await getattr(chat_commands, method_name)(update, context)

    mock_plot.assert_called_once()
    kwargs = mock_plot.call_args.kwargs
    assert kwargs["metric_kind"] == expected_metric_kind
    if "--view" in args:
        assert kwargs["view"] == ChartView(args[args.index("--view") + 1])
    elif "-v" in args:
        assert kwargs["view"] == ChartView(args[args.index("-v") + 1])
    if "--top" in args or "-t" in args:
        assert kwargs["explicit_top"] is True
    if "--all" in args or "-a" in args:
        assert kwargs["show_all"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method_name",
    [
        pytest.param("cmd_funchart", id="funchart"),
        pytest.param("cmd_spamchart", id="spamchart"),
        pytest.param("cmd_likechart", id="likechart"),
        pytest.param("cmd_monologuechart", id="monologuechart"),
        pytest.param("cmd_command_usage_chart", id="command_usage_chart"),
    ],
)
async def test_chart_commands_invalid_view_returns_error(mocker, chat_commands, update, context, method_name):
    context.args = ["--view", "bogus"]
    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")

    await getattr(chat_commands, method_name)(update, context)

    mock_plot.assert_not_called()
    assert "Invalid --view value" in sent_text(context)


@pytest.mark.asyncio
async def test_cmd_monologuechart_short_a_still_activates_acc_alongside_all(mocker, chat_commands, update, context):
    context.args = ["-a", "--all"]
    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_monologuechart(update, context)

    mock_plot.assert_called_once()
    assert mock_plot.call_args.args[4] == "monologue_index_acc"
    assert mock_plot.call_args.kwargs["show_all"] is True
    assert mock_plot.call_args.kwargs["numerator_col"] is None
    assert mock_plot.call_args.kwargs["denominator_col"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "expect_filtered", "expected_note"),
    [
        pytest.param([], True, "≥ 10 msgs", id="default_filters_low_activity"),
        pytest.param(["--all"], False, None, id="all_flag_bypasses_filter"),
        pytest.param(["user_c"], False, None, id="explicit_user_bypasses_filter"),
    ],
)
async def test_cmd_funchart_filtering_and_weighted_cols(mocker, chat_commands, update, context, args, expect_filtered, expected_note):
    context.args = args
    ts = pd.date_range("2025-01-01", periods=12, freq="1h", tz=TIMEZONE)
    chat_rows = [
        (i + 1, ts[i], 111, "user_a", "hi", None, ["👍"] if i == 0 else [], [222] if i == 0 else [], "text") for i in range(12)
    ] + [(13, ts[0], 333, "user_c", "yo", None, ["👍"], [111], "text")]
    chat_commands.chat_df = pd.DataFrame(chat_rows, columns=CHAT_COLS)
    chat_commands.reactions_df = pd.DataFrame(
        [(1, ts[0], "user_a", "user_c", "hi", "👍"), (13, ts[0], "user_c", "user_a", "yo", "👍")],
        columns=REACTIONS_COLS,
    )

    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_funchart(update, context)

    mock_plot.assert_called_once()
    plotted_df = mock_plot.call_args.args[0]
    kwargs = mock_plot.call_args.kwargs
    assert kwargs["y_label"] == "funratio"
    assert kwargs["numerator_col"] == "reaction_count"
    assert kwargs["denominator_col"] == "message_count"
    assert kwargs["filter_note"] == expected_note
    if expect_filtered:
        assert set(plotted_df["final_username"].unique()) == {"user_a"}
    elif "--all" in args:
        assert set(plotted_df["final_username"].unique()) == {"user_a", "user_c"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "expect_filtered", "expected_note"),
    [
        pytest.param([], True, "≥ 10 msgs", id="default_filters_low_activity"),
        pytest.param(["--all"], False, None, id="all_flag_bypasses_filter"),
        pytest.param(["user_c"], False, None, id="explicit_user_bypasses_filter"),
    ],
)
async def test_cmd_monologuechart_filtering_title_and_weighted_cols(
    mocker, chat_commands, update, context, args, expect_filtered, expected_note
):
    context.args = args
    ts = pd.date_range("2025-01-01", periods=12, freq="1h", tz=TIMEZONE)
    chat_rows = [(i + 1, ts[i], 111, "user_a", "one two three", None, [], [], "text") for i in range(12)] + [
        (13, ts[0], 333, "user_c", "yo", None, [], [], "text")
    ]
    chat_commands.chat_df = pd.DataFrame(chat_rows, columns=CHAT_COLS)

    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_monologuechart(update, context)

    mock_plot.assert_called_once()
    plotted_df = mock_plot.call_args.args[0]
    title = mock_plot.call_args.args[5]
    kwargs = mock_plot.call_args.kwargs
    assert "Monologue index chart" in title
    assert "daily" not in title.lower()
    assert kwargs["numerator_col"] == "word_count"
    assert kwargs["denominator_col"] == "message_count"
    assert kwargs["filter_note"] == expected_note
    if expect_filtered:
        assert set(plotted_df["final_username"].unique()) == {"user_a"}
    elif "--all" in args:
        assert set(plotted_df["final_username"].unique()) == {"user_a", "user_c"}


# ---------------------------------------------------------------------------
# cmd_cwel
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_cwel_no_reply(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=MagicMock(error=""))
    update.message.reply_to_message = None

    await chat_commands.cmd_cwel(update, context)

    assert sent_text(context) == ErrorMessage.CWEL_NO_REPLY


@pytest.mark.asyncio
async def test_cmd_cwel_bot_reply(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=MagicMock(error=""))
    reply = MagicMock()
    reply.from_user.id = 0  # will be patched
    update.message.reply_to_message = reply

    with patch("src.commands.chat_commands.BOT_ID", reply.from_user.id):
        await chat_commands.cmd_cwel(update, context)

    assert sent_text(context) == ErrorMessage.CWEL_BOT


@pytest.mark.asyncio
async def test_cmd_cwel_self_cwel(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=MagicMock(error=""))
    reply = MagicMock()
    reply.from_user.id = 111
    reply.message_id = 1
    update.message.reply_to_message = reply
    update.message.from_user.id = 111

    await chat_commands.cmd_cwel(update, context)

    assert sent_text(context) == ErrorMessage.CWEL_SELF


@pytest.mark.asyncio
async def test_cmd_cwel_happy_path(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=MagicMock(error=""))
    mocker.patch("src.commands.chat_commands.stats_utils.update_cwel_stats", return_value=chat_commands.cwel_stats_df)
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)
    reply = MagicMock()
    reply.from_user.id = 222
    reply.message_id = 5
    reply.date = pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE)
    update.message.reply_to_message = reply
    update.message.from_user.id = 111

    await chat_commands.cmd_cwel(update, context)

    text = sent_text(context)
    assert "cwel" in text.lower()
    assert "user_a" in text
    assert "user_b" in text


# ---------------------------------------------------------------------------
# cmd_topcwel
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_topcwel_lists_rankings(mocker, chat_commands, update, context):
    mocker.patch("src.commands.chat_commands.stats_utils.escape_special_characters", side_effect=lambda s: s)

    await chat_commands.cmd_topcwel(update, context)

    text = sent_text(context)
    assert "user_a" in text


# ---------------------------------------------------------------------------
# cmd_remind
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_remind_dt_error(mocker, chat_commands, update, context):
    context.args = ["1h", "user_a", "hello"]
    ca = MagicMock(error="", user_id=111)
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    mocker.patch("src.commands.chat_commands.core_utils.period_offset_to_dt", return_value=(None, "bad_dt"))
    mocker.patch("src.commands.chat_commands.stats_utils.get_last_message_id_of_a_user", return_value=(1, ""))

    await chat_commands.cmd_remind(update, context)

    assert "bad_dt" in sent_text(context)


@pytest.mark.asyncio
async def test_cmd_remind_happy_path(mocker, chat_commands, update, context):
    context.args = ["1h", "user_a", "hello"]
    ca = MagicMock(error="", user="user_a", user_id=111, string="hello")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    mocker.patch("src.commands.chat_commands.core_utils.period_offset_to_dt", return_value=("DT", ""))
    mocker.patch("src.commands.chat_commands.stats_utils.get_last_message_id_of_a_user", return_value=(1, ""))
    mocker.patch("src.commands.chat_commands.core_utils.dt_to_pretty_str", return_value="pretty_dt")

    await chat_commands.cmd_remind(update, context)

    chat_commands.job_persistance.save_job.assert_called_once()
    assert "pretty_dt" in sent_text(context)


# ---------------------------------------------------------------------------
# cmd_wordstats
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_wordstats_dispatches_to_handler(mocker, chat_commands, update, context):
    ca = MagicMock(error="", named_args={})
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    chat_commands.word_stats.filter_ngrams.return_value = {}
    chat_commands.word_stats.wordstats_cmd_handler.return_value = "result_text"

    await chat_commands.cmd_wordstats(update, context)

    chat_commands.word_stats.wordstats_cmd_handler.assert_called_once()
    assert sent_text(context) == "result_text"


# ---------------------------------------------------------------------------
# cmd_play
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cmd_play_download_error(mocker, chat_commands, update, context):
    ca = MagicMock(error="", string="some_url")
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    chat_commands.ytdl.download.return_value = (None, "download_failed")

    await chat_commands.cmd_play(update, context)

    assert sent_text(context) == "download_failed"


@pytest.mark.asyncio
async def test_cmd_play_full_flag_sends_voice(mocker, chat_commands, update, context):
    ca = MagicMock(error="", string="url", named_args={"full": None})
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    chat_commands.ytdl.download.return_value = ("/audio.mp3", "")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_play(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.await_args.args[2] == MessageType.VOICE


@pytest.mark.asyncio
async def test_cmd_play_default_video_note(mocker, chat_commands, update, context):
    ca = MagicMock(error="", string="url", named_args={})
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    chat_commands.ytdl.download.return_value = ("/audio.mp3", "")
    chat_commands.ytdl.swap_video_audio.return_value = "/output.mp4"
    mocker.patch("src.commands.chat_commands.stats_utils.get_random_media_path", return_value="/random.mp4")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)
    update.message.reply_to_message = None

    await chat_commands.cmd_play(update, context)

    mock_send.assert_awaited_once()
    assert mock_send.await_args.args[2] == MessageType.VIDEO_NOTE


# ---------------------------------------------------------------------------
# cmd_media_by_reactions
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("image_rows", "expected_order_ids"),
    [
        pytest.param(
            [
                (
                    10,
                    pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE),
                    111,
                    "user_a",
                    "old 3",
                    None,
                    ["👍", "👍", "👍"],
                    [111, 222, 333],
                    "image",
                ),
                (
                    11,
                    pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE),
                    222,
                    "user_b",
                    "new 3",
                    None,
                    ["🔥", "🔥", "🔥"],
                    [111, 222, 333],
                    "image",
                ),
                (12, pd.Timestamp("2025-01-11 10:00", tz=TIMEZONE), 333, "user_c", "zero", None, [], [], "image"),
            ],
            ["11", "10"],
            id="tie_prefers_newer_and_skips_zero",
        ),
        pytest.param(
            [
                (
                    i,
                    pd.Timestamp(f"2025-01-1{i} 10:00", tz=TIMEZONE),
                    111,
                    "user_a",
                    f"img {i}",
                    None,
                    ["👍"] * (i % 3 + 1),
                    [222] * (i % 3 + 1),
                    "image",
                )
                for i in range(1, 7)
            ],
            ["5", "2", "4", "1", "6"],
            id="top_five_sorted_by_reactions_then_newest",
        ),
    ],
)
async def test_cmd_media_by_reactions_ordering_and_zero_skip(mocker, chat_commands, update, context, image_rows, expected_order_ids):
    df = pd.DataFrame(image_rows, columns=CHAT_COLS)
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    ca = MagicMock(error="", user=None, named_args={})
    mocker.patch.object(chat_commands, "preprocess_input", return_value=(df.copy(), pd.DataFrame(), ca))
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")
    mocker.patch("src.commands.chat_commands.core_utils.generate_response_headline", return_value="Top Cinco image")
    mocker.patch("src.commands.chat_commands.core_utils.message_id_to_path", side_effect=lambda mid, mt: f"/media/{mid}.jpg")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_media_by_reactions(update, context, MessageType.IMAGE, EmojiType.ALL)

    media_calls = [c for c in mock_send.await_args_list if c.args[2] == MessageType.IMAGE]
    sent_paths = [c.args[4] for c in media_calls]
    assert sent_paths == [f"/media/{mid}.jpg" for mid in expected_order_ids]


def test_preprocess_input_tie_breaks_newest_first(mocker, chat_commands, users_df):
    rows = [
        (10, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "older", None, ["👍", "👍"], [222, 333], "image"),
        (11, pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE), 222, "user_b", "newer", None, ["🔥", "🔥"], [111, 333], "image"),
    ]
    chat_commands.chat_df = pd.DataFrame(rows, columns=CHAT_COLS)
    chat_commands.users_df = users_df
    ca = MagicMock(error="", user=None)
    mocker.patch("src.commands.chat_commands.core_utils.parse_args", return_value=ca)
    mocker.patch("src.commands.chat_commands.stats_utils.filter_by_time_df", side_effect=lambda df, _: df.copy())

    filtered_chat_df, _, _ = chat_commands.preprocess_input(ca, EmojiType.ALL)
    assert filtered_chat_df["message_id"].tolist() == [11, 10]


@pytest.mark.asyncio
async def test_cmd_media_by_reactions_text_filter_handles_none_and_regex_chars(mocker, chat_commands, update, context):
    rows = [
        (1, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "", None, ["👍"], [222], "image"),
        (2, pd.Timestamp("2025-01-10 11:00", tz=TIMEZONE), 222, "user_b", "", "cost ($5+)", ["👍", "🔥"], [111, 333], "image"),
    ]
    df = pd.DataFrame(rows, columns=CHAT_COLS)
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    ca = MagicMock(error="", user=None, named_args={"text": "($5+)"})
    mocker.patch.object(chat_commands, "preprocess_input", return_value=(df.copy(), pd.DataFrame(), ca))
    mocker.patch("src.commands.chat_commands.stats_utils.dt_to_str", return_value="10.01.2025")
    mocker.patch("src.commands.chat_commands.core_utils.generate_response_headline", return_value="Top Cinco image")
    mocker.patch("src.commands.chat_commands.core_utils.message_id_to_path", side_effect=lambda mid, mt: f"/media/{mid}.jpg")
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_media_by_reactions(update, context, MessageType.IMAGE, EmojiType.ALL)

    media_calls = [c for c in mock_send.await_args_list if c.args[2] == MessageType.IMAGE]
    assert [c.args[4] for c in media_calls] == ["/media/2.jpg"]


# ---------------------------------------------------------------------------
# Pure methods
# ---------------------------------------------------------------------------


def test_calculate_fun_metric(chat_commands, chat_df, reactions_df):
    result = chat_commands.calculate_fun_metric(chat_df, reactions_df)

    assert "final_username" in result.columns
    assert "ratio" in result.columns
    assert len(result) > 0
    assert result.iloc[0]["ratio"] > 0


def test_calculate_wholesome_metric(chat_commands, reactions_df):
    result = chat_commands.calculate_wholesome_metric(reactions_df)

    assert "reacting_username" in result.columns
    assert "ratio" in result.columns
    assert len(result) > 0


def test_get_reply_message_type_found(chat_commands):
    result = chat_commands.get_reply_message_type(7)
    assert result == MessageType.VIDEO


def test_get_reply_message_type_not_found(chat_commands):
    result = chat_commands.get_reply_message_type(9999)
    assert result is None


# ---------------------------------------------------------------------------
# update() — incremental merge
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_update_noop_when_no_ids(chat_commands):
    """update() returns immediately without mutating DataFrames when nothing changed, while checking ngram mtimes."""
    original_chat_len = len(chat_commands.chat_df)
    original_reactions_len = len(chat_commands.reactions_df)

    await chat_commands.update()

    assert len(chat_commands.chat_df) == original_chat_len
    assert len(chat_commands.reactions_df) == original_reactions_len
    chat_commands.word_stats.reload_if_changed.assert_called_once()


def test_init_loads_word_stats_read_only(command_logger, job_persistance, bot_state, db, assets):
    with patch("src.commands.chat_commands.WordStats") as ws_cls:
        ChatCommands(command_logger, job_persistance, bot_state, db, assets)
    ws_cls.assert_called_once_with(db, assets, read_only=True)


@pytest.mark.asyncio
async def test_update_merges_new_rows(chat_commands, chat_df, reactions_df):
    """update() replaces rows for changed message IDs, appends new ones, and reloads changed ngrams."""
    new_row_id = 99
    new_chat_row = pd.DataFrame(
        [(new_row_id, pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE), 111, "user_a", "brand new", None, [], [], "text")],
        columns=CHAT_COLS,
    )
    new_reaction_row = pd.DataFrame(
        [(new_row_id, pd.Timestamp("2025-01-12 10:01", tz=TIMEZONE), "user_a", "user_b", "brand new", "👍")],
        columns=REACTIONS_COLS,
    )

    # Inject synthetic data into FakeDB so load_rows_by_message_ids returns it
    chat_commands.db._tables[Table.CLEANED_CHAT_HISTORY] = pd.concat([chat_df, new_chat_row], ignore_index=True)
    chat_commands.db._tables[Table.REACTIONS] = pd.concat([reactions_df, new_reaction_row], ignore_index=True)
    chat_commands.db._pending_ids = [new_row_id]

    with patch("src.commands.chat_commands.WordStats") as ws_cls:
        await chat_commands.update()

    ws_cls.assert_not_called()
    chat_commands.word_stats.reload_if_changed.assert_called_once()
    assert new_row_id in chat_commands.chat_df["message_id"].values
    assert new_row_id in chat_commands.reactions_df["message_id"].values
    # Existing rows should still be present
    assert 1 in chat_commands.chat_df["message_id"].values
    assert chat_commands.db._pending_ids == []


@pytest.mark.asyncio
async def test_update_triggers_full_reload_above_threshold(monkeypatch, chat_commands, chat_df):
    monkeypatch.setattr("src.commands.chat_commands.INCREMENTAL_RELOAD_THRESHOLD", 2)
    new_rows = pd.DataFrame(
        [
            (101, pd.Timestamp("2025-01-12 10:00", tz=TIMEZONE), 111, "user_a", "m101", None, [], [], "text"),
            (102, pd.Timestamp("2025-01-12 10:01", tz=TIMEZONE), 111, "user_a", "m102", None, [], [], "text"),
        ],
        columns=CHAT_COLS,
    )
    chat_commands.db._tables[Table.CLEANED_CHAT_HISTORY] = pd.concat([chat_df, new_rows], ignore_index=True)
    chat_commands.db._pending_ids = [101, 102]
    chat_commands.db.load_rows_by_message_ids = MagicMock(side_effect=AssertionError("Should use full load_table"))

    await chat_commands.update()

    assert 101 in chat_commands.chat_df["message_id"].values
    assert 102 in chat_commands.chat_df["message_id"].values
    assert chat_commands.db._pending_ids == []


@pytest.mark.asyncio
async def test_update_preserves_pending_ids_on_load_failure(chat_commands):
    chat_commands.db._pending_ids = [101]
    chat_commands.db.load_rows_by_message_ids = MagicMock(side_effect=RuntimeError("db read failed"))

    await chat_commands.update()

    assert chat_commands.db._pending_ids == [101]


@pytest.mark.asyncio
async def test_update_skips_when_lock_already_held(chat_commands):
    chat_commands.db._pending_ids = [101]
    chat_commands.db.get_updated_message_ids = MagicMock(return_value=[101])

    async with chat_commands._update_lock:
        await chat_commands.update()

    chat_commands.db.get_updated_message_ids.assert_not_called()
    assert chat_commands.db._pending_ids == [101]


@pytest.mark.asyncio
async def test_cmd_recap_defaults_to_year_and_saves_session(mocker, chat_commands, update, context):
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)
    context.args = []

    await chat_commands.cmd_recap(update, context, EmojiType.ALL)

    mock_send.assert_awaited_once()
    call_kwargs = mock_send.call_args
    assert call_kwargs.args[2] == MessageType.TEXT
    assert "Top Recap" in call_kwargs.args[3]
    assert "by monthly" in call_kwargs.args[3]
    assert call_kwargs.kwargs["reply_markup"] is not None
    chat_commands.bot_state.save_recap_session.assert_called_once()


@pytest.mark.asyncio
async def test_cmd_recap_invalid_by_flag_sends_error(mocker, chat_commands, update, context):
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)
    context.args = ["week", "--by", "invalid"]

    await chat_commands.cmd_recap(update, context, EmojiType.ALL)

    mock_send.assert_awaited_once()
    assert "Invalid --by value" in mock_send.call_args.args[3]
    chat_commands.bot_state.save_recap_session.assert_not_called()


@pytest.mark.asyncio
async def test_btn_recap_callback_switches_tab_sort_and_handles_expiry(mocker, chat_commands, update, context):
    from src.models.data.recap import RecapGranularity, RecapSortOrder, RecapTab, build_recap_session

    df = chat_commands.chat_df.copy()
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past year)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.MONTH,
        chat_id=-100123,
    )
    chat_commands.bot_state.get_recap_session.return_value = session

    query = MagicMock()
    query.data = f"recap:{session.session_id}:tab:text"
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    update.callback_query = query

    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.TEXT
    query.edit_message_text.assert_awaited_once()
    query.answer.assert_awaited_once()

    query.data = f"recap:{session.session_id}:sort:top"
    query.edit_message_text.reset_mock()
    query.answer.reset_mock()
    await chat_commands.btn_recap_callback(update, context)
    assert session.sort_order == RecapSortOrder.TOP_REACTIONS
    query.edit_message_text.assert_awaited_once()

    chat_commands.bot_state.get_recap_session.return_value = None
    query.answer.reset_mock()
    await chat_commands.btn_recap_callback(update, context)
    query.answer.assert_awaited_once_with("This recap has expired. Run /recap again.")


@pytest.mark.asyncio
async def test_btn_recap_callback_single_message_media_navigation_and_return_to_text(tmp_path, mocker, chat_commands, update, context):
    from src.models.data.recap import RecapGranularity, RecapSortOrder, RecapTab, build_recap_session

    img1 = tmp_path / "1.jpg"
    img2 = tmp_path / "2.jpg"
    img1.write_bytes(b"img1")
    img2.write_bytes(b"img2")
    mocker.patch(
        "src.models.data.recap.core_utils.message_id_to_path",
        side_effect=lambda mid, _: str(img1) if mid == "10" else str(img2),
    )
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    df = pd.DataFrame(
        [
            (10, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "m1", None, ["👍"], [222], "image"),
            (20, pd.Timestamp("2025-02-10 10:00", tz=TIMEZONE), 222, "user_b", "m2", None, ["🔥", "🔥"], [111, 333], "image"),
        ],
        columns=CHAT_COLS,
    )
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past year)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.MONTH,
        chat_id=-100123,
    )
    chat_commands.bot_state.get_recap_session.return_value = session

    query = MagicMock()
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    query.edit_message_media = AsyncMock()
    query.message = MagicMock()
    query.message.delete = AsyncMock()
    update.callback_query = query

    # Text -> Media: sends media and deletes old text message
    query.data = f"recap:{session.session_id}:tab:images"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.IMAGES
    assert session.is_media_message is True
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.IMAGE
    assert "1/2 · Jan 2025" in mock_send.call_args.args[3]
    assert "(🖼 Meme)" not in mock_send.call_args.args[3]
    query.message.delete.assert_awaited_once()

    # Media -> Media (Prev/Next): edits in-place without sending a new message
    mock_send.reset_mock()
    query.message.delete.reset_mock()
    query.data = f"recap:{session.session_id}:media:1"
    await chat_commands.btn_recap_callback(update, context)
    mock_send.assert_not_awaited()
    query.edit_message_media.assert_awaited_once()

    # Sort while in media tab edits media in-place
    query.edit_message_media.reset_mock()
    query.data = f"recap:{session.session_id}:sort:top"
    await chat_commands.btn_recap_callback(update, context)
    assert session.sort_order == RecapSortOrder.TOP_REACTIONS
    query.edit_message_media.assert_awaited_once()

    # Media -> Text (All): sends text and deletes old media message
    query.data = f"recap:{session.session_id}:tab:all"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.ALL
    assert session.is_media_message is False
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.TEXT
    query.message.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_cmd_recap_sad_mode_uses_negative_headline(mocker, chat_commands, update, context):
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)
    context.args = ["total"]

    await chat_commands.cmd_recap(update, context, EmojiType.NEGATIVE)

    mock_send.assert_awaited_once()
    assert "Top Sad Recap" in mock_send.call_args.args[3]


@pytest.mark.asyncio
async def test_btn_recap_callback_audio_gif_tabs_and_mixed_media_fallback(tmp_path, mocker, chat_commands, update, context):
    import telegram

    from src.models.data.recap import RecapGranularity, RecapTab, build_recap_session

    img = tmp_path / "10.jpg"
    gif = tmp_path / "20.mp4"
    aud = tmp_path / "30.ogg"
    for p in (img, gif, aud):
        p.write_bytes(b"data")

    path_map = {"10": str(img), "20": str(gif), "30": str(aud)}
    mocker.patch(
        "src.models.data.recap.core_utils.message_id_to_path",
        side_effect=lambda mid, _: path_map.get(mid),
    )
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    df = pd.DataFrame(
        [
            (10, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "m1", None, ["👍"], [222], "image"),
            (20, pd.Timestamp("2025-02-10 10:00", tz=TIMEZONE), 222, "user_b", "", None, ["😂"], [111], "gif"),
            (30, pd.Timestamp("2025-03-10 10:00", tz=TIMEZONE), 333, "user_c", "", None, ["🎵", "🔥"], [111, 222], "audio"),
        ],
        columns=CHAT_COLS,
    )
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past year)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.MONTH,
        chat_id=-100123,
    )
    chat_commands.bot_state.get_recap_session.return_value = session

    query = MagicMock()
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    query.edit_message_media = AsyncMock(side_effect=telegram.error.BadRequest("Type mismatch"))
    query.message = MagicMock()
    query.message.delete = AsyncMock()
    update.callback_query = query

    # Text -> GIFs replaces text message with GIF
    query.data = f"recap:{session.session_id}:tab:gifs"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.GIFS
    assert session.is_media_message is True
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.GIF
    query.message.delete.assert_awaited_once()

    # GIFs -> Audio tries in-place edit_message_media, falls back to send + delete on BadRequest
    mock_send.reset_mock()
    query.message.delete.reset_mock()
    query.data = f"recap:{session.session_id}:tab:audio"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.AUDIO
    assert session.is_media_message is True
    query.edit_message_media.assert_awaited_once()
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.AUDIO
    assert "1/1 · Mar 2025" in mock_send.call_args.args[3]
    query.message.delete.assert_awaited_once()

    # Audio -> empty Videos tab falls back to text message and deletes audio message
    mock_send.reset_mock()
    query.message.delete.reset_mock()
    query.data = f"recap:{session.session_id}:tab:videos"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.VIDEOS
    assert session.is_media_message is False
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.TEXT
    assert "No reacted items found" in mock_send.call_args.args[3]
    query.message.delete.assert_awaited_once()


@pytest.mark.asyncio
async def test_btn_recap_callback_auto_shows_and_updates_viewer_across_media_tabs(tmp_path, mocker, chat_commands, update, context):
    from src.models.data.recap import RecapGranularity, RecapTab, build_recap_session

    img = tmp_path / "10.jpg"
    vid = tmp_path / "20.mp4"
    img.write_bytes(b"img")
    vid.write_bytes(b"vid")
    mocker.patch(
        "src.models.data.recap.core_utils.message_id_to_path",
        side_effect=lambda mid, _: str(img) if mid == "10" else str(vid),
    )
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    df = pd.DataFrame(
        [
            (10, pd.Timestamp("2025-01-10 10:00", tz=TIMEZONE), 111, "user_a", "m1", None, ["👍"], [222], "image"),
            (20, pd.Timestamp("2025-02-10 10:00", tz=TIMEZONE), 222, "user_b", "v1", None, ["🔥"], [111], "video"),
            (30, pd.Timestamp("2025-03-10 10:00", tz=TIMEZONE), 333, "user_c", "hi", None, ["❤️"], [111], "text"),
        ],
        columns=CHAT_COLS,
    )
    df["reactions_num"] = df["reaction_emojis"].apply(len)
    session = build_recap_session(
        filtered_df=df,
        headline="Top Recap (past year)",
        emoji_type=EmojiType.ALL,
        granularity=RecapGranularity.MONTH,
        chat_id=-100123,
    )
    chat_commands.bot_state.get_recap_session.return_value = session

    query = MagicMock()
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    query.edit_message_media = AsyncMock()
    query.message = MagicMock()
    query.message.delete = AsyncMock()
    update.callback_query = query

    # Text -> Text edits in-place
    query.data = f"recap:{session.session_id}:tab:text"
    await chat_commands.btn_recap_callback(update, context)
    mock_send.assert_not_awaited()
    query.edit_message_text.assert_awaited_once()
    assert session.is_media_message is False

    # Text -> Images replaces message with image
    query.data = f"recap:{session.session_id}:tab:images"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.IMAGES
    assert session.is_media_message is True
    mock_send.assert_awaited_once()
    assert mock_send.call_args.args[2] == MessageType.IMAGE
    query.message.delete.assert_awaited_once()

    # Images -> Videos edits the same media message in-place without sending a duplicate
    mock_send.reset_mock()
    query.message.delete.reset_mock()
    query.data = f"recap:{session.session_id}:tab:videos"
    await chat_commands.btn_recap_callback(update, context)
    assert session.active_tab == RecapTab.VIDEOS
    assert session.is_media_message is True
    mock_send.assert_not_awaited()
    query.edit_message_media.assert_awaited_once()
    query.message.delete.assert_not_awaited()

    # Missing file on disk during media navigation answers with notice and keeps message intact
    mocker.patch("src.models.data.recap.build_input_media", side_effect=FileNotFoundError("gone"))
    query.answer.reset_mock()
    query.data = f"recap:{session.session_id}:media:0"
    await chat_commands.btn_recap_callback(update, context)
    query.answer.assert_awaited_once_with("Media file is no longer available on disk.")
    query.message.delete.assert_not_awaited()


def _threaded_chat_and_reactions():
    chat = pd.DataFrame(
        [
            (1, pd.Timestamp("2025-01-02 10:00", tz=TIMEZONE), 111, "user_a", "old pre-topic", None, ["👍"], [222], "text", pd.NA),
            (
                2,
                pd.Timestamp("2025-01-06 10:00", tz=TIMEZONE),
                111,
                "user_a",
                "general hello",
                None,
                ["👍", "😂"],
                [222, 333],
                "text",
                pd.NA,
            ),
            (3, pd.Timestamp("2025-01-06 11:00", tz=TIMEZONE), 222, "user_b", "gry match", None, ["👍"], [111], "text", 10),
            (4, pd.Timestamp("2025-01-06 12:00", tz=TIMEZONE), 111, "user_a", "/spamchart", None, ["😂"], [222], "text", 10),
            (5, pd.Timestamp("2025-01-07 10:00", tz=TIMEZONE), 333, "user_c", "dank meme", None, ["❤️", "👍"], [111, 222], "text", 20),
            (6, pd.Timestamp("2025-01-07 11:00", tz=TIMEZONE), 222, "user_b", "another meme", None, [], [], "image", 20),
        ],
        columns=[*CHAT_COLS, "thread_id"],
    )
    reactions = pd.DataFrame(
        [
            (1, pd.Timestamp("2025-01-02 10:05", tz=TIMEZONE), "user_a", "user_b", "old pre-topic", "👍"),
            (2, pd.Timestamp("2025-01-06 10:05", tz=TIMEZONE), "user_a", "user_b", "general hello", "👍"),
            (2, pd.Timestamp("2025-01-06 10:06", tz=TIMEZONE), "user_a", "user_c", "general hello", "😂"),
            (3, pd.Timestamp("2025-01-06 11:05", tz=TIMEZONE), "user_b", "user_a", "gry match", "👍"),
            (4, pd.Timestamp("2025-01-06 12:05", tz=TIMEZONE), "user_a", "user_b", "/spamchart", "😂"),
            (5, pd.Timestamp("2025-01-07 10:05", tz=TIMEZONE), "user_c", "user_a", "dank meme", "❤️"),
            (5, pd.Timestamp("2025-01-07 10:06", tz=TIMEZONE), "user_c", "user_b", "dank meme", "👍"),
        ],
        columns=REACTIONS_COLS,
    )
    return chat, reactions


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("args", "expected_selected", "expected_explicit", "expected_total_msgs"),
    [
        pytest.param([], {"Pre-topics", "General", "🎮 Gry", "🔥 Memy"}, False, 6, id="all_topics"),
        pytest.param(["@user_a"], {"Pre-topics", "General", "🎮 Gry"}, False, 3, id="filtered_by_user"),
        pytest.param(["--topici", "gry"], {"🎮 Gry"}, True, 2, id="single_topic_still_topic_grouped"),
        pytest.param(["--topici", "gry,memy", "-nc"], {"🎮 Gry", "🔥 Memy"}, True, 3, id="two_topics_and_nocmd"),
        pytest.param(["--nocmd"], {"Pre-topics", "General", "🎮 Gry", "🔥 Memy"}, False, 5, id="nocmd_excludes_slash_commands"),
    ],
)
async def test_cmd_topicispamchart_variants(
    mocker, chat_commands, update, context, args, expected_selected, expected_explicit, expected_total_msgs
):
    chat_df, reactions_df = _threaded_chat_and_reactions()
    chat_commands.chat_df = chat_df
    chat_commands.reactions_df = reactions_df
    context.args = args

    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await chat_commands.cmd_topicispamchart(update, context)

    mock_plot.assert_called_once()
    plot_df = mock_plot.call_args.args[0]
    selected = set(mock_plot.call_args.args[1])
    grouping_col = mock_plot.call_args.args[2]
    assert grouping_col == "topic_name"
    assert selected == expected_selected
    assert mock_plot.call_args.kwargs["explicit_users"] is expected_explicit
    assert int(plot_df["message_count"].sum()) == expected_total_msgs


@pytest.mark.asyncio
async def test_cmd_topicispamchart_invalid_view_and_unknown_topic(mocker, chat_commands, update, context):
    chat_df, reactions_df = _threaded_chat_and_reactions()
    chat_commands.chat_df = chat_df
    chat_commands.reactions_df = reactions_df
    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")

    context.args = ["--view", "bogus"]
    await chat_commands.cmd_topicispamchart(update, context)
    mock_plot.assert_not_called()
    assert "Invalid --view value" in sent_text(context)

    context.args = ["--topici", "does_not_exist"]
    await chat_commands.cmd_topicispamchart(update, context)
    mock_plot.assert_not_called()
    assert "Unknown topic(s)" in sent_text(context)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method_name", "args", "expected_grouping_col", "expected_selected"),
    [
        pytest.param(
            "cmd_spamchart", ["--topici"], "topic_name", {"Pre-topics", "General", "🎮 Gry", "🔥 Memy"}, id="spamchart_bare_topici"
        ),
        pytest.param(
            "cmd_spamchart",
            ["--topici", "gry"],
            "final_username",
            {"user_a", "user_b", "user_c"},
            id="spamchart_single_topic_groups_by_user",
        ),
        pytest.param(
            "cmd_spamchart", ["--topici", "gry,memy"], "topic_name", {"🎮 Gry", "🔥 Memy"}, id="spamchart_two_topics_groups_by_topic"
        ),
        pytest.param("cmd_funchart", ["--topici"], "topic_name", {"Pre-topics", "General", "🎮 Gry", "🔥 Memy"}, id="funchart_bare_topici"),
        pytest.param(
            "cmd_funchart", ["--topici", "gry"], "final_username", {"user_a", "user_b", "user_c"}, id="funchart_single_topic_groups_by_user"
        ),
        pytest.param(
            "cmd_likechart", ["--topici", "gry,memy"], "topic_name", {"🎮 Gry", "🔥 Memy"}, id="likechart_two_topics_groups_by_topic"
        ),
        pytest.param(
            "cmd_likechart",
            ["--topici", "gry"],
            "reacted_to_username",
            {"user_a", "user_b", "user_c"},
            id="likechart_single_topic_groups_by_user",
        ),
        pytest.param(
            "cmd_monologuechart",
            ["--topici", "-a"],
            "topic_name",
            {"Pre-topics", "General", "🎮 Gry", "🔥 Memy"},
            id="monologuechart_bare_topici",
        ),
        pytest.param(
            "cmd_monologuechart",
            ["--topici", "gry"],
            "final_username",
            {"user_a", "user_b", "user_c"},
            id="monologuechart_single_topic_groups_by_user",
        ),
    ],
)
async def test_chart_commands_topici_grouping_behavior(
    mocker, chat_commands, update, context, method_name, args, expected_grouping_col, expected_selected
):
    chat_df, reactions_df = _threaded_chat_and_reactions()
    chat_commands.chat_df = chat_df
    chat_commands.reactions_df = reactions_df
    context.args = args

    mock_plot = mocker.patch("src.commands.chat_commands.charts.generate_plot", return_value="/fake/chart.png")
    mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    await getattr(chat_commands, method_name)(update, context)

    mock_plot.assert_called_once()
    assert mock_plot.call_args.args[2] == expected_grouping_col
    assert set(mock_plot.call_args.args[1]) == expected_selected


@pytest.mark.asyncio
async def test_cmd_fun_with_topici_and_nocmd(chat_commands, update, context):
    chat_df, reactions_df = _threaded_chat_and_reactions()
    chat_commands.chat_df = chat_df
    chat_commands.reactions_df = reactions_df

    # Bare --topici groups by topic
    context.args = ["--topici", "-nc"]
    await chat_commands.cmd_fun(update, context)
    text = sent_text(context)
    assert "🎮 Gry" in text
    assert "🔥 Memy" in text
    assert "no cmds" in text

    # Single topic groups by user (only users active in 🎮 Gry without commands -> user_b)
    context.args = ["--topici", "gry", "--nocmd"]
    await chat_commands.cmd_fun(update, context)
    text_single = sent_text(context)
    assert "user\\_b" in text_single or "user_b" in text_single
    assert "user\\_a" not in text_single and "user_a" not in text_single


@pytest.mark.asyncio
async def test_filter_only_commands_with_topici_and_nocmd(mocker, chat_commands, update, context):
    chat_df, reactions_df = _threaded_chat_and_reactions()
    chat_commands.chat_df = chat_df
    chat_commands.reactions_df = reactions_df
    mock_send = mocker.patch("src.commands.chat_commands.core_utils.send_message", new_callable=AsyncMock)

    # Bare --topici on cmd_messages_by_reactions uses current thread_id (10 -> 🎮 Gry)
    update.message.message_thread_id = 10
    context.args = ["--topici", "--nocmd"]
    await chat_commands.cmd_messages_by_reactions(update, context)
    msg_text = mock_send.call_args.args[3]
    assert "gry match" in msg_text
    assert "/spamchart" not in msg_text
    assert "dank meme" not in msg_text

    # Explicit --topic on cmd_summary also filters shifted_chat_df
    update.message.message_thread_id = None
    context.args = ["--topic", "memy", "-nc"]
    mock_summary = mocker.patch("src.commands.chat_commands.chat_summary.generate_chat_summary", return_value=("ok", "/fake/sum.png"))
    await chat_commands.cmd_summary(update, context)
    mock_summary.assert_called_once()
    filtered_chat_arg = mock_summary.call_args.args[0]
    shifted_chat_arg = mock_summary.call_args.args[2]
    assert set(filtered_chat_arg["message_id"]) == {5, 6}
    assert set(shifted_chat_arg["message_id"]).issubset({5, 6})

    # Bare --topici on cmd_wholesome filters to current thread (None -> General)
    context.args = ["--topici"]
    await chat_commands.cmd_wholesome(update, context)
    wholesome_text = mock_send.call_args.args[3]
    assert r"\[topic\: General\]" in wholesome_text

    # Explicit --topici on cmd_recap filters session messages
    context.args = ["--topici", "gry", "--nocmd"]
    await chat_commands.cmd_recap(update, context)
    recap_text = mock_send.call_args.args[3]
    assert "🎮 Gry" in recap_text

    # Explicit --topici on cmd_last_messages
    context.args = ["--topici", "gry", "--nocmd", "@user_b", "5"]
    await chat_commands.cmd_last_messages(update, context)
    assert "gry match" in mock_send.call_args.args[3]

    # Explicit --topici on cmd_relationship_graph
    context.args = ["--topici", "memy"]
    mock_graph = mocker.patch("src.commands.chat_commands.charts.create_bidirectional_relationship_graph", return_value="/fake/g.png")
    await chat_commands.cmd_relationship_graph(update, context)
    mock_graph.assert_called_once()
    assert set(mock_graph.call_args.args[0]["message_id"]) == {5}


@pytest.mark.asyncio
async def test_chat_commands_update_reloads_topics(chat_commands, db):
    new_topics = pd.DataFrame(
        [
            {"thread_id": 1, "title": "General", "created_at": pd.Timestamp("2025-01-01 00:00", tz=TIMEZONE), "is_general": True},
            {"thread_id": 10, "title": "Renamed Gry", "created_at": pd.Timestamp("2025-01-05 00:00", tz=TIMEZONE), "is_general": False},
        ]
    )
    db._tables[Table.TOPICS] = new_topics

    await chat_commands.update()

    assert "Renamed Gry" in chat_commands.topics_df["title"].tolist()
