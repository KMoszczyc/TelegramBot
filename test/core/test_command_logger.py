import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.config.enums import DBSaveMode, Table
from src.core.command_logger import CommandLogger, canonicalize_command_name, serialize_command_params
from src.models.data.command_args import CommandArgs
from src.stats.utils import get_dt_now


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("bet", "bet"),
        ("/bet", "bet"),
        ("GUESS_CITY", "guesscity"),
        ("/guess_flag", "guessflag"),
        ("guess_capital", "guesscapital"),
        ("guess_top_countries", "guesstopcountries"),
        ("guess_top_cities", "guesstopcities"),
        ("topcities", "guesstopcities"),
        ("rewind", "recap"),
        ("relationshipgraph", "relgraph"),
    ],
)
def test_canonicalize_command_name(raw_name, expected):
    assert canonicalize_command_name(raw_name) == expected


@pytest.mark.parametrize(
    ("cmd", "args", "expected"),
    [
        ("bet", ["red", "all"], json.dumps({"args": ["red", "all"]}, ensure_ascii=False)),
        ("/guess_city", ["--country", "PL"], json.dumps({"args": ["--country", "PL"]}, ensure_ascii=False)),
        ("poker", ["1000"], json.dumps({"args": ["1000"]}, ensure_ascii=False)),
        ("spamchart", ["month"], None),
        ("commandschart", ["1w"], None),
        ("bet", [], None),
        ("bet", None, None),
    ],
)
def test_serialize_command_params(cmd, args, expected):
    assert serialize_command_params(cmd, args) == expected


def _make_mock_db(initial_df=None):
    db = MagicMock()
    db.load_table.return_value = initial_df
    return db


@pytest.mark.asyncio
async def test_count_command_updates_memory_and_persists_fields():
    db = _make_mock_db(None)
    logger = CommandLogger(bot_state=MagicMock(), db=db)
    assert logger.command_usage_df.empty
    assert logger.commands == []

    handler = AsyncMock(return_value="ok")
    wrapped = logger.count_command("guess_city")(handler)

    update = SimpleNamespace(
        effective_user=SimpleNamespace(id=123),
        message=SimpleNamespace(message_thread_id=42),
    )
    context = SimpleNamespace(args=["--country", "PL"])

    before = get_dt_now()
    result = await wrapped(update, context)
    after = get_dt_now()

    assert result == "ok"
    assert len(logger.command_usage_df) == 1
    row = logger.command_usage_df.iloc[0]
    assert row["user_id"] == 123
    assert row["command_name"] == "guesscity"
    assert row["params"] == json.dumps({"args": ["--country", "PL"]})
    assert row["thread_id"] == 42
    # Timestamp must be timezone-aware and fall within execution window (no +1h/+2h shift).
    assert row["timestamp"].tz is not None
    assert before <= row["timestamp"].to_pydatetime() <= after
    assert "guesscity" in logger.commands

    db.save_dataframe.assert_called_once()
    saved_df, table, mode = db.save_dataframe.call_args.args
    assert table == Table.COMMANDS_USAGE
    assert mode == DBSaveMode.APPEND
    assert len(saved_df) == 1


@pytest.mark.asyncio
async def test_count_command_skips_logging_on_exception():
    db = _make_mock_db(None)
    logger = CommandLogger(bot_state=MagicMock(), db=db)

    handler = AsyncMock(side_effect=RuntimeError("boom"))
    wrapped = logger.count_command("bet")(handler)

    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=SimpleNamespace(message_thread_id=None))
    context = SimpleNamespace(args=["red", "10"])

    with pytest.raises(RuntimeError, match="boom"):
        await wrapped(update, context)

    assert logger.command_usage_df.empty
    db.save_dataframe.assert_not_called()


def test_preprocess_data_aligns_usernames_and_normalizes_aliases():
    ts = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    initial_df = pd.DataFrame(
        [
            {"timestamp": ts, "user_id": 1, "command_name": "relationshipgraph", "params": None, "thread_id": None},
            {"timestamp": ts, "user_id": 2, "command_name": "relgraph", "params": None, "thread_id": None},
        ],
        index=[10, 25],  # deliberately non-contiguous index
    )
    users_df = pd.DataFrame(
        {"final_username": ["alice", "bob"]},
        index=pd.Index([1, 2], name="user_id"),
    )
    logger = CommandLogger(bot_state=MagicMock(), db=_make_mock_db(initial_df))
    args = CommandArgs(named_args={"command": "relationshipgraph"})

    result = logger.preprocess_data(users_df, args)
    assert len(result) == 2
    assert set(result["username"]) == {"alice", "bob"}
    assert set(result["command_name"]) == {"relgraph"}
