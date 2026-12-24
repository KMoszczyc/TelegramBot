import json
import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from src.config.constants import TIMEZONE
from src.config.enums import Table
from src.models.data.command_backfill import (
    DEFAULT_BOT_USERNAMES,
    REGISTERED_COMMANDS,
    backfill_commands_usage,
    detect_shifted_timestamps,
    extract_chat_commands,
    find_existing_rows_to_enrich,
    find_missing_command_rows,
    parse_chat_command,
)
from src.models.db.db import DB


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("/bet red all", ("bet", ["red", "all"], "ok")),
        ("/betleaderboard@OzajaszBot", ("betleaderboard", [], "ok")),
        ("/guess_city --country PL", ("guesscity", ["--country", "PL"], "ok")),
        ("/relationshipgraph", ("relgraph", [], "ok")),
        ("/bet@OtherBot red 10", ("", [], "other_bot")),
        ("/notarealcmd 123", ("", [], "unknown")),
        ("hello world", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_chat_command(text, expected):
    assert parse_chat_command(text, REGISTERED_COMMANDS, bot_usernames=DEFAULT_BOT_USERNAMES) == expected


@pytest.mark.parametrize(
    ("offset_seconds", "should_detect"),
    [
        (0, False),
        (3600, True),
        (3605, True),
        (7200, True),
        (7194, True),
        (1800, False),
    ],
)
def test_detect_shifted_timestamps(offset_seconds, should_detect):
    chat_ts = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    chat_df = pd.DataFrame([{"timestamp": chat_ts, "user_id": 1, "command_name": "bet", "params": None, "thread_id": None}])
    existing_df = pd.DataFrame(
        [{"id": 99, "timestamp": chat_ts + pd.Timedelta(seconds=offset_seconds), "user_id": 1, "command_name": "bet"}]
    )

    fixes = detect_shifted_timestamps(existing_df, chat_df, tolerance_seconds=10)
    assert bool(fixes) is should_detect
    if should_detect:
        row_id, _old, new_ts = fixes[0]
        assert row_id == 99
        assert new_ts == chat_ts


def test_find_missing_command_rows_handles_shifted_and_rapid_duplicates():
    base = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    chat_cmds = pd.DataFrame(
        [
            {"timestamp": base, "user_id": 1, "command_name": "bet", "params": json.dumps({"args": ["red", "10"]}), "thread_id": 5},
            {
                "timestamp": base + pd.Timedelta(seconds=2),
                "user_id": 1,
                "command_name": "bet",
                "params": json.dumps({"args": ["black", "20"]}),
                "thread_id": 5,
            },
        ]
    )
    # Only ONE shifted row exists in commands_usage; the second rapid command must still be detected as missing.
    existing = pd.DataFrame([{"timestamp": base + pd.Timedelta(hours=1, seconds=1), "user_id": 1, "command_name": "bet"}])

    missing = find_missing_command_rows(chat_cmds, existing, tolerance_seconds=10, check_shifted_windows=True)
    assert len(missing) == 1
    assert missing.iloc[0]["params"] == json.dumps({"args": ["black", "20"]})


def test_extract_chat_commands_filters_and_serializes_allowlist():
    ts = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    chat_df = pd.DataFrame(
        [
            {"timestamp": ts, "user_id": 1, "text": "/bet red all", "thread_id": 10},
            {"timestamp": ts, "user_id": 1, "text": "/spamchart month", "thread_id": 10},
            {"timestamp": ts, "user_id": 1, "text": "/foo@SomeOtherBot", "thread_id": None},
            {"timestamp": ts, "user_id": 1, "text": "/unknowncmd", "thread_id": None},
        ]
    )
    extracted, skipped_unknown, skipped_other_bot = extract_chat_commands(chat_df, REGISTERED_COMMANDS)
    assert len(extracted) == 2
    assert skipped_unknown == 1
    assert skipped_other_bot == 1
    assert extracted.loc[extracted["command_name"] == "bet", "params"].iloc[0] == json.dumps({"args": ["red", "all"]})
    assert pd.isna(extracted.loc[extracted["command_name"] == "spamchart", "params"].iloc[0])


def _create_temp_db(tmp_path: Path) -> DB:
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    schema_sql = Path("src/models/db/schema.sql").read_text(encoding="utf-8")
    conn.executescript(schema_sql)
    conn.commit()

    db = object.__new__(DB)
    db.conn = conn
    return db


def test_backfill_commands_usage_dry_run_apply_and_idempotency(tmp_path):
    db = _create_temp_db(tmp_path)
    base = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    shifted = base + pd.Timedelta(hours=1)

    db.conn.execute(
        "INSERT INTO cleaned_chat_history (message_id, timestamp, user_id, final_username, text, reaction_emojis, reaction_user_ids, message_type, thread_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (1, base.isoformat(), 10, "alice", "/bet red 100", "[]", "[]", "text", 7),
    )
    db.conn.execute(
        "INSERT INTO cleaned_chat_history (message_id, timestamp, user_id, final_username, text, reaction_emojis, reaction_user_ids, message_type, thread_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (2, (base + pd.Timedelta(minutes=5)).isoformat(), 10, "alice", "/spamchart month", "[]", "[]", "text", 7),
    )
    db.conn.execute(
        "INSERT INTO commands_usage (timestamp, user_id, command_name) VALUES (?, ?, ?)",
        (shifted.isoformat(), 10, "bet"),
    )
    db.conn.execute(
        "INSERT INTO commands_usage (timestamp, user_id, command_name) VALUES (?, ?, ?)",
        ((base - pd.Timedelta(days=1)).isoformat(), 10, "relationshipgraph"),
    )
    db.conn.commit()

    dry = backfill_commands_usage(db, REGISTERED_COMMANDS, dry_run=True, fix_shifted_timestamps=True, normalize_aliases=True)
    assert dry.chat_commands_found == 2
    assert dry.shifted_rows_found == 1
    assert dry.shifted_rows_fixed == 0
    assert dry.alias_rows_found == 1
    assert dry.existing_rows_to_enrich == 1
    assert dry.existing_rows_enriched == 0
    assert dry.rows_to_insert == 1
    assert dry.rows_inserted == 0
    assert db.count_rows(Table.COMMANDS_USAGE) == 2

    applied = backfill_commands_usage(db, REGISTERED_COMMANDS, dry_run=False, fix_shifted_timestamps=True, normalize_aliases=True)
    assert applied.shifted_rows_fixed == 1
    assert applied.alias_rows_normalized == 1
    assert applied.existing_rows_enriched == 1
    assert applied.rows_inserted == 1
    assert db.count_rows(Table.COMMANDS_USAGE) == 3

    loaded = db.load_table(Table.COMMANDS_USAGE)
    assert "relationshipgraph" not in loaded["command_name"].values
    assert "relgraph" in loaded["command_name"].values
    bet_row = loaded[loaded["command_name"] == "bet"].iloc[0]
    assert bet_row["params"] == json.dumps({"args": ["red", "100"]})
    assert bet_row["thread_id"] == 7

    # Second run must be a no-op (idempotent).
    rerun = backfill_commands_usage(db, REGISTERED_COMMANDS, dry_run=False, fix_shifted_timestamps=True, normalize_aliases=True)
    assert rerun.shifted_rows_found == 0
    assert rerun.alias_rows_found == 0
    assert rerun.existing_rows_to_enrich == 0
    assert rerun.existing_rows_enriched == 0
    assert rerun.rows_to_insert == 0
    assert rerun.rows_inserted == 0
    db.conn.close()


@pytest.mark.parametrize(
    ("ex_params", "ex_thread", "chat_params", "chat_thread", "offset_hours", "expected"),
    [
        pytest.param(None, None, '{"args": ["red", "10"]}', 5, 0, [(1, '{"args": ["red", "10"]}', 5)], id="fills_both_nulls"),
        pytest.param(None, 99, '{"args": ["red", "10"]}', 5, 0, [(1, '{"args": ["red", "10"]}', None)], id="preserves_existing_thread"),
        pytest.param('{"args": ["old"]}', None, '{"args": ["new"]}', 5, 0, [(1, None, 5)], id="preserves_existing_params"),
        pytest.param('{"args": ["old"]}', 99, '{"args": ["new"]}', 5, 0, [], id="skips_when_both_present"),
        pytest.param(None, None, None, None, 0, [], id="skips_when_chat_has_nothing"),
        pytest.param(None, None, '{"args": ["red", "10"]}', 5, 1, [(1, '{"args": ["red", "10"]}', 5)], id="matches_shifted_1h"),
    ],
)
def test_find_existing_rows_to_enrich(ex_params, ex_thread, chat_params, chat_thread, offset_hours, expected):
    base = pd.Timestamp("2026-12-01 12:00:00", tz=TIMEZONE)
    existing = pd.DataFrame(
        [
            {
                "id": 1,
                "timestamp": base + pd.Timedelta(hours=offset_hours),
                "user_id": 10,
                "command_name": "bet",
                "params": ex_params,
                "thread_id": ex_thread,
            }
        ]
    )
    chat_cmds = pd.DataFrame(
        [
            {
                "timestamp": base,
                "user_id": 10,
                "command_name": "bet",
                "params": chat_params,
                "thread_id": chat_thread,
            }
        ]
    )
    assert find_existing_rows_to_enrich(existing, chat_cmds, tolerance_seconds=10, check_shifted_windows=True) == expected


def test_mixed_iso8601_timestamp_precisions_load_and_backfill(tmp_path):
    """Mixed whole-second (from chat_history) and microsecond (from decorator) ISO timestamps must parse cleanly."""
    db = _create_temp_db(tmp_path)
    db.conn.execute(
        "INSERT INTO commands_usage (timestamp, user_id, command_name) VALUES (?, ?, ?)",
        ("2025-10-29T12:13:40+01:00", 10, "bet"),
    )
    db.conn.execute(
        "INSERT INTO commands_usage (timestamp, user_id, command_name) VALUES (?, ?, ?)",
        ("2025-10-29T12:13:40.740367+01:00", 11, "steal"),
    )
    db.conn.execute(
        "INSERT INTO cleaned_chat_history "
        "(message_id, timestamp, user_id, final_username, text, reaction_emojis, reaction_user_ids, message_type, thread_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (1, "2025-10-29T12:13:40+01:00", 10, "alice", "/bet red 10", "[]", "[]", "text", 3),
    )
    db.conn.commit()

    loaded = db.load_table(Table.COMMANDS_USAGE)
    assert len(loaded) == 2
    assert loaded["timestamp"].dt.tz is not None

    summary = backfill_commands_usage(db, REGISTERED_COMMANDS, dry_run=False, fix_shifted_timestamps=True, normalize_aliases=True)
    assert summary.existing_rows_enriched == 1
    assert summary.rows_inserted == 0
    db.conn.close()
