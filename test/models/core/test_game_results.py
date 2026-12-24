import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.config.enums import Table
from src.models.core.game_results import GameResultsLogger
from src.models.db.db import DB
from src.models.db.migration_runner import migrate_database_on_startup


def _create_temp_db(tmp_path: Path) -> DB:
    db_path = tmp_path / "game_results.db"
    conn = sqlite3.connect(db_path)
    schema_sql = Path("src/models/db/schema.sql").read_text(encoding="utf-8")
    conn.executescript(schema_sql)
    conn.commit()
    db = object.__new__(DB)
    db.conn = conn
    return db


@pytest.mark.parametrize(
    ("quiz_type", "outcome", "difficulty", "tips_used", "attempts", "credit_change", "params"),
    [
        ("trivia", "win", "hard", 0, 1, 500, {"category": "History"}),
        ("city", "timeout", "medium", 2, 0, 0, {"district": "Mazowieckie"}),
        ("wordle", "surrender", None, 1, 3, 0, {"dataset": "ozjasz", "word_length": 5}),
    ],
)
def test_record_quiz_result_persists_row(tmp_path, quiz_type, outcome, difficulty, tips_used, attempts, credit_change, params):
    db = _create_temp_db(tmp_path)
    logger = GameResultsLogger(db)

    logger.record_quiz_result(
        user_id=42,
        quiz_type=quiz_type,
        outcome=outcome,
        difficulty=difficulty,
        tips_used=tips_used,
        attempts=attempts,
        credit_change=credit_change,
        params=params,
        thread_id=9,
    )

    df = db.load_table(Table.QUIZ_RESULTS)
    assert len(df) == 1
    row = df.iloc[0]
    assert row["user_id"] == 42
    assert row["quiz_type"] == quiz_type
    assert row["outcome"] == outcome
    assert row["difficulty"] == difficulty
    assert row["tips_used"] == tips_used
    assert row["attempts"] == attempts
    assert row["credit_change"] == credit_change
    assert json.loads(row["params"]) == params
    assert row["thread_id"] == 9
    db.conn.close()


def test_record_tournament_results_includes_humans_and_bots(tmp_path):
    db = _create_temp_db(tmp_path)
    logger = GameResultsLogger(db)

    human = SimpleNamespace(user_id=101, is_bot=False, tournament_credits=1500, correct_bets=2, total_bets=3)
    bot = SimpleNamespace(user_id=-1, is_bot=True, tournament_credits=500, correct_bets=1, total_bets=3)
    resolved = [(human, 0, 1.8), (bot, 1, 0.2)]
    payouts = {101: 2700, -1: 100}

    t_id = logger.record_tournament_results(
        tournament_type="poker",
        resolved=resolved,
        payouts=payouts,
        buy_in=1000,
        rounds_played=4,
        thread_id=12,
        no_bet_user_ids=set(),
        mirror_user_ids={-1},
    )

    df = db.load_table(Table.TOURNAMENT_RESULTS)
    assert len(df) == 2
    assert set(df["tournament_id"]) == {t_id}
    assert set(df["num_players"]) == {2}
    assert set(df["num_humans"]) == {1}

    human_row = df[df["user_id"] == 101].iloc[0]
    assert bool(human_row["is_bot"]) is False
    assert human_row["place"] == 1
    assert human_row["payout"] == 2700
    assert human_row["net_profit"] == 1700
    assert human_row["rounds_played"] == 4
    assert human_row["thread_id"] == 12

    bot_row = df[df["user_id"] == -1].iloc[0]
    assert bool(bot_row["is_bot"]) is True
    assert bot_row["place"] == 2
    assert json.loads(bot_row["metadata"])["mirror_penalty"] is True
    db.conn.close()


def test_alembic_migration_0005_upgrades_legacy_db(tmp_path):
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL);
        INSERT INTO alembic_version (version_num) VALUES ('0004');
        CREATE TABLE commands_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            command_name TEXT NOT NULL,
            UNIQUE([timestamp], user_id, command_name)
        );
        CREATE TABLE credit_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            target_user_id INTEGER,
            credit_change INTEGER NOT NULL,
            action_type TEXT NOT NULL,
            bet_type TEXT,
            success INTEGER NOT NULL,
            UNIQUE([timestamp], user_id, action_type)
        );
        """
    )
    conn.commit()
    conn.close()

    migrate_database_on_startup(db_path)

    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cu_cols = {r[1] for r in cur.execute("PRAGMA table_info(commands_usage)").fetchall()}
    ch_cols = {r[1] for r in cur.execute("PRAGMA table_info(credit_history)").fetchall()}
    tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    conn.close()

    assert {"params", "thread_id"} <= cu_cols
    assert "metadata" in ch_cols
    assert {"quiz_results", "tournament_results"} <= tables
