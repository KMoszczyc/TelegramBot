import importlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import pandas as pd
import pytest

from src.config.enums import DBSaveMode, Table
from src.models.db.db import DB

MAX_SQLITE_INTEGER = 9_223_372_036_854_775_807


def create_legacy_database(db_path):
    connection = sqlite3.connect(db_path)
    connection.executescript(
        """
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
        CREATE INDEX idx_credit_history_user_id ON credit_history(user_id);
        CREATE INDEX idx_credit_history_timestamp ON credit_history(timestamp);
        CREATE TABLE credits (
            user_id INTEGER PRIMARY KEY,
            credits INTEGER NOT NULL
        );
        """
    )
    connection.execute("INSERT INTO credits (user_id, credits) VALUES (?, ?)", (11, MAX_SQLITE_INTEGER))
    connection.execute(
        "INSERT INTO credit_history ([timestamp], user_id, target_user_id, credit_change, action_type, bet_type, success) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        ("2026-11-30T12:00:00+00:00", 11, 12, -MAX_SQLITE_INTEGER, "bet", "red", 0),
    )
    connection.commit()
    connection.close()


def migration_api():
    try:
        return importlib.import_module("src.models.db.migration_runner")
    except ModuleNotFoundError as error:
        if error.name != "src.models.db.migration_runner":
            raise
        pytest.fail("Alembic startup migration runner has not been implemented")


def column_type(connection, table, column):
    return next(row[2] for row in connection.execute(f"PRAGMA table_info({table})") if row[1] == column)


def alembic_version(connection):
    return connection.execute("SELECT version_num FROM alembic_version").fetchone()[0]


def test_startup_migrates_legacy_database_and_preserves_data(tmp_path):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)

    backup_path = migration_api().migrate_database_on_startup(db_path)

    assert backup_path.exists()
    with sqlite3.connect(backup_path) as backup:
        assert column_type(backup, "credits", "credits") == "INTEGER"
        assert backup.execute("SELECT credits FROM credits").fetchall() == [(MAX_SQLITE_INTEGER,)]
        assert column_type(backup, "credit_history", "credit_change") == "INTEGER"
    with sqlite3.connect(db_path) as migrated:
        assert alembic_version(migrated) == "0004"
        assert column_type(migrated, "credits", "credits") == "INTEGER"
        assert column_type(migrated, "credit_history", "credit_change") == "INTEGER"
        assert migrated.execute("SELECT user_id, credits FROM credits").fetchall() == [(11, MAX_SQLITE_INTEGER)]
        assert migrated.execute("SELECT id, credit_change FROM credit_history").fetchall() == [(1, -MAX_SQLITE_INTEGER)]
        assert {row[0] for row in migrated.execute("SELECT name FROM sqlite_master WHERE type='index'")} >= {
            "idx_credit_history_user_id",
            "idx_credit_history_timestamp",
        }

    assert migration_api().migrate_database_on_startup(db_path) is None
    assert len(list(tmp_path.glob("legacy.db.pre-migration-*.bak"))) == 1


def test_concurrent_startup_migrations_create_only_one_backup(tmp_path):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)
    migrate = migration_api().migrate_database_on_startup

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(migrate, [db_path, db_path]))

    assert sum(result is not None for result in results) == 1
    assert len(list(tmp_path.glob("legacy.db.pre-migration-*.bak"))) == 1
    with sqlite3.connect(db_path) as connection:
        assert alembic_version(connection) == "0004"


def test_failed_startup_migration_keeps_backup_and_legacy_data(tmp_path):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY)")
        connection.executescript(
            """
            CREATE TRIGGER fail_revision_insert BEFORE INSERT ON alembic_version
            WHEN NEW.version_num = '0001'
            BEGIN SELECT RAISE(ABORT, 'forced migration failure'); END;
            """
        )

    with pytest.raises(Exception, match="forced migration failure"):
        migration_api().migrate_database_on_startup(db_path)

    assert len(list(tmp_path.glob("legacy.db.pre-migration-*.bak"))) == 1
    with sqlite3.connect(db_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM alembic_version").fetchone()[0] == 0
        assert column_type(connection, "credits", "credits") == "INTEGER"
        assert connection.execute("SELECT credits FROM credits").fetchall() == [(MAX_SQLITE_INTEGER,)]
        assert column_type(connection, "credit_history", "credit_change") == "INTEGER"


def test_database_startup_automatically_migrates_legacy_schema(tmp_path, monkeypatch):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)
    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)

    db = DB()

    assert column_type(db.conn, "credits", "credits") == "INTEGER"
    assert column_type(db.conn, "credit_history", "credit_change") == "INTEGER"
    assert alembic_version(db.conn) == "0004"
    assert db.load_table(Table.CREDITS).iloc[0]["credits"] == MAX_SQLITE_INTEGER


def test_fresh_database_startup_upgrades_and_creates_integer_tables(tmp_path, monkeypatch):
    db_path = tmp_path / "fresh.db"
    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)

    db = DB()

    assert column_type(db.conn, "credits", "credits") == "INTEGER"
    assert column_type(db.conn, "credit_history", "credit_change") == "INTEGER"
    assert alembic_version(db.conn) == "0004"
    assert not list(tmp_path.glob("fresh.db.pre-migration-*.bak"))


def test_database_round_trips_credit_amounts(tmp_path, monkeypatch):
    monkeypatch.setattr("src.models.db.db.DB_PATH", tmp_path / "roundtrip.db")
    db = DB()
    balances = pd.DataFrame([{"user_id": 11, "credits": 1_234_567_890}])
    db.save_dataframe(balances, Table.CREDITS, DBSaveMode.REPLACE)

    loaded_balance = db.load_table(Table.CREDITS).iloc[0]["credits"]

    assert loaded_balance == 1_234_567_890

    history = pd.DataFrame(
        [
            {
                "timestamp": datetime(2026, 11, 30, 12, tzinfo=UTC),
                "user_id": 11,
                "target_user_id": 12,
                "credit_change": -1_234_567_890,
                "action_type": "bet",
                "bet_type": "red",
                "success": False,
            }
        ]
    )
    db.save_dataframe(history, Table.CREDIT_HISTORY)
    loaded_change = db.load_table(Table.CREDIT_HISTORY).iloc[0]["credit_change"]

    assert loaded_change == -1_234_567_890


def test_migration_0001_to_0002_adds_and_backfills_ocr_status(tmp_path, monkeypatch):
    db_path = tmp_path / "v0001.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY);
        INSERT INTO alembic_version VALUES ('0001');
        CREATE TABLE chat_history (
            message_id INTEGER PRIMARY KEY,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            first_name TEXT,
            last_name TEXT,
            username TEXT,
            text TEXT,
            image_text TEXT,
            reaction_emojis TEXT,
            reaction_user_ids TEXT,
            message_type TEXT NOT NULL
        );
        CREATE TABLE cleaned_chat_history (
            message_id INTEGER PRIMARY KEY,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            final_username TEXT NOT NULL,
            text TEXT,
            image_text TEXT,
            reaction_emojis TEXT,
            reaction_user_ids TEXT,
            message_type TEXT NOT NULL
        );
        INSERT INTO chat_history VALUES (1, '2025-01-01T00:00:00+00:00', 10, 'A', NULL, 'a', '', 'detected', '[]', '[]', 'image');
        INSERT INTO chat_history VALUES (2, '2025-01-01T00:01:00+00:00', 10, 'A', NULL, 'a', '', '', '[]', '[]', 'image');
        INSERT INTO chat_history VALUES (3, '2025-01-01T00:02:00+00:00', 10, 'A', NULL, 'a', 'hello', '', '[]', '[]', 'text');
        INSERT INTO cleaned_chat_history VALUES (1, '2025-01-01T00:00:00+00:00', 10, 'a', '', 'detected', '[]', '[]', 'image');
        INSERT INTO cleaned_chat_history VALUES (2, '2025-01-01T00:01:00+00:00', 10, 'a', '', '', '[]', '[]', 'image');
        INSERT INTO cleaned_chat_history VALUES (3, '2025-01-01T00:02:00+00:00', 10, 'a', 'hello', '', '[]', '[]', 'text');
        """
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)
    db = DB()

    assert alembic_version(db.conn) == "0004"
    rows = dict(db.conn.execute("SELECT message_id, ocr_status FROM chat_history").fetchall())
    cleaned_rows = dict(db.conn.execute("SELECT message_id, ocr_status FROM cleaned_chat_history").fetchall())
    expected = {1: "done", 2: "pending", 3: None}
    assert rows == expected
    assert cleaned_rows == expected


def test_migration_0002_to_0003_adds_quiz_history(tmp_path, monkeypatch):
    db_path = tmp_path / "v0002.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY);
        INSERT INTO alembic_version VALUES ('0002');
        CREATE TABLE credits (user_id INTEGER PRIMARY KEY, credits INTEGER NOT NULL);
        INSERT INTO credits VALUES (1, 500);
        """
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)
    db = DB()

    assert alembic_version(db.conn) == "0004"
    assert db.conn.execute("SELECT credits FROM credits WHERE user_id = 1").fetchone() == (500,)
    assert db.conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='quiz_history'").fetchone() is not None
    assert db.conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name='idx_quiz_history_user_quiz'").fetchone() is not None


def test_migration_0003_to_0004_adds_topics_and_thread_id(tmp_path, monkeypatch):
    db_path = tmp_path / "v0003.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY);
        INSERT INTO alembic_version VALUES ('0003');
        CREATE TABLE chat_history (
            message_id INTEGER PRIMARY KEY,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            first_name TEXT,
            last_name TEXT,
            username TEXT,
            text TEXT,
            image_text TEXT,
            ocr_status TEXT,
            reaction_emojis TEXT,
            reaction_user_ids TEXT,
            message_type TEXT NOT NULL
        );
        CREATE TABLE cleaned_chat_history (
            message_id INTEGER PRIMARY KEY,
            [timestamp] TEXT NOT NULL,
            user_id INTEGER NOT NULL,
            final_username TEXT NOT NULL,
            text TEXT,
            image_text TEXT,
            ocr_status TEXT,
            reaction_emojis TEXT,
            reaction_user_ids TEXT,
            message_type TEXT NOT NULL
        );
        INSERT INTO chat_history VALUES (1, '2025-01-01T00:00:00+00:00', 10, 'A', NULL, 'a', 'hello', '', NULL, '[]', '[]', 'text');
        INSERT INTO cleaned_chat_history VALUES (1, '2025-01-01T00:00:00+00:00', 10, 'a', 'hello', '', NULL, '[]', '[]', 'text');
        """
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)
    db = DB()

    assert alembic_version(db.conn) == "0004"
    assert column_type(db.conn, "chat_history", "thread_id") == "INTEGER"
    assert column_type(db.conn, "cleaned_chat_history", "thread_id") == "INTEGER"
    assert db.conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='topics'").fetchone() is not None
    assert db.conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name='idx_chat_history_thread_id'").fetchone() is not None
    assert db.conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name='idx_cleaned_chat_thread_id'").fetchone() is not None
    assert db.load_table(Table.CHAT_HISTORY).iloc[0]["thread_id"] is pd.NA

    topics_df = pd.DataFrame(
        [
            {"thread_id": 1, "title": "General", "created_at": pd.Timestamp("2025-01-01 00:00", tz="Europe/Warsaw"), "is_general": True},
            {"thread_id": 10, "title": "Gry", "created_at": pd.NaT, "is_general": False},
        ]
    )
    db.save_dataframe(topics_df, Table.TOPICS, DBSaveMode.REPLACE)
    loaded_topics = db.load_table(Table.TOPICS).set_index("thread_id")
    assert loaded_topics.loc[1, "title"] == "General"
    assert bool(loaded_topics.loc[1, "is_general"]) is True
    assert pd.isna(loaded_topics.loc[10, "created_at"])

    db.update_thread_ids([(10, 1)])
    assert int(db.load_table(Table.CLEANED_CHAT_HISTORY).iloc[0]["thread_id"]) == 10
    assert db.pop_updated_message_ids() == [1]
