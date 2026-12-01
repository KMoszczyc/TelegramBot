import importlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import numpy as np
import pandas as pd
import pytest

from src.config.enums import DBSaveMode, Table
from src.core.token_amount import token_amount_to_storage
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
        assert alembic_version(migrated) == "0002"
        assert column_type(migrated, "credits", "credits") == "TEXT"
        assert column_type(migrated, "credit_history", "credit_change") == "TEXT"
        assert migrated.execute("SELECT user_id, credits FROM credits").fetchall() == [
            (11, str(MAX_SQLITE_INTEGER))
        ]
        assert migrated.execute("SELECT id, credit_change FROM credit_history").fetchall() == [
            (1, str(-MAX_SQLITE_INTEGER))
        ]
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
        assert alembic_version(connection) == "0002"


def test_failed_startup_migration_keeps_backup_and_legacy_data(tmp_path):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)
    with sqlite3.connect(db_path) as connection:
        connection.execute("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY)")
        connection.execute("INSERT INTO alembic_version (version_num) VALUES ('0001')")
        connection.executescript(
            """
            CREATE TRIGGER fail_revision_update BEFORE UPDATE ON alembic_version
            WHEN NEW.version_num = '0002'
            BEGIN SELECT RAISE(ABORT, 'forced migration failure'); END;
            """
        )

    with pytest.raises(Exception, match="forced migration failure"):
        migration_api().migrate_database_on_startup(db_path)

    assert len(list(tmp_path.glob("legacy.db.pre-migration-*.bak"))) == 1
    with sqlite3.connect(db_path) as connection:
        assert alembic_version(connection) == "0001"
        assert column_type(connection, "credits", "credits") == "INTEGER"
        assert connection.execute("SELECT credits FROM credits").fetchall() == [(MAX_SQLITE_INTEGER,)]
        assert column_type(connection, "credit_history", "credit_change") == "INTEGER"


def test_database_startup_automatically_migrates_legacy_schema(tmp_path, monkeypatch):
    db_path = tmp_path / "legacy.db"
    create_legacy_database(db_path)
    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)

    db = DB()

    assert column_type(db.conn, "credits", "credits") == "TEXT"
    assert column_type(db.conn, "credit_history", "credit_change") == "TEXT"
    assert alembic_version(db.conn) == "0002"
    assert db.load_table(Table.CREDITS).iloc[0]["credits"] == MAX_SQLITE_INTEGER


def test_fresh_database_startup_upgrades_and_creates_text_tables(tmp_path, monkeypatch):
    db_path = tmp_path / "fresh.db"
    monkeypatch.setattr("src.models.db.db.DB_PATH", db_path)

    db = DB()

    assert column_type(db.conn, "credits", "credits") == "TEXT"
    assert column_type(db.conn, "credit_history", "credit_change") == "TEXT"
    assert alembic_version(db.conn) == "0002"
    assert not list(tmp_path.glob("fresh.db.pre-migration-*.bak"))


def test_database_round_trips_tokens_larger_than_sqlite_integer(tmp_path, monkeypatch):
    monkeypatch.setattr("src.models.db.db.DB_PATH", tmp_path / "large.db")
    db = DB()
    amount = 10**100
    balances = pd.DataFrame([{"user_id": 11, "credits": amount}])
    db.save_dataframe(balances, Table.CREDITS, DBSaveMode.REPLACE)

    loaded_balance = db.load_table(Table.CREDITS).iloc[0]["credits"]

    assert loaded_balance == amount
    assert type(loaded_balance) is int

    history = pd.DataFrame(
        [
            {
                "timestamp": datetime(2026, 11, 30, 12, tzinfo=UTC),
                "user_id": 11,
                "target_user_id": 12,
                "credit_change": -amount,
                "action_type": "bet",
                "bet_type": "red",
                "success": False,
            }
        ]
    )
    db.save_dataframe(history, Table.CREDIT_HISTORY)
    loaded_change = db.load_table(Table.CREDIT_HISTORY).iloc[0]["credit_change"]

    assert loaded_change == -amount
    assert type(loaded_change) is int


def test_token_storage_accepts_pandas_numpy_integer():
    assert token_amount_to_storage(np.int64(23)) == "23"
