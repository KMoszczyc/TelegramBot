import json
import logging
import sqlite3
from collections.abc import Sequence

import numpy as np
import pandas as pd

import src.core.utils as core_utils
from src.config.constants import SQLITE_IN_CHUNK_SIZE, TIMEZONE
from src.config.enums import DBSaveMode, OCRStatus, Table
from src.config.paths import (
    CHAT_HISTORY_PATH,
    CLEANED_CHAT_HISTORY_PATH,
    COMMANDS_USAGE_PATH,
    CREDIT_HISTORY_PATH,
    CWEL_STATS_PATH,
    DB_PATH,
    DB_SCHEMA_SQL_PATH,
    REACTIONS_PATH,
    USERS_PATH,
)
from src.models.core.credits import Credits
from src.models.db.migration_runner import migrate_database_on_startup

log = logging.getLogger(__name__)


class DB:
    """SQLite database manager for the Telegram bot.

    This class handles database initialization, table creation, data migration from parquet files,
    and provides serialization/deserialization methods for complex data types.

    The class manages the transition from parquet-based storage to SQLite, providing
    methods to handle lists, datetimes, and boolean values that need special treatment
    when stored in a relational database.

    Attributes:
        conn (sqlite3.Connection): The SQLite database connection with autocommit disabled
    """

    def __init__(self) -> None:
        """Initialize the database connection and create tables.

        Establishes a SQLite connection with a 30-second timeout and no isolation level
        (autocommit mode), then creates all necessary tables from the schema file.
        """
        migrate_database_on_startup(DB_PATH)
        self.conn = self.init_db()
        self.create_tables()
        # self.migrate()

    def init_db(self) -> sqlite3.Connection:
        """Initialize and return a SQLite database connection."""
        conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def create_tables(self) -> None:
        """Create database tables from the SQL schema file.

        Reads the schema SQL file and executes it to create all necessary tables.
        Commits the changes after execution.
        """
        with open(DB_SCHEMA_SQL_PATH) as schema_file:
            schema_sql = schema_file.read()

        self.conn.executescript(schema_sql)
        self.conn.commit()

    def serialize_lists(self, df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
        """Convert list columns to JSON strings for database storage."""
        for col in columns:
            df[col] = df[col].apply(core_utils.safe_json_dump)
        return df

    def serialize_datetimes(self, df: pd.DataFrame, datetime_columns: list[str]) -> pd.DataFrame:
        """Convert datetime columns to ISO format strings for database storage."""
        for col in datetime_columns:
            df[col] = df[col].apply(lambda x: x.isoformat() if pd.notna(x) else None)
        return df

    def bool_to_int(self, df: pd.DataFrame, column: str) -> pd.DataFrame:
        """Convert boolean column to integer for database storage. Fills NaN values with False, then converts boolean values to integers (0/1)."""
        df[column] = df[column].fillna(False)
        df[column] = df[column].astype(int)
        return df

    def deserialize_lists(self, df: pd.DataFrame, list_columns: list[str]) -> pd.DataFrame:
        """Convert JSON string columns back to Python lists."""
        for col in list_columns:
            if col not in df.columns:
                continue
            df[col] = df[col].apply(json.loads)
        return df

    def deserialize_datetimes(self, df: pd.DataFrame, datetime_columns: list[str]) -> pd.DataFrame:
        """Convert ISO string columns back to datetime objects with timezone."""
        for col in datetime_columns:
            if col not in df.columns:
                continue
            if df.empty:
                df[col] = pd.Series(dtype=f"datetime64[ns, {TIMEZONE}]")
                continue
            df[col] = pd.to_datetime(df[col], format="ISO8601", utc=True).dt.tz_convert(TIMEZONE).astype(f"datetime64[ns, {TIMEZONE}]")
        return df

    def _normalize_nullable_ints(self, df: pd.DataFrame, int_columns: list[str]) -> pd.DataFrame:
        """Ensure nullable integer columns use pandas Int64 dtype rather than float64."""
        for col in int_columns:
            if col not in df.columns:
                continue
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
        return df

    def _deserialize_df(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply standard list, datetime, boolean, and nullable int deserialization."""
        df = self.deserialize_lists(df, ["reaction_emojis", "reaction_user_ids", "nicknames"])
        df = self.deserialize_datetimes(df, ["timestamp", "created_at"])
        df = self.deserialize_bools(df, ["success", "is_general", "is_bot"])
        df = self._normalize_nullable_ints(df, ["thread_id"])
        return df

    @staticmethod
    def _to_sqlite_row(row: tuple) -> tuple:
        """Convert pandas NA/NaN and numpy scalars in a tuple row into sqlite3-compatible Python values."""
        cleaned = []
        for value in row:
            if isinstance(value, list | dict | bytes | bytearray):
                cleaned.append(value)
            elif pd.isna(value):
                cleaned.append(None)
            elif isinstance(value, np.integer):
                cleaned.append(int(value))
            elif isinstance(value, np.floating):
                cleaned.append(float(value))
            elif isinstance(value, np.bool_):
                cleaned.append(bool(value))
            else:
                cleaned.append(value)
        return tuple(cleaned)

    def deserialize_bools(self, df: pd.DataFrame, bool_columns: list[str]) -> pd.DataFrame:
        """Convert integer columns back to boolean values.

        Args:
            df: DataFrame containing integer columns to convert to boolean
            bool_columns: List of column names containing boolean values as integers

        Returns:
            DataFrame with integer columns converted to boolean values
        """
        for col in bool_columns:
            if col not in df.columns:
                continue
            df[col] = df[col].astype(bool)
        return df

    def migrate(self) -> None:
        """Migrate all parquet data to SQLite database.
        Reads data from all parquet files and the credits pickle file,
        then saves each DataFrame to its corresponding SQLite table using REPLACE mode.
        This method serves as the one-time migration from parquet-based to SQLite-based storage.
        """
        chat_df = core_utils.read_df(CHAT_HISTORY_PATH)
        cleaned_chat_df = core_utils.read_df(CLEANED_CHAT_HISTORY_PATH)
        reactions_df = core_utils.read_df(REACTIONS_PATH)
        users_df = core_utils.read_df(USERS_PATH)
        command_usage_df = core_utils.read_df(COMMANDS_USAGE_PATH)
        credit_history_df = core_utils.read_df(CREDIT_HISTORY_PATH)
        cwel_df = core_utils.read_df(CWEL_STATS_PATH)
        cwel_df = (
            cwel_df.drop_duplicates(
                subset=["timestamp", "receiver_username", "giver_username", "reply_message_id"], keep="last"
            ).reset_index(drop=True)
            if cwel_df is not None
            else None
        )
        credits_df = pd.DataFrame(Credits(self).credits.items(), columns=["user_id", "credits"])

        table_to_df_map = {
            Table.CHAT_HISTORY: chat_df,
            Table.CLEANED_CHAT_HISTORY: cleaned_chat_df,
            Table.REACTIONS: reactions_df,
            Table.USERS: users_df,
            Table.COMMANDS_USAGE: command_usage_df,
            Table.CREDIT_HISTORY: credit_history_df,
            Table.CWEL: cwel_df,
            Table.CREDITS: credits_df,
        }

        for table, df in table_to_df_map.items():
            self.save_dataframe(df, table, DBSaveMode.REPLACE)

    def save_dataframe(self, df: pd.DataFrame, table: Table, mode: DBSaveMode = DBSaveMode.APPEND) -> None:
        """Save a DataFrame to a SQLite table with appropriate serialization. Applies table-specific serialization logic for lists, datetimes, and booleans,
        then saves the data to the specified table using the given mode.
        Args:
            df: DataFrame to save to the database
            table: Target table enum value
            mode: Save mode (APPEND, REPLACE, UPSERT, or FAIL)
        """
        if df is None or df.empty:
            log.info(f"No data found for table {table}, skipping.")
            return
        df_copy = df.copy(deep=True)

        match table:
            case Table.CHAT_HISTORY | Table.CLEANED_CHAT_HISTORY:
                df_copy = self.serialize_lists(df_copy, ["reaction_emojis", "reaction_user_ids"])
                df_copy = self.serialize_datetimes(df_copy, ["timestamp"])
            case Table.USERS:
                df_copy = self.serialize_lists(df_copy, ["nicknames"])
            case Table.REACTIONS | Table.COMMANDS_USAGE | Table.CWEL | Table.CREDIT_HISTORY:
                df_copy = self.serialize_datetimes(df_copy, ["timestamp"])
                if table == Table.CREDIT_HISTORY:
                    df_copy = self.bool_to_int(df_copy, "success")
            case Table.QUIZ_RESULTS:
                df_copy = self.serialize_datetimes(df_copy, ["timestamp"])
            case Table.TOURNAMENT_RESULTS:
                df_copy = self.serialize_datetimes(df_copy, ["timestamp"])
                if "is_bot" in df_copy.columns:
                    df_copy = self.bool_to_int(df_copy, "is_bot")
            case Table.TOPICS:
                if "created_at" in df_copy.columns:
                    df_copy = self.serialize_datetimes(df_copy, ["created_at"])
                if "is_general" in df_copy.columns:
                    df_copy = self.bool_to_int(df_copy, "is_general")
            case _:
                # default: no special handling
                pass
        write_index = table == Table.USERS

        # Write to SQLite
        before_count = self.count_rows(table)
        if mode == DBSaveMode.REPLACE:
            self.conn.execute(f"DELETE FROM {table.value}")
            df_copy.to_sql(table.value, self.conn, if_exists="append", index=write_index, chunksize=1000, method="multi")
            self.conn.commit()
        elif mode == DBSaveMode.APPEND:
            self.insert_ignore_duplicates(df_copy, table)
        elif mode == DBSaveMode.UPSERT:
            self.upsert_dataframe(df_copy, table)
        after_count = self.count_rows(table)
        log.info(f"Added {after_count - before_count} rows to {table.value} table in {mode.value} mode. Currently at: {after_count} rows.")

    def count_rows(self, table: Table):
        return self.conn.execute(f"SELECT COUNT(*) FROM {table.value}").fetchone()[0]

    def insert_ignore_duplicates(self, df: pd.DataFrame, table: Table) -> None:
        """Insert records into the specified table, ignoring duplicates based on the primary key.

        Uses INSERT OR IGNORE to prevent duplicate key violations.

        Args:
            df: DataFrame containing records to insert
            table: Name of the target table
        """
        cols = ", ".join(df.columns)
        placeholders = ", ".join("?" for _ in df.columns)

        sql = f"""
            INSERT OR IGNORE INTO {table.value} ({cols})
            VALUES ({placeholders})
        """

        rows = (self._to_sqlite_row(row) for row in df.itertuples(index=False, name=None))
        self.conn.executemany(sql, rows)
        self.conn.commit()

    def upsert_dataframe(self, df: pd.DataFrame, table: Table) -> None:
        """Upsert records into message-keyed tables, updating reactions and text while preserving OCR state."""
        if table not in (Table.CHAT_HISTORY, Table.CLEANED_CHAT_HISTORY):
            raise ValueError(f"UPSERT is not supported for table {table.value}")

        cols = ", ".join(df.columns)
        placeholders = ", ".join("?" for _ in df.columns)
        update_assignments = []
        for col in df.columns:
            if col == "message_id":
                continue
            if col == "image_text":
                update_assignments.append(
                    f"image_text = CASE WHEN excluded.image_text != '' AND excluded.image_text IS NOT NULL THEN excluded.image_text ELSE {table.value}.image_text END"
                )
            elif col == "ocr_status":
                update_assignments.append(
                    f"ocr_status = CASE "
                    f"WHEN {table.value}.ocr_status = '{OCRStatus.DONE.value}' THEN '{OCRStatus.DONE.value}' "
                    f"WHEN excluded.ocr_status IS NOT NULL AND excluded.ocr_status != '{OCRStatus.PENDING.value}' THEN excluded.ocr_status "
                    f"ELSE COALESCE({table.value}.ocr_status, excluded.ocr_status) END"
                )
            else:
                update_assignments.append(f"{col} = excluded.{col}")

        sql = f"""
            INSERT INTO {table.value} ({cols})
            VALUES ({placeholders})
            ON CONFLICT(message_id) DO UPDATE SET {", ".join(update_assignments)}
        """
        rows = (self._to_sqlite_row(row) for row in df.itertuples(index=False, name=None))
        self.conn.executemany(sql, rows)
        self.conn.commit()

    def replace_reactions_for_messages(self, reactions_df: pd.DataFrame, message_ids: list[int]) -> None:
        """Atomically replace reaction rows for the given message_ids so additions, changes, and removals stay in sync."""
        if not message_ids:
            return

        unique_ids = [int(mid) for mid in set(message_ids)]
        self.conn.execute("BEGIN")
        try:
            chunk_size = 500
            for i in range(0, len(unique_ids), chunk_size):
                chunk = unique_ids[i : i + chunk_size]
                placeholders = ", ".join("?" for _ in chunk)
                self.conn.execute(f"DELETE FROM {Table.REACTIONS.value} WHERE message_id IN ({placeholders})", chunk)

            if reactions_df is not None and not reactions_df.empty:
                df_copy = self.serialize_datetimes(reactions_df.copy(deep=True), ["timestamp"])
                cols = ", ".join(df_copy.columns)
                placeholders = ", ".join("?" for _ in df_copy.columns)
                sql = f"INSERT OR IGNORE INTO {Table.REACTIONS.value} ({cols}) VALUES ({placeholders})"
                self.conn.executemany(sql, df_copy.itertuples(index=False, name=None))

            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def load_table(self, table: Table) -> pd.DataFrame:
        """Load all data from a table into a DataFrame with appropriate deserialization.

        Reads the entire table and applies deserialization for lists, datetimes,
        and booleans to restore the original data types.

        Args:
            table: Table enum value to load

        Returns:
            DataFrame with properly deserialized data types
        """
        df = pd.read_sql_query(f"SELECT * FROM {table.value}", self.conn)
        df = self._deserialize_df(df)

        if table == Table.USERS:
            df = df.set_index("user_id")

        return df

    def record_updated_message_ids(self, message_ids) -> None:
        """Write message IDs to the tracking table so the bot can do incremental loads."""
        self.conn.executemany(
            "INSERT OR IGNORE INTO updated_message_ids (message_id) VALUES (?)",
            ((int(mid),) for mid in message_ids),
        )
        self.conn.commit()

    def get_updated_message_ids(self) -> list[int]:
        """Return pending message IDs from updated_message_ids without deleting them."""
        rows = self.conn.execute("SELECT message_id FROM updated_message_ids").fetchall()
        return [int(row[0]) for row in rows]

    def clear_updated_message_ids(self, message_ids: list[int], chunk_size: int = SQLITE_IN_CHUNK_SIZE) -> None:
        """Delete the specified message IDs from updated_message_ids in chunks."""
        if not message_ids:
            return
        unique_ids = list(dict.fromkeys(int(mid) for mid in message_ids))
        effective_chunk_size = max(1, int(chunk_size))
        self.conn.execute("BEGIN")
        try:
            for start in range(0, len(unique_ids), effective_chunk_size):
                chunk = unique_ids[start : start + effective_chunk_size]
                placeholders = ", ".join("?" for _ in chunk)
                self.conn.execute(f"DELETE FROM updated_message_ids WHERE message_id IN ({placeholders})", chunk)
            self.conn.execute("COMMIT")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def pop_updated_message_ids(self) -> list[int]:
        """Atomically read and clear the updated_message_ids table."""
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            rows = self.conn.execute("SELECT message_id FROM updated_message_ids").fetchall()
            self.conn.execute("DELETE FROM updated_message_ids")
            self.conn.execute("COMMIT")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise
        return [int(row[0]) for row in rows]

    def load_rows_by_message_ids(self, table: Table, message_ids: list[int], chunk_size: int = SQLITE_IN_CHUNK_SIZE) -> pd.DataFrame:
        """Load specific rows from a table by message_id in safe SQLite chunks."""
        if not message_ids:
            return pd.DataFrame()
        unique_ids = list(dict.fromkeys(int(mid) for mid in message_ids))
        effective_chunk_size = max(1, int(chunk_size))
        frames: list[pd.DataFrame] = []
        for start in range(0, len(unique_ids), effective_chunk_size):
            chunk = unique_ids[start : start + effective_chunk_size]
            placeholders = ", ".join("?" for _ in chunk)
            frame = pd.read_sql_query(
                f"SELECT * FROM {table.value} WHERE message_id IN ({placeholders})",
                self.conn,
                params=chunk,
            )
            frames.append(frame)

        non_empty = [frame for frame in frames if not frame.empty]
        df = pd.concat(non_empty, ignore_index=True) if non_empty else frames[0]
        return self._deserialize_df(df)

    def get_ocr_statuses_for_ids(self, message_ids: list[int]) -> dict[int, str | None]:
        """Return stored ocr_status values keyed by message_id for the requested messages."""
        if not message_ids:
            return {}

        statuses: dict[int, str | None] = {}
        chunk_size = 900
        for start in range(0, len(message_ids), chunk_size):
            chunk = [int(mid) for mid in message_ids[start : start + chunk_size]]
            placeholders = ", ".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"SELECT message_id, ocr_status FROM {Table.CHAT_HISTORY.value} WHERE message_id IN ({placeholders})",
                chunk,
            ).fetchall()
            for mid, status in rows:
                statuses[int(mid)] = status
        return statuses

    def get_image_ids_for_ocr(self, retry_statuses: tuple[str, ...] = (), limit: int | None = None) -> list[int]:
        """Return image message_ids that still require OCR, ordered newest-first."""
        target_statuses = [OCRStatus.PENDING.value, *retry_statuses]
        placeholders = ", ".join("?" for _ in target_statuses)
        sql = (
            f"SELECT message_id FROM {Table.CHAT_HISTORY.value} "
            f"WHERE message_type = 'image' AND (ocr_status IS NULL OR ocr_status IN ({placeholders})) "
            "ORDER BY message_id DESC"
        )
        params: list = [*target_statuses]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        rows = self.conn.execute(sql, params).fetchall()
        return [int(row[0]) for row in rows]

    def update_ocr_results(self, results: list[tuple[str, str, int]]) -> None:
        """Persist (image_text, ocr_status, message_id) to both chat tables and mark updated IDs."""
        if not results:
            return

        self.conn.execute("BEGIN")
        try:
            for table in (Table.CHAT_HISTORY, Table.CLEANED_CHAT_HISTORY):
                self.conn.executemany(
                    f"UPDATE {table.value} SET image_text = ?, ocr_status = ? WHERE message_id = ?",
                    results,
                )
            self.conn.executemany(
                "INSERT OR IGNORE INTO updated_message_ids (message_id) VALUES (?)",
                ((int(mid),) for _, _, mid in results),
            )
            self.conn.execute("COMMIT")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def update_thread_ids(self, updates: list[tuple[int | None, int]]) -> int:
        """Persist changed thread_ids to both chat tables and mark changed cleaned IDs."""
        if not updates:
            return 0

        by_mid = {int(mid): (int(tid) if tid is not None else None) for tid, mid in updates}
        all_mids = list(by_mid.keys())
        diff_params = [(tid, mid, tid) for mid, tid in by_mid.items()]

        self.conn.execute("BEGIN")
        try:
            existing_cleaned: dict[int, int | None] = {}
            for start in range(0, len(all_mids), SQLITE_IN_CHUNK_SIZE):
                chunk = all_mids[start : start + SQLITE_IN_CHUNK_SIZE]
                placeholders = ", ".join("?" for _ in chunk)
                rows = self.conn.execute(
                    f"SELECT message_id, thread_id FROM {Table.CLEANED_CHAT_HISTORY.value} WHERE message_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for mid, tid in rows:
                    existing_cleaned[int(mid)] = int(tid) if tid is not None else None

            changed_cleaned_ids = [mid for mid, existing_tid in existing_cleaned.items() if existing_tid != by_mid[mid]]

            for table in (Table.CHAT_HISTORY, Table.CLEANED_CHAT_HISTORY):
                self.conn.executemany(
                    f"UPDATE {table.value} SET thread_id = ? WHERE message_id = ? AND thread_id IS NOT ?",
                    diff_params,
                )

            if changed_cleaned_ids:
                self.conn.executemany(
                    "INSERT OR IGNORE INTO updated_message_ids (message_id) VALUES (?)",
                    ((mid,) for mid in changed_cleaned_ids),
                )
            self.conn.execute("COMMIT")
            return len(changed_cleaned_ids)
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def get_quiz_history_order(self, user_id: int, quiz_type: str) -> dict[str, int]:
        """Return a mapping of seen item_key -> sequence id for a user and quiz type."""
        rows = self.conn.execute(
            "SELECT item_key, id FROM quiz_history WHERE user_id = ? AND quiz_type = ?",
            (int(user_id), str(quiz_type)),
        ).fetchall()
        return {str(row[0]): int(row[1]) for row in rows}

    def record_quiz_history_item(self, user_id: int, quiz_type: str, item_key: str, seen_at: str) -> None:
        """Record an item as most recently seen for a user and quiz type."""
        uid = int(user_id)
        qtype = str(quiz_type)
        key = str(item_key)
        self.conn.execute("BEGIN")
        try:
            self.conn.execute(
                "DELETE FROM quiz_history WHERE user_id = ? AND quiz_type = ? AND item_key = ?",
                (uid, qtype, key),
            )
            self.conn.execute(
                "INSERT INTO quiz_history (user_id, quiz_type, item_key, seen_at) VALUES (?, ?, ?, ?)",
                (uid, qtype, key, str(seen_at)),
            )
            self.conn.execute("COMMIT")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def reset_quiz_history_subset(self, user_id: int, quiz_type: str, item_keys: Sequence[str]) -> None:
        """Delete only the specified item keys from a user's history for a quiz type."""
        keys = [str(k) for k in item_keys]
        if not keys:
            return

        uid = int(user_id)
        qtype = str(quiz_type)
        chunk_size = 500
        self.conn.execute("BEGIN")
        try:
            for i in range(0, len(keys), chunk_size):
                chunk = keys[i : i + chunk_size]
                placeholders = ",".join("?" for _ in chunk)
                self.conn.execute(
                    f"DELETE FROM quiz_history WHERE user_id = ? AND quiz_type = ? AND item_key IN ({placeholders})",
                    [uid, qtype, *chunk],
                )
            self.conn.execute("COMMIT")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise
