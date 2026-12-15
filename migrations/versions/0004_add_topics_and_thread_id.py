"""Add thread_id columns to chat tables and create topics table.

Revision ID: 0004
Revises: 0003
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_table(conn: sa.Connection, table_name: str) -> bool:
    row = conn.execute(
        sa.text("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = :name"),
        {"name": table_name},
    ).fetchone()
    return row is not None


def _has_column(conn: sa.Connection, table_name: str, column_name: str) -> bool:
    rows = conn.execute(sa.text(f"PRAGMA table_info({table_name})")).fetchall()
    return any(row[1] == column_name for row in rows)


def upgrade() -> None:
    conn = op.get_bind()
    for table, index_name in (
        ("chat_history", "idx_chat_history_thread_id"),
        ("cleaned_chat_history", "idx_cleaned_chat_thread_id"),
    ):
        if not _has_table(conn, table):
            continue
        if not _has_column(conn, table, "thread_id"):
            conn.execute(sa.text(f"ALTER TABLE {table} ADD COLUMN thread_id INTEGER"))
        conn.execute(sa.text(f"CREATE INDEX IF NOT EXISTS {index_name} ON {table}(thread_id)"))

    if not _has_table(conn, "topics"):
        conn.execute(
            sa.text(
                """
                CREATE TABLE topics (
                    thread_id INTEGER PRIMARY KEY,
                    title TEXT NOT NULL,
                    created_at TEXT,
                    is_general INTEGER NOT NULL DEFAULT 0
                )
                """
            )
        )


def downgrade() -> None:
    conn = op.get_bind()
    if _has_table(conn, "topics"):
        conn.execute(sa.text("DROP TABLE topics"))
    for table, index_name in (
        ("chat_history", "idx_chat_history_thread_id"),
        ("cleaned_chat_history", "idx_cleaned_chat_thread_id"),
    ):
        if not _has_table(conn, table):
            continue
        conn.execute(sa.text(f"DROP INDEX IF EXISTS {index_name}"))
        if _has_column(conn, table, "thread_id"):
            with op.batch_alter_table(table) as batch_op:
                batch_op.drop_column("thread_id")
