"""Add command params/thread_id, credit_history metadata, and quiz/tournament result tables.

Revision ID: 0005
Revises: 0004
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | None = "0004"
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

    if _has_table(conn, "commands_usage"):
        if not _has_column(conn, "commands_usage", "params"):
            conn.execute(sa.text("ALTER TABLE commands_usage ADD COLUMN params TEXT"))
        if not _has_column(conn, "commands_usage", "thread_id"):
            conn.execute(sa.text("ALTER TABLE commands_usage ADD COLUMN thread_id INTEGER"))
        conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_commands_usage_thread_id ON commands_usage(thread_id)"))

    if _has_table(conn, "credit_history") and not _has_column(conn, "credit_history", "metadata"):
        conn.execute(sa.text("ALTER TABLE credit_history ADD COLUMN metadata TEXT"))

    if not _has_table(conn, "quiz_results"):
        conn.execute(
            sa.text(
                """
                CREATE TABLE quiz_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    [timestamp] TEXT NOT NULL,
                    user_id INTEGER NOT NULL,
                    quiz_type TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    difficulty TEXT,
                    tips_used INTEGER NOT NULL DEFAULT 0,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    credit_change INTEGER NOT NULL DEFAULT 0,
                    params TEXT,
                    thread_id INTEGER,
                    UNIQUE([timestamp], user_id, quiz_type)
                )
                """
            )
        )
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_quiz_results_user_id ON quiz_results(user_id)"))
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_quiz_results_timestamp ON quiz_results([timestamp])"))
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_quiz_results_quiz_type ON quiz_results(quiz_type)"))

    if not _has_table(conn, "tournament_results"):
        conn.execute(
            sa.text(
                """
                CREATE TABLE tournament_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tournament_id TEXT NOT NULL,
                    [timestamp] TEXT NOT NULL,
                    tournament_type TEXT NOT NULL,
                    user_id INTEGER NOT NULL,
                    is_bot INTEGER NOT NULL DEFAULT 0,
                    place INTEGER NOT NULL,
                    num_players INTEGER NOT NULL,
                    num_humans INTEGER NOT NULL,
                    buy_in INTEGER NOT NULL,
                    payout INTEGER NOT NULL,
                    net_profit INTEGER NOT NULL,
                    rounds_played INTEGER NOT NULL DEFAULT 0,
                    metadata TEXT,
                    thread_id INTEGER,
                    UNIQUE(tournament_id, user_id)
                )
                """
            )
        )
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_tournament_results_user_id ON tournament_results(user_id)"))
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_tournament_results_timestamp ON tournament_results([timestamp])"))
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_tournament_results_type ON tournament_results(tournament_type)"))


def downgrade() -> None:
    conn = op.get_bind()
    if _has_table(conn, "tournament_results"):
        conn.execute(sa.text("DROP TABLE tournament_results"))
    if _has_table(conn, "quiz_results"):
        conn.execute(sa.text("DROP TABLE quiz_results"))
    if _has_table(conn, "commands_usage"):
        conn.execute(sa.text("DROP INDEX IF EXISTS idx_commands_usage_thread_id"))
        if _has_column(conn, "commands_usage", "thread_id"):
            with op.batch_alter_table("commands_usage") as batch_op:
                batch_op.drop_column("thread_id")
        if _has_column(conn, "commands_usage", "params"):
            with op.batch_alter_table("commands_usage") as batch_op:
                batch_op.drop_column("params")
    if _has_table(conn, "credit_history") and _has_column(conn, "credit_history", "metadata"):
        with op.batch_alter_table("credit_history") as batch_op:
            batch_op.drop_column("metadata")
