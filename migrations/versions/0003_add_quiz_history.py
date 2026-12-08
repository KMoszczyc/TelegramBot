"""Add quiz_history table for per-user quiz anti-repetition.

Revision ID: 0003
Revises: 0002
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_table(conn: sa.Connection, table_name: str) -> bool:
    row = conn.execute(
        sa.text("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = :name"),
        {"name": table_name},
    ).fetchone()
    return row is not None


def upgrade() -> None:
    conn = op.get_bind()
    if not _has_table(conn, "quiz_history"):
        conn.execute(
            sa.text(
                """
                CREATE TABLE quiz_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    quiz_type TEXT NOT NULL,
                    item_key TEXT NOT NULL,
                    seen_at TEXT NOT NULL,
                    UNIQUE(user_id, quiz_type, item_key)
                )
                """
            )
        )
    conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_quiz_history_user_quiz ON quiz_history(user_id, quiz_type)"))


def downgrade() -> None:
    conn = op.get_bind()
    conn.execute(sa.text("DROP INDEX IF EXISTS idx_quiz_history_user_quiz"))
    if _has_table(conn, "quiz_history"):
        conn.execute(sa.text("DROP TABLE quiz_history"))
