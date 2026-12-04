"""Add ocr_status column to chat_history and cleaned_chat_history.

Revision ID: 0002
Revises: 0001
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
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
    for table in ("chat_history", "cleaned_chat_history"):
        if not _has_table(conn, table):
            continue
        if not _has_column(conn, table, "ocr_status"):
            conn.execute(sa.text(f"ALTER TABLE {table} ADD COLUMN ocr_status TEXT"))
        conn.execute(
            sa.text(
                f"""
                UPDATE {table}
                SET ocr_status = CASE
                    WHEN message_type = 'image' AND image_text IS NOT NULL AND image_text != '' THEN 'done'
                    WHEN message_type = 'image' THEN 'pending'
                    ELSE NULL
                END
                WHERE ocr_status IS NULL
                """
            )
        )

    if _has_table(conn, "chat_history"):
        conn.execute(sa.text("CREATE INDEX IF NOT EXISTS idx_chat_history_ocr_status ON chat_history(message_type, ocr_status)"))


def downgrade() -> None:
    conn = op.get_bind()
    if _has_table(conn, "chat_history"):
        conn.execute(sa.text("DROP INDEX IF EXISTS idx_chat_history_ocr_status"))
    for table in ("chat_history", "cleaned_chat_history"):
        if _has_table(conn, table) and _has_column(conn, table, "ocr_status"):
            with op.batch_alter_table(table) as batch_op:
                batch_op.drop_column("ocr_status")
