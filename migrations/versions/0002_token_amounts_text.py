"""Store credit balances and history deltas as SQLite text.

Revision ID: 0002
Revises: 0001
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: Union[str, None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    has_credits = inspector.has_table("credits")
    has_history = inspector.has_table("credit_history")

    if not has_credits and not has_history:
        return
    if not has_credits or not has_history:
        raise RuntimeError("Unsupported token amount schema: credits and credit_history must both exist.")

    credits_type = _column_type(inspector, "credits", "credits")
    history_type = _column_type(inspector, "credit_history", "credit_change")
    if credits_type == "TEXT" and history_type == "TEXT":
        return
    if credits_type != "INTEGER" or history_type != "INTEGER":
        raise RuntimeError(
            "Unsupported token amount schema: expected both amount columns to be INTEGER or TEXT, "
            f"got credits.credits={credits_type}, credit_history.credit_change={history_type}."
        )

    with op.batch_alter_table("credits", recreate="always") as batch_op:
        batch_op.alter_column(
            "credits",
            existing_type=sa.Integer(),
            type_=sa.Text(),
            existing_nullable=False,
        )

    with op.batch_alter_table("credit_history", recreate="always") as batch_op:
        batch_op.alter_column(
            "credit_change",
            existing_type=sa.Integer(),
            type_=sa.Text(),
            existing_nullable=False,
        )


def downgrade() -> None:
    raise RuntimeError("Token amounts cannot be safely downgraded from TEXT to SQLite INTEGER.")


def _column_type(inspector, table: str, column: str) -> str | None:
    for column_info in inspector.get_columns(table):
        if column_info["name"] == column:
            return str(column_info["type"]).upper()
    return None
