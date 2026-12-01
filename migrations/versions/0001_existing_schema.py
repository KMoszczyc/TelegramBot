"""Baseline for the schema already deployed before Alembic versioning.

Revision ID: 0001
Revises:
"""

from typing import Sequence, Union

from alembic import op

revision: str = "0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Existing installations already have this schema; fresh installs are created by schema.sql.
    pass


def downgrade() -> None:
    pass
