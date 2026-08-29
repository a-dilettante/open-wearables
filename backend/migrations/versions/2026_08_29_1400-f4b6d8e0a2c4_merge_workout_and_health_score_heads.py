"""merge the workout-detail and health-score migration branches

Revision ID: f4b6d8e0a2c4
Revises: a7c4e91b2f68, dc5ac28c4b94
"""

from typing import Sequence, Union


revision: str = "f4b6d8e0a2c4"
down_revision: Union[str, tuple[str, str], None] = ("a7c4e91b2f68", "dc5ac28c4b94")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Merge the migration branches without applying additional SQL."""


def downgrade() -> None:
    """Split back into the two parent branches without applying additional SQL."""
