"""Merge the OW 0.11.0 upstream head with the Circle fork line

Revision ID: ow_0_11_0_fork_merge
Revises: workout_change_feed, e9413ac05e3b

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "ow_0_11_0_fork_merge"
down_revision: Union[str, None] = ("workout_change_feed", "e9413ac05e3b")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
