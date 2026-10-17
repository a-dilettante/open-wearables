"""Merge the OW 0.10.0 upstream head with the Circle fork line

Revision ID: ow_0_10_0_fork_merge
Revises: strava_source_conn_backfill, c4e7a1d93b52

"""

from typing import Sequence, Union

# revision identifiers, used by Alembic.
revision: str = "ow_0_10_0_fork_merge"
down_revision: Union[str, None] = ("strava_source_conn_backfill", "c4e7a1d93b52")
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
