"""Merge the OW 0.8.0 upstream head with the Circle fork line

Revision ID: ow_0_8_0_fork_merge
Revises: sample_value_gps_precision, a7c3e9f1b2d4

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'ow_0_8_0_fork_merge'
down_revision: Union[str, None] = ('sample_value_gps_precision', 'a7c3e9f1b2d4')
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
