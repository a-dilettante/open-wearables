"""outbox deletion events survive the cascade

Stage 1 gave workout_detail_revision_outbox two NOT NULL foreign keys with
ON DELETE CASCADE. That is correct for a publication event, which describes a
generation that exists, but it makes a *deletion* event impossible: the row
announcing "this workout was removed" would be destroyed by the very cascade it
is reporting, and the consumer would never learn the workout is gone.

Both columns become nullable with ON DELETE SET NULL. A deletion event is
written with null foreign keys and carries the identifiers in its JSONB payload
instead, so it outlives the workout and every generation the workout owned.
Publication events still populate both keys.

Revision ID: a7c4e91b2f68
Revises: d3f7a1c95b40

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "a7c4e91b2f68"
down_revision: Union[str, None] = "d3f7a1c95b40"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE = "workout_detail_revision_outbox"
_EVENT_RECORD_FK = "workout_detail_revision_outbox_event_record_id_fkey"
_GENERATION_FK = "workout_detail_revision_outbox_generation_id_fkey"


def upgrade() -> None:
    op.drop_constraint(_EVENT_RECORD_FK, _TABLE, type_="foreignkey")
    op.drop_constraint(_GENERATION_FK, _TABLE, type_="foreignkey")

    op.alter_column(_TABLE, "event_record_id", existing_type=sa.UUID(), nullable=True)
    op.alter_column(_TABLE, "generation_id", existing_type=sa.UUID(), nullable=True)

    op.create_foreign_key(
        _EVENT_RECORD_FK,
        _TABLE,
        "event_record",
        ["event_record_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        _GENERATION_FK,
        _TABLE,
        "workout_detail_generation",
        ["generation_id"],
        ["id"],
        ondelete="SET NULL",
    )


def downgrade() -> None:
    op.drop_constraint(_EVENT_RECORD_FK, _TABLE, type_="foreignkey")
    op.drop_constraint(_GENERATION_FK, _TABLE, type_="foreignkey")

    # Rows detached by a SET NULL - and every deletion event - cannot satisfy a
    # NOT NULL foreign key, so they go with the downgrade. They are undelivered
    # notifications about objects that no longer exist, not source data.
    op.execute(sa.text(f"DELETE FROM {_TABLE} WHERE event_record_id IS NULL OR generation_id IS NULL"))

    op.alter_column(_TABLE, "event_record_id", existing_type=sa.UUID(), nullable=False)
    op.alter_column(_TABLE, "generation_id", existing_type=sa.UUID(), nullable=False)

    op.create_foreign_key(
        _EVENT_RECORD_FK,
        _TABLE,
        "event_record",
        ["event_record_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.create_foreign_key(
        _GENERATION_FK,
        _TABLE,
        "workout_detail_generation",
        ["generation_id"],
        ["id"],
        ondelete="CASCADE",
    )
