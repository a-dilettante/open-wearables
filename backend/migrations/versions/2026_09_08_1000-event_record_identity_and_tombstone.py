"""Give event_record a source-owned identity and a tombstone instead of a delete.

Revision ID: event_record_identity_and_tombstone
Revises: sdk_metric_identity_indexes
"""

import sqlalchemy as sa
from alembic import op

revision = "event_record_identity_and_tombstone"
down_revision = "sdk_metric_identity_indexes"
branch_labels = None
depends_on = None

# Rows that already share (data_source_id, external_id) are, by definition,
# copies of one workout that the old "mint a new uuid every batch" path left
# behind. The index below cannot be created while they exist.
#
# The oldest row wins: it is the one the rest of the system already references
# (detail, owned-detail generations, webhooks already delivered). The losers are
# tombstoned rather than destroyed - nothing that already read them changes
# meaning - and give up the external id, since identity now belongs to the
# survivor. Idempotent: a second run finds no live duplicates.
DEDUPE_DUPLICATE_EXTERNAL_IDS = sa.text("""
    WITH ranked AS (
        SELECT
            id,
            ROW_NUMBER() OVER (
                PARTITION BY data_source_id, external_id
                ORDER BY created_at ASC, id ASC
            ) AS position
        FROM event_record
        WHERE external_id IS NOT NULL
    )
    UPDATE event_record
    SET deleted_at = COALESCE(deleted_at, now()),
        external_id = NULL
    WHERE id IN (SELECT id FROM ranked WHERE position > 1)
""")


def upgrade() -> None:
    op.add_column("event_record", sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True))
    op.execute(DEDUPE_DUPLICATE_EXTERNAL_IDS)
    op.create_index(
        "uq_event_record_source_external_id",
        "event_record",
        ["data_source_id", "external_id"],
        unique=True,
        postgresql_where=sa.text("external_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_event_record_source_external_id", table_name="event_record")
    op.drop_column("event_record", "deleted_at")
