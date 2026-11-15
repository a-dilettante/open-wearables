"""Merge the pre-existing runtime head with owned-detail fidelity heads."""

revision = "workout_detail_chain_merge"
down_revision = ("apple_sample_fidelity", "workout_detail_revision_relay", "dc5ac28c4b94")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
