"""Link Strava data sources imported before connection provenance to their connection.

The Strava importer created every data source with ``user_connection_id`` NULL,
so the demand refresh refused each of those workouts as
``source_or_connection_changed``. Link them only where the owner has exactly one
Strava connection, so no workout is attributed to a connection that did not
import it.

Revision ID: strava_source_conn_backfill
Revises: strava_demand_refresh
"""

from typing import Sequence, Union

from alembic import op

revision: str = "strava_source_conn_backfill"
down_revision: Union[str, None] = "strava_demand_refresh"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        """
        UPDATE data_source AS ds
        SET user_connection_id = only_connection.id
        FROM (
            SELECT user_id, (array_agg(id))[1] AS id
            FROM user_connection
            WHERE provider = 'strava'
            GROUP BY user_id
            HAVING count(*) = 1
        ) AS only_connection
        WHERE ds.provider = 'strava'
          AND ds.user_connection_id IS NULL
          AND ds.user_id = only_connection.user_id
        """
    )


def downgrade() -> None:
    # The pre-backfill NULLs carried no information worth restoring.
    pass
