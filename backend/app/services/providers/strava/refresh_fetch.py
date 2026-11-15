"""Circle fork: the two Strava fetches a demand refresh makes, through the bounded single-attempt client.

Kept out of upstream's ``StravaWorkouts``: it reuses that service's connection repository, OAuth and API
base URL, and nothing else.
"""

from uuid import UUID

from app.database import DbSession
from app.services.providers.api_client_fork import AuthenticatedJsonResponse, make_bounded_authenticated_request
from app.services.providers.strava.coverage import STREAM_KEYS_PARAM
from app.services.providers.strava.workouts import StravaWorkouts

REFRESH_TIMEOUT_SECONDS = 20.0
REFRESH_MAX_RESPONSE_BYTES = 32 * 1024 * 1024


class StravaRefreshFetcher:
    """Fetch one refresh component once, with a bounded timeout, bounded body and no 429 sleep.

    Upstream's sync client retries provider rate limits with long sleeps. A demand refresh runs in a
    bounded worker attempt instead: a 429 is committed as failure evidence with Retry-After so Circle can
    schedule its durable retry without holding a request thread.
    """

    def __init__(self, workouts: StravaWorkouts) -> None:
        self.workouts = workouts

    def _fetch(
        self, db: DbSession, user_id: UUID, endpoint: str, params: dict[str, str] | None = None
    ) -> AuthenticatedJsonResponse:
        return make_bounded_authenticated_request(
            db=db,
            user_id=user_id,
            connection_repo=self.workouts.connection_repo,
            oauth=self.workouts.oauth,
            api_base_url=self.workouts.api_base_url,
            provider_name=self.workouts.provider_name,
            endpoint=endpoint,
            params=params,
            timeout_seconds=REFRESH_TIMEOUT_SECONDS,
            max_response_bytes=REFRESH_MAX_RESPONSE_BYTES,
        )

    def fetch_refresh_detail(self, db: DbSession, user_id: UUID, strava_activity_id: str) -> AuthenticatedJsonResponse:
        """Fetch current detail directly, bypassing all local shortcuts."""
        return self._fetch(db, user_id, f"/api/v3/activities/{strava_activity_id}")

    def fetch_refresh_streams(self, db: DbSession, user_id: UUID, strava_activity_id: str) -> AuthenticatedJsonResponse:
        """Fetch current key-by-type streams directly for this exact workout."""
        return self._fetch(
            db,
            user_id,
            f"/api/v3/activities/{strava_activity_id}/streams",
            {"keys": STREAM_KEYS_PARAM, "key_by_type": "true"},
        )
