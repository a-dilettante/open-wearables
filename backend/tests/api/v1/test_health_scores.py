"""
Tests for health scores endpoint.

Tests cover:
- GET /api/v1/users/{user_id}/health-scores
- Filtering by category, provider, date range
- Authentication
- Empty results
"""

from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.schemas.enums import HealthScoreCategory, ProviderName
from tests.factories import ApiKeyFactory, DataSourceFactory, HealthScoreFactory, UserFactory
from tests.utils import api_key_headers


class TestHealthScoresEndpoint:
    def test_list_health_scores_success(self, client: TestClient, db: Session) -> None:
        user = UserFactory()
        data_source = DataSourceFactory(user=user)
        score1 = HealthScoreFactory(data_source=data_source, category=HealthScoreCategory.SLEEP)
        score2 = HealthScoreFactory(data_source=data_source, category=HealthScoreCategory.RECOVERY)
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
        )

        assert response.status_code == 200
        data = response.json()["data"]
        assert len(data) == 2
        assert any(s["id"] == str(score1.id) for s in data)
        assert any(s["id"] == str(score2.id) for s in data)

    def test_whoop_and_oura_scores_expose_full_source_lineage(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        user = UserFactory()
        whoop_source = DataSourceFactory(
            user=user,
            provider=ProviderName.WHOOP,
            source_key=f"ow-source-v1:{'a' * 64}",
            writer_id="whoop",
            device_id="whoop-device-5",
            device_model="WHOOP 5.0",
            device_type="band",
            original_source_name="WHOOP",
            recording_method="automatic",
        )
        oura_source = DataSourceFactory(
            user=user,
            provider=ProviderName.OURA,
            source_key=f"ow-source-v1:{'b' * 64}",
            writer_id="oura",
            device_id="oura-ring-4",
            device_model="Oura Ring 4",
            device_type="ring",
            original_source_name="Oura",
            recording_method="automatic",
        )
        whoop_score = HealthScoreFactory(
            data_source=whoop_source,
            provider=ProviderName.WHOOP,
            category=HealthScoreCategory.RECOVERY,
            provider_resource_id="whoop-cycle-42",
        )
        oura_score = HealthScoreFactory(
            data_source=oura_source,
            provider=ProviderName.OURA,
            category=HealthScoreCategory.READINESS,
            provider_resource_id="oura-readiness-84",
        )
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
        )

        assert response.status_code == 200
        by_id = {row["id"]: row for row in response.json()["data"]}
        assert by_id[str(whoop_score.id)]["provider_resource_id"] == "whoop-cycle-42"
        assert by_id[str(whoop_score.id)]["source"] == {
            "provider": "whoop",
            "source": "whoop",
            "device": "whoop-device-5",
            "device_type": "band",
            "source_name": "WHOOP",
            "device_model": "WHOOP 5.0",
            "upstream_source_key": f"ow-source-v1:{'a' * 64}",
            "recording_method": "automatic",
            "device_name": "WHOOP 5.0",
        }
        assert by_id[str(oura_score.id)]["provider_resource_id"] == "oura-readiness-84"
        assert by_id[str(oura_score.id)]["source"] == {
            "provider": "oura",
            "source": "oura",
            "device": "oura-ring-4",
            "device_type": "ring",
            "source_name": "Oura",
            "device_model": "Oura Ring 4",
            "upstream_source_key": f"ow-source-v1:{'b' * 64}",
            "recording_method": "automatic",
            "device_name": "Oura Ring 4",
        }

    def test_mutable_device_model_is_never_promoted_to_stable_device_id(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        user = UserFactory()
        source = DataSourceFactory(
            user=user,
            provider=ProviderName.WHOOP,
            source_key=f"ow-source-v1:{'c' * 64}",
            writer_id="whoop",
            device_id=None,
            device_model="WHOOP 5.0",
            device_type="band",
            original_source_name="My renamed WHOOP",
            recording_method="automatic",
        )
        score = HealthScoreFactory(
            data_source=source,
            provider=ProviderName.WHOOP,
            category=HealthScoreCategory.RECOVERY,
            provider_resource_id="whoop-cycle-without-device-id",
        )
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
        )

        assert response.status_code == 200
        payload = next(row for row in response.json()["data"] if row["id"] == str(score.id))
        assert payload["source"]["device"] is None
        assert payload["source"]["device_model"] == "WHOOP 5.0"
        assert payload["source"]["source_name"] == "My renamed WHOOP"
        assert payload["source"]["upstream_source_key"] == source.source_key

    def test_list_health_scores_empty(self, client: TestClient, db: Session) -> None:
        user = UserFactory()
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
        )

        assert response.status_code == 200
        assert response.json()["data"] == []
        assert response.json()["pagination"]["total_count"] == 0

    def test_list_health_scores_filter_by_category(self, client: TestClient, db: Session) -> None:
        user = UserFactory()
        data_source = DataSourceFactory(user=user)
        sleep_score = HealthScoreFactory(data_source=data_source, category=HealthScoreCategory.SLEEP)
        HealthScoreFactory(data_source=data_source, category=HealthScoreCategory.RECOVERY)
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
            params={"category": "sleep"},
        )

        assert response.status_code == 200
        data = response.json()["data"]
        assert len(data) == 1
        assert data[0]["id"] == str(sleep_score.id)

    def test_list_health_scores_filter_by_provider(self, client: TestClient, db: Session) -> None:
        user = UserFactory()
        data_source = DataSourceFactory(user=user)
        garmin_score = HealthScoreFactory(data_source=data_source, provider=ProviderName.GARMIN)
        HealthScoreFactory(data_source=data_source, provider=ProviderName.OURA)
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
            params={"provider": "garmin"},
        )

        assert response.status_code == 200
        data = response.json()["data"]
        assert len(data) == 1
        assert data[0]["id"] == str(garmin_score.id)

    def test_list_health_scores_filter_by_date_range(self, client: TestClient, db: Session) -> None:
        user = UserFactory()
        data_source = DataSourceFactory(user=user)
        now = datetime.now(timezone.utc)
        HealthScoreFactory(data_source=data_source, recorded_at=now - timedelta(days=1))
        HealthScoreFactory(data_source=data_source, recorded_at=now - timedelta(days=10))
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user.id}/health-scores",
            headers=api_key_headers(api_key.id),
            params={
                "start_date": (now - timedelta(days=3)).isoformat(),
                "end_date": now.isoformat(),
            },
        )

        assert response.status_code == 200
        assert len(response.json()["data"]) == 1

    def test_list_health_scores_requires_auth(self, client: TestClient, db: Session) -> None:
        user = UserFactory()

        response = client.get(f"/api/v1/users/{user.id}/health-scores")

        assert response.status_code == 401

    def test_list_health_scores_only_returns_own_user_scores(self, client: TestClient, db: Session) -> None:
        user_a = UserFactory()
        user_b = UserFactory()
        HealthScoreFactory(data_source=DataSourceFactory(user=user_a))
        HealthScoreFactory(data_source=DataSourceFactory(user=user_b))
        api_key = ApiKeyFactory()

        response = client.get(
            f"/api/v1/users/{user_a.id}/health-scores",
            headers=api_key_headers(api_key.id),
        )

        assert response.status_code == 200
        assert len(response.json()["data"]) == 1
