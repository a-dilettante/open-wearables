"""
Tests for DataSourceRepository.

Regression coverage for the ``data_source.source`` column width: Apple
HealthKit tags on-device data with a source bundle identifier of the form
``com.apple.health.<UUID>`` (53 chars). This overflowed the previous
``VARCHAR(50)`` and aborted the entire SDK import batch with
``StringDataRightTruncation``, so no Apple sleep/records were ever saved.
The column is now ``VARCHAR(100)``.
"""

from sqlalchemy.orm import Session

from app.models import DataSource
from app.repositories.data_source_repository import DataSourceRepository
from app.schemas.enums import ProviderName
from tests.factories import UserFactory

# Realistic Apple HealthKit source bundle id: "com.apple.health." + a UUID.
APPLE_HEALTH_SOURCE = "com.apple.health.ED447642-08FD-4E45-AF20-633C02C83170"


class TestDataSourceRepository:
    """Test suite for DataSourceRepository."""

    def test_apple_health_source_bundle_id_persists(self, db: Session) -> None:
        """A 53-char Apple source bundle id imports without truncation.

        Exercises ``ensure_data_source`` (the SDK import path that failed) and
        asserts the full identifier round-trips — this would raise
        ``StringDataRightTruncation`` against the old ``VARCHAR(50)`` column.
        """
        # Arrange: a source longer than the old 50-char limit.
        assert len(APPLE_HEALTH_SOURCE) > 50
        user = UserFactory()
        repo = DataSourceRepository(DataSource)

        # Act
        created = repo.ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            device_model="Watch7,5",
            source=APPLE_HEALTH_SOURCE,
        )
        db.commit()
        db.expire_all()

        # Assert: stored intact, retrievable by its full identity.
        assert created.source == APPLE_HEALTH_SOURCE
        assert created.source_key is not None
        stored = repo.get_by_identity(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            source_key=created.source_key,
        )
        assert stored is not None
        assert stored.source == APPLE_HEALTH_SOURCE
        assert len(stored.source) == len(APPLE_HEALTH_SOURCE)

    def test_stable_writer_and_device_identity_never_collapses_same_model(self, db: Session) -> None:
        user = UserFactory()
        repo = DataSourceRepository(DataSource)

        first = repo.ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            writer_id="com.example.recorder",
            source="com.example.recorder",
            original_source_name="Recorder",
            device_id="watch-a",
            device_model="Watch7,5",
            device_type="watch",
        )
        second = repo.ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            writer_id="com.example.recorder",
            source="com.example.recorder",
            original_source_name="Recorder",
            device_id="watch-b",
            device_model="Watch7,5",
            device_type="watch",
        )

        assert first.id != second.id
        assert first.source_key != second.source_key

    def test_display_rename_preserves_stable_lineage(self, db: Session) -> None:
        user = UserFactory()
        repo = DataSourceRepository(DataSource)
        first = repo.ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            writer_id="com.example.recorder",
            device_id="watch-a",
            device_model="Watch7,5",
            original_source_name="Old Name",
        )
        renamed = repo.ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            writer_id="com.example.recorder",
            device_id="watch-a",
            device_model="Watch7,5",
            original_source_name="New Name",
        )

        assert renamed.id == first.id
        assert renamed.original_source_name == "New Name"
