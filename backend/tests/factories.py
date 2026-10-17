"""
Factory-boy factories for creating test data.

Usage:
    from tests.factories import UserFactory, DeveloperFactory
    user = UserFactory()  # Session set automatically via conftest fixture
    developer = DeveloperFactory(email="custom@example.com")
"""

from __future__ import annotations

import gzip
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4

import factory
from factory import LazyAttribute, LazyFunction, Sequence

from app.models import (
    ApiKey,
    Application,
    DataPointSeries,
    DataSource,
    Developer,
    EventRecord,
    HealthScore,
    MealDetails,
    PersonalRecord,
    ProviderSetting,
    SeriesTypeDefinition,
    SleepDetails,
    User,
    UserConnection,
    WorkoutActivityEntry,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutDetails,
    WorkoutDetailStagedChunk,
    WorkoutDetailUpload,
    WorkoutEventEntry,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutSourceIdentity,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import HealthScoreCategory, ProviderName
from app.utils.security import get_password_hash, hash_api_key


class BaseFactory(factory.alchemy.SQLAlchemyModelFactory):
    """Base factory for all SQLAlchemy models."""

    class Meta:
        abstract = True
        sqlalchemy_session = None  # Set per-test via conftest fixture
        sqlalchemy_session_persistence = "flush"  # Don't commit, let test handle rollback


class SeriesTypeDefinitionFactory(BaseFactory):
    """Factory for SeriesTypeDefinition model.

    Note: heart_rate and other standard series types are seeded at session scope.
    Use get_or_create_heart_rate() for tests that need the heart_rate type.
    """

    class Meta:
        model = SeriesTypeDefinition

    code = factory.Sequence(lambda n: f"test_series_type_{n}")
    unit = "test_unit"

    @classmethod
    def get_or_create_heart_rate(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded heart_rate series type (ID=1)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 1).first()
            if existing:
                return existing
        # Fallback: create new one (shouldn't happen with proper seeding)
        return cls(id=1, code="heart_rate", unit="bpm")

    @classmethod
    def get_or_create_steps(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded steps series type (ID=80)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 80).first()
            if existing:
                return existing
        # Fallback: create new one (shouldn't happen with proper seeding)
        return cls(id=80, code="steps", unit="count")

    @classmethod
    def get_or_create_energy(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded energy (active calories) series type (ID=81)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 81).first()
            if existing:
                return existing
        return cls(id=81, code="energy", unit="kcal")

    @classmethod
    def get_or_create_basal_energy(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded basal_energy series type (ID=82)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 82).first()
            if existing:
                return existing
        return cls(id=82, code="basal_energy", unit="kcal")

    @classmethod
    def get_or_create_total_energy(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded total_energy series type (ID=89)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 89).first()
            if existing:
                return existing
        return cls(id=89, code="total_energy", unit="kcal")

    @classmethod
    def get_or_create_distance_walking_running(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded distance_walking_running series type (ID=100)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 100).first()
            if existing:
                return existing
        return cls(id=100, code="distance_walking_running", unit="meters")

    @classmethod
    def get_or_create_flights_climbed(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded flights_climbed series type (ID=86)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 86).first()
            if existing:
                return existing
        return cls(id=86, code="flights_climbed", unit="count")

    @classmethod
    def get_or_create_active_time(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded active_time series type (ID=88)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 88).first()
            if existing:
                return existing
        return cls(id=88, code="active_time", unit="minutes")

    @classmethod
    def get_or_create_weight(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded weight series type (ID=41)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 41).first()
            if existing:
                return existing
        return cls(id=41, code="weight", unit="kg")

    @classmethod
    def get_or_create_height(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded height series type (ID=40)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 40).first()
            if existing:
                return existing
        return cls(id=40, code="height", unit="cm")

    @classmethod
    def get_or_create_body_fat_percentage(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded body_fat_percentage series type (ID=42)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 42).first()
            if existing:
                return existing
        return cls(id=42, code="body_fat_percentage", unit="percent")

    @classmethod
    def get_or_create_lean_body_mass(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded lean_body_mass series type (ID=44)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 44).first()
            if existing:
                return existing
        return cls(id=44, code="lean_body_mass", unit="kg")

    @classmethod
    def get_or_create_resting_heart_rate(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded resting_heart_rate series type (ID=2)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 2).first()
            if existing:
                return existing
        return cls(id=2, code="resting_heart_rate", unit="bpm")

    @classmethod
    def get_or_create_heart_rate_variability_sdnn(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded heart_rate_variability_sdnn series type (ID=3)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 3).first()
            if existing:
                return existing
        return cls(id=3, code="heart_rate_variability_sdnn", unit="ms")

    @classmethod
    def get_or_create_heart_rate_variability_rmssd(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded heart_rate_variability_rmssd series type (ID=7)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 7).first()
            if existing:
                return existing
        return cls(id=7, code="heart_rate_variability_rmssd", unit="ms")

    @classmethod
    def get_or_create_blood_pressure_systolic(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded blood_pressure_systolic series type (ID=22)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 22).first()
            if existing:
                return existing
        return cls(id=22, code="blood_pressure_systolic", unit="mmHg")

    @classmethod
    def get_or_create_blood_pressure_diastolic(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded blood_pressure_diastolic series type (ID=23)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 23).first()
            if existing:
                return existing
        return cls(id=23, code="blood_pressure_diastolic", unit="mmHg")

    @classmethod
    def get_or_create_body_temperature(cls) -> SeriesTypeDefinition:
        """Get the pre-seeded body_temperature series type (ID=45)."""
        session = cls._meta.sqlalchemy_session
        if session:
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == 45).first()
            if existing:
                return existing
        return cls(id=45, code="body_temperature", unit="celsius")


class UserFactory(BaseFactory):
    """Factory for User model."""

    class Meta:
        model = User

    id = LazyFunction(uuid4)
    created_at = LazyFunction(lambda: datetime.now(timezone.utc))
    email = factory.Faker("email")
    first_name = factory.Faker("first_name")
    last_name = factory.Faker("last_name")
    external_user_id = None
    is_seed = False


class PersonalRecordFactory(BaseFactory):
    """Factory for PersonalRecord model."""

    class Meta:
        model = PersonalRecord

    id = LazyFunction(uuid4)
    user = factory.SubFactory(UserFactory)
    birth_date = None
    sex = None
    gender = None


class DeveloperFactory(BaseFactory):
    """Factory for Developer model."""

    class Meta:
        model = Developer

    id = LazyFunction(uuid4)
    created_at = LazyFunction(lambda: datetime.now(timezone.utc))
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))
    email = factory.Faker("email")
    hashed_password = LazyAttribute(
        lambda o: f"hashed_{o.password}" if hasattr(o, "password") else "hashed_test_password",
    )

    class Params:
        password = "test_password"


class ApiKeyFactory(BaseFactory):
    """Factory for ApiKey model.

    Only the hash of the key is persisted, so the raw value is exposed on the created
    instance as ``plain_key`` for tests that need to authenticate with it.
    """

    class Meta:
        model = ApiKey

    id = LazyFunction(uuid4)
    name = Sequence(lambda n: f"Test API Key {n}")
    created_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[ApiKey], *args: Any, **kwargs: Any) -> ApiKey:
        """Override create to handle developer relationship and key hashing."""
        developer = kwargs.pop("developer", None)
        # Remove any stale created_by that might have been set
        kwargs.pop("created_by", None)
        if developer is None:
            # Create a developer if not provided
            developer = DeveloperFactory()
        kwargs["created_by"] = developer.id

        plain_key = kwargs.pop("plain_key", None) or f"sk-{uuid4().hex[:32]}"
        kwargs.setdefault("key_hash", hash_api_key(plain_key))
        kwargs.setdefault("key_prefix", plain_key[:10])
        api_key = super()._create(model_class, *args, **kwargs)
        api_key.plain_key = plain_key  # type: ignore[attr-defined]
        return api_key


class ApplicationFactory(BaseFactory):
    """Factory for Application model (SDK apps)."""

    class Meta:
        model = Application

    id = LazyFunction(uuid4)
    app_id = LazyFunction(lambda: f"app_{uuid4().hex[:32]}")
    name = Sequence(lambda n: f"Test Application {n}")
    created_at = LazyFunction(lambda: datetime.now(timezone.utc))
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[Application], *args: Any, **kwargs: Any) -> Application:
        """Override create to handle developer relationship and password hashing."""
        developer = kwargs.pop("developer", None)
        # Remove any stale developer_id that might have been set
        kwargs.pop("developer_id", None)
        if developer is None:
            # Create a developer if not provided
            developer = DeveloperFactory()
        kwargs["developer_id"] = developer.id

        # Handle app_secret -> app_secret_hash conversion with real bcrypt
        # Default to "test_app_secret" if not provided
        app_secret = kwargs.pop("app_secret", "test_app_secret")
        if "app_secret_hash" not in kwargs:
            kwargs["app_secret_hash"] = get_password_hash(app_secret)

        return super()._create(model_class, *args, **kwargs)


class DataSourceFactory(BaseFactory):
    """Factory for DataSource model."""

    class Meta:
        model = DataSource

    id = LazyFunction(uuid4)
    provider = ProviderName.APPLE
    device_model = LazyFunction(lambda: f"TestDevice-{uuid4().hex[:8]}")
    software_version = "1.0.0"
    source = "apple_health_sdk"
    device_type = "watch"

    @classmethod
    def _create(
        cls,
        model_class: type[DataSource],
        *args: Any,
        **kwargs: Any,
    ) -> DataSource:
        user = kwargs.pop("user", None)
        kwargs.pop("user_id", None)

        if user is None:
            user = UserFactory()
        kwargs["user_id"] = user.id

        # Handle provider parameter (ProviderName enum -> enum value)
        provider = kwargs.get("provider")
        if provider is not None and isinstance(provider, str):
            try:
                kwargs["provider"] = ProviderName(provider)
            except ValueError:
                kwargs["provider"] = ProviderName.UNKNOWN

        return super()._create(model_class, *args, **kwargs)


# Backward-compatible alias for tests still using the old name
DataSourceFactory = DataSourceFactory


class UserConnectionFactory(BaseFactory):
    """Factory for UserConnection model."""

    class Meta:
        model = UserConnection

    id = LazyFunction(uuid4)
    provider = "garmin"
    provider_user_id = LazyFunction(lambda: f"provider_{uuid4().hex[:8]}")
    provider_username = factory.Faker("user_name")
    access_token = LazyFunction(lambda: f"access_{uuid4().hex}")  # Optional for SDK providers
    refresh_token = LazyFunction(lambda: f"refresh_{uuid4().hex}")
    # Optional for SDK providers
    token_expires_at = LazyFunction(lambda: datetime.now(timezone.utc) + timedelta(days=1))
    scope = "read_all"
    status = ConnectionStatus.ACTIVE
    last_synced_at = None
    created_at = LazyFunction(lambda: datetime.now(timezone.utc))
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[UserConnection], *args: Any, **kwargs: Any) -> UserConnection:
        """Override create to handle user relationship."""
        user = kwargs.pop("user", None)
        # Remove any stale user_id that might have been set
        kwargs.pop("user_id", None)
        # Handle common field name mistakes
        if "provider_name" in kwargs:
            kwargs["provider"] = kwargs.pop("provider_name")
        if user is None:
            user = UserFactory()
        kwargs["user_id"] = user.id
        return super()._create(model_class, *args, **kwargs)


class EventRecordFactory(BaseFactory):
    """Factory for EventRecord model."""

    class Meta:
        model = EventRecord

    id = LazyFunction(uuid4)
    category = "workout"
    type = "running"
    source_name = "Apple Watch"
    duration_seconds = 3600
    start_datetime = LazyFunction(lambda: datetime.now(timezone.utc))
    end_datetime = LazyAttribute(
        lambda o: datetime.fromtimestamp(o.start_datetime.timestamp() + (o.duration_seconds or 3600), tz=timezone.utc),
    )

    @classmethod
    def _create(cls, model_class: type[EventRecord], *args: Any, **kwargs: Any) -> EventRecord:
        """Override create to handle data_source relationship and type_ alias."""
        # Support both "mapping" (legacy) and "data_source" parameter names
        data_source = kwargs.pop("data_source", None) or kwargs.pop("mapping", None)
        # Remove any stale data_source_id that might have been set
        kwargs.pop("data_source_id", None)
        if data_source is None:
            data_source = DataSourceFactory()
        kwargs["data_source_id"] = data_source.id

        # Handle type_ alias
        if "type_" in kwargs:
            kwargs["type"] = kwargs.pop("type_")

        return super()._create(model_class, *args, **kwargs)


class DataPointSeriesFactory(BaseFactory):
    """Factory for DataPointSeries model."""

    class Meta:
        model = DataPointSeries

    id = LazyFunction(uuid4)
    value = LazyFunction(lambda: Decimal("72.0"))
    recorded_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[DataPointSeries], *args: Any, **kwargs: Any) -> DataPointSeries:
        """Override create to handle relationships."""
        # Support both "mapping" (legacy) and "data_source" parameter names
        data_source = kwargs.pop("data_source", None) or kwargs.pop("mapping", None)
        series_type = kwargs.pop("series_type", None)

        if data_source is None:
            data_source = DataSourceFactory()
        if series_type is None:
            # Use the pre-seeded heart_rate series type
            series_type = SeriesTypeDefinitionFactory.get_or_create_heart_rate()

        kwargs["data_source_id"] = data_source.id
        kwargs["series_type_definition_id"] = series_type.id

        # Convert value to Decimal if needed
        if "value" in kwargs and not isinstance(kwargs["value"], Decimal):
            kwargs["value"] = Decimal(str(kwargs["value"]))

        return super()._create(model_class, *args, **kwargs)


class HealthScoreFactory(BaseFactory):
    """Factory for HealthScore model."""

    class Meta:
        model = HealthScore

    id = LazyFunction(uuid4)
    category = HealthScoreCategory.SLEEP
    value = LazyFunction(lambda: Decimal("75.00"))
    qualifier = "GOOD"
    recorded_at = LazyFunction(lambda: datetime.now(timezone.utc))
    zone_offset = None
    provider = ProviderName.GARMIN
    components = None

    @classmethod
    def _create(cls, model_class: type[HealthScore], *args: Any, **kwargs: Any) -> HealthScore:
        if "data_source_id" in kwargs:
            kwargs.pop("data_source", None)
        else:
            data_source = kwargs.pop("data_source", None)
            if data_source is None:
                data_source = DataSourceFactory()
            kwargs["data_source_id"] = data_source.id
            if "user_id" not in kwargs:
                kwargs["user_id"] = data_source.user_id
        return super()._create(model_class, *args, **kwargs)


class ProviderSettingFactory(BaseFactory):
    """Factory for ProviderSetting model."""

    class Meta:
        model = ProviderSetting

    provider = "garmin"
    is_enabled = True
    live_sync_mode = None


class WorkoutDetailsFactory(BaseFactory):
    """Factory for WorkoutDetails model."""

    class Meta:
        model = WorkoutDetails

    heart_rate_avg = LazyFunction(lambda: Decimal("145.5"))
    heart_rate_max = 175
    heart_rate_min = 95
    steps_count = 8500

    @classmethod
    def _create(cls, model_class: type[WorkoutDetails], *args: Any, **kwargs: Any) -> WorkoutDetails:
        """Override create to handle event_record relationship."""
        event_record = kwargs.pop("event_record", None)
        # Remove any stale record_id that might have been set
        kwargs.pop("record_id", None)
        if event_record is None:
            event_record = EventRecordFactory(category="workout")
        kwargs["record_id"] = event_record.id

        # Convert heart_rate_avg to Decimal if needed
        if "heart_rate_avg" in kwargs and not isinstance(kwargs["heart_rate_avg"], Decimal):
            kwargs["heart_rate_avg"] = Decimal(str(kwargs["heart_rate_avg"]))

        return super()._create(model_class, *args, **kwargs)


class SleepDetailsFactory(BaseFactory):
    """Factory for SleepDetails model."""

    class Meta:
        model = SleepDetails

    sleep_total_duration_minutes = 480  # 8 hours
    sleep_deep_minutes = 120  # 2 hours
    sleep_light_minutes = 240  # 4 hours
    sleep_rem_minutes = 90  # 1.5 hours
    sleep_awake_minutes = 30  # 30 min

    @classmethod
    def _create(cls, model_class: type[SleepDetails], *args: Any, **kwargs: Any) -> SleepDetails:
        """Override create to handle event_record relationship."""
        event_record = kwargs.pop("event_record", None)
        # Remove any stale record_id that might have been set
        kwargs.pop("record_id", None)
        if event_record is None:
            event_record = EventRecordFactory(category="sleep", type="sleep")
        kwargs["record_id"] = event_record.id
        return super()._create(model_class, *args, **kwargs)


class MealDetailsFactory(BaseFactory):
    """Factory for MealDetails model."""

    class Meta:
        model = MealDetails

    title = "Grilled Chicken Breast"
    meal_type = "lunch"
    nutrients = LazyFunction(dict)

    @classmethod
    def _create(cls, model_class: type[MealDetails], *args: Any, **kwargs: Any) -> MealDetails:
        """Override create to handle event_record relationship."""
        event_record = kwargs.pop("event_record", None)
        # Remove any stale record_id that might have been set
        kwargs.pop("record_id", None)
        if event_record is None:
            event_record = EventRecordFactory(category="meal")
        kwargs["record_id"] = event_record.id
        return super()._create(model_class, *args, **kwargs)


# ============================================================================
# iOS workout-owned detail
# ============================================================================


def _synthetic_hash() -> str:
    """A 64-character hex digest stand-in. Deterministic shape, random value."""
    return f"{uuid4().hex}{uuid4().hex}"


def _synthetic_payload() -> bytes:
    """Gzip-compressed columnar JSON, matching the real chunk encoding."""
    return gzip.compress(b'{"t_us":[0,1000000],"v":[131.0,132.0]}')


class WorkoutSourceIdentityFactory(BaseFactory):
    """Factory for WorkoutSourceIdentity model."""

    class Meta:
        model = WorkoutSourceIdentity

    id = LazyFunction(uuid4)
    provider = "apple"
    healthkit_workout_uuid = LazyFunction(lambda: str(uuid4()))
    source_bundle_id = "com.example.recorder"
    healthkit_sync_identifier = None
    healthkit_sync_version = None
    source_name = "Synthetic Watch"
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[WorkoutSourceIdentity], *args: Any, **kwargs: Any) -> WorkoutSourceIdentity:
        """Bind to an event record, defaulting its data source to the same one."""
        event_record = kwargs.pop("event_record", None)
        data_source = kwargs.pop("data_source", None)

        if event_record is None:
            event_record = EventRecordFactory(category="workout", data_source=data_source)
        kwargs.setdefault("event_record_id", event_record.id)
        kwargs.setdefault(
            "data_source_id",
            data_source.id if data_source is not None else event_record.data_source_id,
        )
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailGenerationFactory(BaseFactory):
    """Factory for WorkoutDetailGeneration model."""

    class Meta:
        model = WorkoutDetailGeneration

    id = LazyFunction(uuid4)
    generation_number = Sequence(lambda n: n + 1)
    root_content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    source_sync_version = None
    is_published = False
    published_at = None

    @classmethod
    def _create(cls, model_class: type[WorkoutDetailGeneration], *args: Any, **kwargs: Any) -> WorkoutDetailGeneration:
        """Bind to an event record, creating a workout one when absent."""
        event_record = kwargs.pop("event_record", None)
        if event_record is None:
            event_record = EventRecordFactory(category="workout")
        kwargs.setdefault("event_record_id", event_record.id)

        # A published generation always carries a publication timestamp.
        if kwargs.get("is_published") and kwargs.get("published_at") is None:
            kwargs["published_at"] = datetime.now(timezone.utc)
        return super()._create(model_class, *args, **kwargs)


class _GenerationChildFactory(BaseFactory):
    """Shared parent resolution for the per-generation family tables."""

    class Meta:
        abstract = True

    @classmethod
    def _create(cls, model_class: type[Any], *args: Any, **kwargs: Any) -> Any:
        generation = kwargs.pop("generation", None)
        if generation is None:
            generation = WorkoutDetailGenerationFactory()
        kwargs.setdefault("generation_id", generation.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutStreamManifestFactory(_GenerationChildFactory):
    """Factory for WorkoutStreamManifest model."""

    class Meta:
        model = WorkoutStreamManifest

    id = LazyFunction(uuid4)
    metric = "heart_rate"
    source_key = "synthetic-watch"
    canonical_unit = "count/min"
    source_type_identifier = "HKQuantityTypeIdentifierHeartRate"
    axis = "point"
    availability = "available"
    sample_count = 2
    min_elapsed_us = 0
    max_elapsed_us = 1_000_000
    coverage = LazyFunction(lambda: {"observed_from_us": 0, "observed_through_us": 1_000_000})
    gaps = None
    provenance = LazyFunction(lambda: {"source_name": "Synthetic Watch"})
    content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    observed_at = LazyFunction(lambda: datetime.now(timezone.utc))
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))


class WorkoutStreamChunkFactory(BaseFactory):
    """Factory for WorkoutStreamChunk model."""

    class Meta:
        model = WorkoutStreamChunk

    id = LazyFunction(uuid4)
    chunk_index = 0
    point_count = 2
    start_elapsed_us = 0
    end_elapsed_us = 1_000_000
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    checksum = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutStreamChunk], *args: Any, **kwargs: Any) -> WorkoutStreamChunk:
        """Bind to a stream manifest, creating one when absent."""
        manifest = kwargs.pop("stream_manifest", None)
        if manifest is None:
            manifest = WorkoutStreamManifestFactory()
        kwargs.setdefault("stream_manifest_id", manifest.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutRouteManifestFactory(_GenerationChildFactory):
    """Factory for WorkoutRouteManifest model."""

    class Meta:
        model = WorkoutRouteManifest

    id = LazyFunction(uuid4)
    availability = "available"
    part_count = 1
    point_count = 2
    bounds = LazyFunction(lambda: {"min_lat": 0.0, "max_lat": 0.01, "min_lon": 0.0, "max_lon": 0.01})
    gap_count = 0
    content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    observed_at = LazyFunction(lambda: datetime.now(timezone.utc))
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))


class WorkoutRoutePartFactory(BaseFactory):
    """Factory for WorkoutRoutePart model."""

    class Meta:
        model = WorkoutRoutePart

    id = LazyFunction(uuid4)
    part_index = 0
    source_route_uuid = LazyFunction(lambda: str(uuid4()))
    point_count = 2
    content_hash = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutRoutePart], *args: Any, **kwargs: Any) -> WorkoutRoutePart:
        """Bind to a route manifest, creating one when absent."""
        route_manifest = kwargs.pop("route_manifest", None)
        if route_manifest is None:
            route_manifest = WorkoutRouteManifestFactory()
        kwargs.setdefault("route_manifest_id", route_manifest.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutRouteChunkFactory(BaseFactory):
    """Factory for WorkoutRouteChunk model."""

    class Meta:
        model = WorkoutRouteChunk

    id = LazyFunction(uuid4)
    chunk_index = 0
    point_count = 2
    start_elapsed_us = 0
    end_elapsed_us = 1_000_000
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    checksum = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutRouteChunk], *args: Any, **kwargs: Any) -> WorkoutRouteChunk:
        """Bind to a route part, creating one when absent."""
        route_part = kwargs.pop("route_part", None)
        if route_part is None:
            route_part = WorkoutRoutePartFactory()
        kwargs.setdefault("route_part_id", route_part.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutEventEntryFactory(_GenerationChildFactory):
    """Factory for WorkoutEventEntry model."""

    class Meta:
        model = WorkoutEventEntry

    id = LazyFunction(uuid4)
    event_index = 0
    event_type = "lap"
    start_timestamp = LazyFunction(lambda: datetime.now(timezone.utc))
    end_timestamp = None
    start_elapsed_us = 0
    end_elapsed_us = None
    source_metadata = None
    content_id = LazyFunction(_synthetic_hash)


class WorkoutActivityEntryFactory(_GenerationChildFactory):
    """Factory for WorkoutActivityEntry model."""

    class Meta:
        model = WorkoutActivityEntry

    id = LazyFunction(uuid4)
    position = 0
    activity_uuid = LazyFunction(lambda: str(uuid4()))
    activity_type = "running"
    start_timestamp = LazyFunction(lambda: datetime.now(timezone.utc))
    end_timestamp = None
    start_elapsed_us = 0
    end_elapsed_us = None
    statistics = None
    configuration = None
    content_hash = LazyFunction(_synthetic_hash)


class WorkoutDetailUploadFactory(BaseFactory):
    """Factory for WorkoutDetailUpload model."""

    class Meta:
        model = WorkoutDetailUpload

    id = LazyFunction(uuid4)
    upload_id = Sequence(lambda n: f"synthetic-upload-{n}")
    identity_envelope = LazyFunction(lambda: {"provider": "apple", "healthkit_workout_uuid": str(uuid4())})
    expected_families = LazyFunction(dict)
    schema_version = 1
    state = "staging"
    failure_reason = None
    published_generation_id = None
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))
    expires_at = LazyFunction(lambda: datetime.now(timezone.utc) + timedelta(days=1))

    @classmethod
    def _create(cls, model_class: type[WorkoutDetailUpload], *args: Any, **kwargs: Any) -> WorkoutDetailUpload:
        """Bind to a data source, creating one when absent."""
        data_source = kwargs.pop("data_source", None)
        if data_source is None:
            data_source = DataSourceFactory()
        kwargs.setdefault("data_source_id", data_source.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailStagedChunkFactory(BaseFactory):
    """Factory for WorkoutDetailStagedChunk model."""

    class Meta:
        model = WorkoutDetailStagedChunk

    id = LazyFunction(uuid4)
    family = "stream"
    metric = "heart_rate"
    part_index = 0
    chunk_index = 0
    checksum = LazyFunction(_synthetic_hash)
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(
        cls, model_class: type[WorkoutDetailStagedChunk], *args: Any, **kwargs: Any
    ) -> WorkoutDetailStagedChunk:
        """Bind to an upload, creating one when absent."""
        upload = kwargs.pop("upload", None)
        if upload is None:
            upload = WorkoutDetailUploadFactory()
        kwargs.setdefault("upload_pk", upload.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailRevisionOutboxFactory(BaseFactory):
    """Factory for WorkoutDetailRevisionOutbox model."""

    class Meta:
        model = WorkoutDetailRevisionOutbox

    id = LazyFunction(uuid4)
    event_type = "published"
    delivered_at = None
    attempts = 0

    @classmethod
    def _create(
        cls, model_class: type[WorkoutDetailRevisionOutbox], *args: Any, **kwargs: Any
    ) -> WorkoutDetailRevisionOutbox:
        """Bind to a generation and its owning event record."""
        generation = kwargs.pop("generation", None)
        if generation is None:
            generation = WorkoutDetailGenerationFactory()
        kwargs.setdefault("generation_id", generation.id)
        kwargs.setdefault("event_record_id", generation.event_record_id)
        # Identifiers and hashes only - never points or coordinates.
        kwargs.setdefault(
            "payload",
            {
                "event_record_id": str(generation.event_record_id),
                "generation_id": str(generation.id),
                "root_content_hash": generation.root_content_hash,
            },
        )
        return super()._create(model_class, *args, **kwargs)


__all__ = [
    "BaseFactory",
    "SeriesTypeDefinitionFactory",
    "UserFactory",
    "DeveloperFactory",
    "ApiKeyFactory",
    "ApplicationFactory",
    "DataSourceFactory",
    "DataSourceFactory",  # Backward-compatible alias for DataSourceFactory
    "UserConnectionFactory",
    "EventRecordFactory",
    "DataPointSeriesFactory",
    "ProviderSettingFactory",
    "WorkoutDetailsFactory",
    "SleepDetailsFactory",
    "MealDetailsFactory",
    "WorkoutSourceIdentityFactory",
    "WorkoutDetailGenerationFactory",
    "WorkoutStreamManifestFactory",
    "WorkoutStreamChunkFactory",
    "WorkoutRouteManifestFactory",
    "WorkoutRoutePartFactory",
    "WorkoutRouteChunkFactory",
    "WorkoutEventEntryFactory",
    "WorkoutActivityEntryFactory",
    "WorkoutDetailUploadFactory",
    "WorkoutDetailStagedChunkFactory",
    "WorkoutDetailRevisionOutboxFactory",
]
