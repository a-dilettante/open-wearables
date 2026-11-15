from .api_key import ApiKey
from .application import Application
from .archival_setting import ArchivalSetting
from .data_migration import DataMigration
from .data_point_series_archive import DataPointSeriesArchive
from .data_source import DataSource
from .data_type_coverage import DataTypeCoverage
from .developer import Developer
from .device_type_priority import DeviceTypePriority
from .event_record import EventRecord
from .event_record_aggregate import EventRecordAggregate
from .event_record_detail import DetailType, EventRecordDetail
from .garmin_personal import GarminPersonalCheckpoint, GarminPersonalOutcome, GarminPersonalRecord
from .health_score import HealthScore
from .invitation import Invitation
from .meal_details import MealDetails
from .menstrual_cycle_details import MenstrualCycleDetails
from .personal_record import PersonalRecord
from .provider_priority import ProviderPriority
from .provider_setting import ProviderSetting
from .refresh_token import RefreshToken
from .series_aggregate import SeriesAggregate
from .series_sample import SeriesSample
from .series_sample_backup import SeriesSampleBackup
from .series_type_definition import SeriesTypeDefinition
from .sleep_details import SleepDetails
from .strava_activity_refresh import StravaActivityRefresh
from .sync_run import SyncRun
from .sync_run_data_type import SyncRunDataType
from .telemetry_state import TelemetryState
from .user import User
from .user_connection import UserConnection
from .user_invitation_code import UserInvitationCode
from .workout_change import WorkoutChange, WorkoutChangeClock
from .workout_detail_generation import WorkoutDetailGeneration
from .workout_detail_revision_outbox import WorkoutDetailRevisionOutbox
from .workout_detail_upload import WorkoutDetailStagedChunk, WorkoutDetailUpload
from .workout_details import WorkoutDetails
from .workout_recorder import WorkoutRecorderEntry, WorkoutRecorderSnapshot
from .workout_route import WorkoutRouteChunk, WorkoutRouteManifest, WorkoutRoutePart
from .workout_source_identity import WorkoutSourceIdentity
from .workout_stream import WorkoutStreamChunk, WorkoutStreamManifest
from .workout_structure import WorkoutActivityEntry, WorkoutEventEntry

# Single source of truth mapping detail_type -> concrete model, derived from the
# EventRecordDetail subclasses defined above. Adding a new detail model (and
# importing it here, as every model must be for the ORM) registers it automatically.
DETAIL_MODELS: dict[DetailType, type[EventRecordDetail]] = {
    model.detail_type: model for model in EventRecordDetail.__subclasses__()
}

__all__ = [
    "ApiKey",
    "Application",
    "ArchivalSetting",
    "DataMigration",
    "Developer",
    "DataSource",
    "DataPointSeriesArchive",
    "DeviceTypePriority",
    "Invitation",
    "ProviderPriority",
    "ProviderSetting",
    "RefreshToken",
    "User",
    "UserConnection",
    "UserInvitationCode",
    "EventRecord",
    "EventRecordAggregate",
    "EventRecordDetail",
    "MealDetails",
    "MenstrualCycleDetails",
    "SleepDetails",
    "WorkoutDetails",
    # iOS workout-owned detail (HealthKit routes, streams, events, activities)
    "WorkoutSourceIdentity",
    "WorkoutDetailGeneration",
    "WorkoutStreamManifest",
    "WorkoutStreamChunk",
    "WorkoutRecorderSnapshot",
    "WorkoutRecorderEntry",
    "WorkoutRouteManifest",
    "WorkoutRoutePart",
    "WorkoutRouteChunk",
    "WorkoutEventEntry",
    "WorkoutActivityEntry",
    "WorkoutDetailUpload",
    "WorkoutDetailStagedChunk",
    "WorkoutDetailRevisionOutbox",
    "WorkoutChange",
    "WorkoutChangeClock",
    "PersonalRecord",
    "SeriesSample",
    "SeriesSampleBackup",
    "DataTypeCoverage",
    "SeriesAggregate",
    "SeriesTypeDefinition",
    "SyncRun",
    "SyncRunDataType",
    "StravaActivityRefresh",
    "HealthScore",
    "GarminPersonalCheckpoint",
    "GarminPersonalRecord",
    "GarminPersonalOutcome",
    "DetailType",
    "DETAIL_MODELS",
    "TelemetryState",
]
