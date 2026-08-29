"""Best-effort SSE projection for durable historical-session revisions."""

from app.models.historical_sync_session import HistoricalSyncSession
from app.schemas.sync_status import SyncSource, SyncStage, SyncStatus, SyncStatusEvent
from app.services.sync_status_service import emit


def emit_historical_session_revision(session: HistoricalSyncSession) -> None:
    """Publish a revision hint; clients must refetch the authoritative DB projection."""
    state = session.reported_terminal_state or session.state
    if state in {"failed", "expired"}:
        stage, status = SyncStage.FAILED, SyncStatus.FAILED
    elif state == "cancelled":
        stage, status = SyncStage.CANCELLED, SyncStatus.CANCELLED
    elif state in {"complete", "empty", "capped"}:
        stage, status = SyncStage.COMPLETED, SyncStatus.SUCCESS
    elif state == "persisted":
        stage, status = SyncStage.SAVING, SyncStatus.IN_PROGRESS
    elif state == "processing":
        stage, status = SyncStage.PROCESSING, SyncStatus.IN_PROGRESS
    else:
        stage, status = SyncStage.QUEUED, SyncStatus.IN_PROGRESS
    source = SyncSource.BACKFILL if session.provider not in {"apple", "google", "samsung"} else SyncSource.SDK
    emit(
        SyncStatusEvent(
            run_id=f"historical_session_{session.id}",
            user_id=session.user_id,
            provider=session.provider,
            source=source,
            stage=stage,
            status=status,
            metadata={
                "projection": "historical_sync_session_revision",
                "sync_session_id": str(session.id),
                "session_revision": session.revision,
            },
        )
    )
