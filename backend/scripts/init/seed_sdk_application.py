#!/usr/bin/env python3
"""Create or verify an SDK application from optional environment settings."""

from pydantic import SecretStr

from app.config import settings
from app.database import SessionLocal
from app.services import application_service, developer_service


def seed_sdk_application(app_id: str | None, app_secret: SecretStr | None, name: str) -> None:
    """Create or verify the configured SDK application without exposing its secret."""
    if app_id is None and app_secret is None:
        print("SDK application credentials are not configured, skipping seed.")
        return

    if app_id is None or app_secret is None:
        raise RuntimeError("SDK_APPLICATION_ID and SDK_APPLICATION_SECRET must be configured together.")

    normalized_app_id = app_id.strip()
    plain_secret = app_secret.get_secret_value()
    normalized_name = name.strip()

    if not normalized_app_id:
        raise RuntimeError("SDK_APPLICATION_ID cannot be empty.")
    if not plain_secret.strip():
        raise RuntimeError("SDK_APPLICATION_SECRET cannot be empty.")
    if not normalized_name:
        raise RuntimeError("SDK_APPLICATION_NAME cannot be empty.")

    with SessionLocal() as db:
        developers = developer_service.crud.get_all(
            db,
            filters={},
            offset=0,
            limit=1,
            sort_by="created_at",
        )
        if not developers:
            raise RuntimeError("No developer account exists; seed the admin account first.")

        application, created = application_service.ensure_seeded_application(
            db,
            developers[0].id,
            app_id=normalized_app_id,
            app_secret=plain_secret,
            name=normalized_name,
        )
        action = "Created" if created else "Verified"
        print(f"✓ {action} configured SDK application: {application.app_id}")


if __name__ == "__main__":
    seed_sdk_application(
        settings.sdk_application_id,
        settings.sdk_application_secret,
        settings.sdk_application_name,
    )
