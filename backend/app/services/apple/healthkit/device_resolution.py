"""Device resolution utilities for mobile SDK data."""

from dataclasses import dataclass

from app.schemas.providers.mobile_sdk import OSVersion, SourceInfo


@dataclass(frozen=True)
class ResolvedSourceIdentity:
    """Stable writer/device identity plus mutable display metadata."""

    writer_id: str | None
    source_name: str | None
    device_id: str | None
    device_model: str | None
    device_type: str | None
    software_version: str | None
    recording_method: str | None


def _format_os_version(os_version: OSVersion | None) -> str | None:
    if not os_version:
        return None
    return f"{os_version.major_version}.{os_version.minor_version}.{os_version.patch_version}"


def extract_device_info(source: SourceInfo | None) -> ResolvedSourceIdentity:
    if source is None:
        return ResolvedSourceIdentity(None, None, None, None, None, None, None)

    writer_id = source.bundle_identifier or source.app_id
    source_name = source.name or source.device_name
    device_model = source.device_model or source.product_type
    device_type = str(source.device_type) if source.device_type is not None else None
    recording_method = str(source.recording_method) if source.recording_method is not None else None
    software_version = _format_os_version(source.operating_system_version) or source.device_software_version
    return ResolvedSourceIdentity(
        writer_id=writer_id,
        source_name=source_name,
        device_id=source.device_id,
        device_model=device_model,
        device_type=device_type,
        software_version=software_version,
        recording_method=recording_method,
    )
