import hashlib
import json

from app.schemas.enums import ProviderName


def build_upstream_source_key(
    *,
    provider: ProviderName,
    writer_id: str | None,
    device_id: str | None,
    device_model: str | None,
    device_type: str | None,
) -> str:
    """Build OW's stable upstream lineage key from provider-owned identity.

    Display names and software versions are intentionally excluded because they
    can change without the physical writer/device lineage changing.  A provider
    that does not expose a device identifier falls back to its hardware model;
    this is explicit upstream provenance, not a Circle selection key.
    """

    payload = [
        provider.value,
        writer_id or provider.value,
        device_id or device_model,
        device_type,
    ]
    digest = hashlib.sha256(json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()
    return f"ow-source-v1:{digest}"
