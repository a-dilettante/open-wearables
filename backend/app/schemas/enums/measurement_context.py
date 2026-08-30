from enum import StrEnum


class MeasurementContext(StrEnum):
    """Provider-observed context for a time-series measurement.

    ``unknown`` is deliberately ineligible for context-sensitive wellness
    selection.  Importers should use a more specific value only when the
    provider payload defines that context; consumers must not infer it from a
    clock time alone.
    """

    UNKNOWN = "unknown"
    RAW = "raw"
    DAILY = "daily"
    BASAL = "basal"
    OVERNIGHT = "overnight"
    WAKING = "waking"
    SPOT = "spot"
    SLEEP_HR_PROXY = "sleep_hr_proxy"
    PROVIDER_RECOVERY = "provider_recovery"
