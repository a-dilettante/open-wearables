"""Typed, per-original-item evidence returned by provider importers.

These values deliberately describe original provider items rather than database
row counts.  A single provider summary can expand into many canonical rows.
"""

from typing import Any, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

MaterializationDropReason = Literal[
    "validation_error",
    "unsupported_type",
    "missing_identity",
    "not_materialized",
    "duplicate",
    "outside_window",
    "provider_limited",
    "account_deleted",
]


class IndexedProviderItem(BaseModel):
    """A raw callback item with its immutable position in the original array."""

    model_config = ConfigDict(frozen=True)

    original_index: int = Field(ge=0)
    item_key: str = Field(min_length=1, max_length=160)
    provider_item_id: str | None = Field(default=None, max_length=200)
    payload: dict[str, Any]

    @classmethod
    def garmin(cls, summary_type: str, original_index: int, payload: dict[str, Any]) -> Self:
        collection = "workouts" if summary_type in {"activities", "activityDetails"} else (
            "sleep" if summary_type == "sleeps" else "records"
        )
        provider_item_id = next(
            (
                str(value)
                for key in ("activityId", "summaryId", "measurementId")
                if (value := payload.get(key)) is not None and str(value)
            ),
            None,
        )
        if provider_item_id is None and isinstance(payload.get("summary"), dict):
            nested_id = payload["summary"].get("activityId") or payload["summary"].get("summaryId")
            provider_item_id = str(nested_id) if nested_id is not None else None
        return cls(
            original_index=original_index,
            item_key=f"{collection}:{original_index}",
            provider_item_id=provider_item_id,
            payload=payload,
        )


class ItemMaterializationResult(BaseModel):
    """Canonical-or-dropped outcome for exactly one original provider item."""

    model_config = ConfigDict(frozen=True)

    original_index: int = Field(ge=0)
    item_key: str = Field(min_length=1, max_length=160)
    provider_item_id: str | None = Field(default=None, max_length=200)
    disposition: Literal["canonicalized", "dropped"]
    canonical_workout_ids: tuple[UUID, ...] = ()
    canonical_metric_ids: tuple[UUID, ...] = ()
    canonical_sleep_ids: tuple[UUID, ...] = ()
    normalized_values: dict[str, Any] = Field(default_factory=dict)
    drop_reason: MaterializationDropReason | None = None
    drop_detail: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def validate_disposition(self) -> Self:
        canonical_ids = (
            self.canonical_workout_ids,
            self.canonical_metric_ids,
            self.canonical_sleep_ids,
        )
        if self.disposition == "dropped":
            if self.drop_reason is None:
                raise ValueError("dropped items require a bounded drop_reason")
            if any(canonical_ids):
                raise ValueError("dropped items cannot contain canonical IDs")
        else:
            if self.drop_reason is not None or self.drop_detail is not None:
                raise ValueError("canonicalized items cannot contain drop metadata")
            if not any(canonical_ids):
                raise ValueError("canonicalized items require at least one canonical ID")
        return self


class BatchMaterializationResult(BaseModel):
    """Importer result whose counts are based on original items, not row expansion."""

    model_config = ConfigDict(frozen=True)

    items: tuple[ItemMaterializationResult, ...] = ()

    @model_validator(mode="after")
    def require_unique_original_items(self) -> Self:
        indexes = [item.original_index for item in self.items]
        keys = [item.item_key for item in self.items]
        if len(indexes) != len(set(indexes)) or len(keys) != len(set(keys)):
            raise ValueError("materialization results must preserve unique original items")
        return self

    @property
    def accepted_items(self) -> int:
        return len(self.items)

    @property
    def persisted_items(self) -> int:
        return sum(item.disposition == "canonicalized" for item in self.items)

    @property
    def rejected_items(self) -> int:
        return self.accepted_items - self.persisted_items

    @property
    def canonical_row_count(self) -> int:
        return sum(
            len(item.canonical_workout_ids) + len(item.canonical_metric_ids) + len(item.canonical_sleep_ids)
            for item in self.items
        )


def dropped_item(
    item: IndexedProviderItem,
    reason: MaterializationDropReason,
    detail: str | None = None,
) -> ItemMaterializationResult:
    return ItemMaterializationResult(
        original_index=item.original_index,
        item_key=item.item_key,
        provider_item_id=item.provider_item_id,
        disposition="dropped",
        drop_reason=reason,
        drop_detail=(detail[:500] if detail else None),
    )
