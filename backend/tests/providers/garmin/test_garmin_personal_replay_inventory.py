"""Replay scans retain latest-first resumability without loading private payloads."""

from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import Query

from app.repositories.garmin_personal_repository import GarminPersonalRepository


def test_replay_fingerprint_binds_record_bytes_and_normalizer() -> None:
    record_id = uuid4()
    row = SimpleNamespace(id=record_id, content_hash="a" * 64)
    first = GarminPersonalRepository.replay_key(row, "4", "c" * 64)
    assert first == f"{record_id}:{'a' * 64}:{'c' * 64}:4"
    assert len(first) <= 255
    row.content_hash = "b" * 64
    assert first != GarminPersonalRepository.replay_key(row, "4", "c" * 64)
    row.content_hash = "a" * 64
    assert first != GarminPersonalRepository.replay_key(row, "5", "c" * 64)
    assert first != GarminPersonalRepository.replay_key(row, "4", "d" * 64)


def test_saved_original_scan_defers_payloads_and_uses_latest_keyset(monkeypatch: pytest.MonkeyPatch) -> None:
    statements: list[str] = []

    def capture(query: Query) -> list:
        statements.append(
            str(query.statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        )
        return []

    monkeypatch.setattr(Query, "all", capture)
    db = MagicMock()
    db.query.side_effect = lambda *entities: Query(entities)
    owner, cursor = uuid4(), uuid4()
    GarminPersonalRepository().saved_files(db, owner, 6, cursor)
    sql = statements[0]
    selected = sql.split("FROM")[0]
    assert "binary_payload" not in selected
    assert ".payload" not in selected
    assert "observed_date DESC" in sql
    assert ".id DESC" in sql
    assert "garmin_personal_record.content_hash" in sql
    assert " < " in sql
    assert str(cursor) in sql


def test_missing_original_inventory_has_no_history_floor_and_no_payload_load(monkeypatch: pytest.MonkeyPatch) -> None:
    statements: list[str] = []

    def capture(query: Query) -> list:
        statements.append(
            str(query.statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        )
        return []

    monkeypatch.setattr(Query, "all", capture)
    db = MagicMock()
    db.query.side_effect = lambda *entities: Query(entities)
    GarminPersonalRepository().missing_originals(db, uuid4(), "4", 6)
    sql = statements[0]
    selected = sql.split("FROM")[0]
    assert "binary_payload" not in selected
    assert ".payload" not in selected
    assert "'activities'" in sql
    assert "'activity_files'" in sql
    assert "NOT (EXISTS" in sql
    assert "'originals'" in sql
    assert "observed_date >=" not in sql
    assert "observed_date <=" not in sql
