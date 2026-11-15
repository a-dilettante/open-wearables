"""Circle fork: bind the workout-owned detail factories to the per-test session.

The upstream ``set_factory_session`` fixture binds only the factories in ``tests/factories.py``.
"""

from collections.abc import Generator

import pytest
from sqlalchemy.orm import Session

from tests import workout_owned_detail_factories


@pytest.fixture(autouse=True)
def set_workout_owned_detail_factory_session(db: Session) -> Generator[None, None, None]:
    factories = [
        obj
        for obj in vars(workout_owned_detail_factories).values()
        if isinstance(obj, type) and hasattr(obj, "_meta") and hasattr(obj._meta, "sqlalchemy_session")
    ]
    for factory in factories:
        factory._meta.sqlalchemy_session = db
    yield
    for factory in factories:
        factory._meta.sqlalchemy_session = None
