"""A blocked upload must not prevent another request releasing its lock.

Unlike the older two-TestClient tests, these requests share ONE event loop,
matching one Uvicorn worker. No workout or athlete data is written.
"""

import asyncio
import threading
from collections.abc import Iterator
from unittest.mock import patch
from uuid import UUID

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.api.routes.v1 import workout_detail_uploads as routes
from app.database import _get_db_dependency
from app.schemas.auth import SDKAuthContext
from app.schemas.workout_owned_detail import ChunkAcceptedResponse, UploadCompleteResponse
from app.utils.auth import get_sdk_auth


@pytest.mark.parametrize("chunk", [False, True])
def test_blocked_upload_keeps_same_event_loop_responsive(chunk: bool) -> None:
    entered = threading.Event()
    released = threading.Event()
    timed_out = threading.Event()
    user_id = UUID("00000000-0000-0000-0000-000000000001")
    app = FastAPI()
    app.include_router(routes.router)

    def database() -> Iterator[object]:
        yield object()

    app.dependency_overrides[_get_db_dependency] = database
    app.dependency_overrides[get_sdk_auth] = lambda: SDKAuthContext(auth_type="sdk_token", user_id=user_id)
    app.dependency_overrides[routes.require_ingest_enabled] = lambda: None

    @app.get("/probe")
    async def probe() -> dict[str, bool]:
        released.set()
        return {"responsive": True}

    def blocked(*args: object, **kwargs: object) -> ChunkAcceptedResponse | UploadCompleteResponse:
        entered.set()
        if not released.wait(2):
            timed_out.set()
        return (
            ChunkAcceptedResponse(received=True, state="staging")
            if chunk
            else UploadCompleteResponse(state="published", generation_number=1, failure_reason=None)
        )

    async def exercise() -> None:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            base = f"/sdk/users/{user_id}/workout-details/uploads/test"
            request = (
                client.put(
                    base + "/chunks/route/0",
                    content=b"bounded-test-body",
                    headers={"Content-Encoding": "gzip", "X-Chunk-Checksum": "a" * 64, "X-Uncompressed-Bytes": "1"},
                )
                if chunk
                else client.post(base + "/complete")
            )
            task = asyncio.create_task(request)
            try:
                started = await asyncio.to_thread(entered.wait, 3)
                assert started, (await task).text
                assert (await client.get("/probe")).status_code == 200
                assert (await task).status_code == 200
                assert not timed_out.is_set(), "synchronous upload blocked the API event loop"
            finally:
                released.set()
                await task

    with patch.object(routes.workout_owned_detail_service, "stage_chunk" if chunk else "complete", blocked):
        asyncio.run(exercise())
