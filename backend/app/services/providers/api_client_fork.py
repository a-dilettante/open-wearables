"""Circle fork: a bounded, single-attempt provider request that returns its receipt time.

Strava demand refresh must prove a fresh upstream fetch and must not hold a worker in upstream's
rate-limit sleeps, buffer an unbounded body, or copy provider bodies (which can hold health data) into
logs and errors. Those needs differ from upstream's sync requests in control flow, not just options, so
they live here instead of inside ``api_client.make_authenticated_request``, which stays upstream's.

Token handling and grant bookkeeping are upstream's: the token comes from ``get_valid_token``, a 401 gets
one token reload, and a success resets upstream's ``auth_failing`` clock. Only a 401 that survives the
reload starts or advances that clock. A 403 never does: these requests name one exact activity, and Strava
refuses one private or foreign activity with 403 while the grant is fine, so counting it would let a single
activity revoke the connection after 24 hours (upstream counts 403 because its requests are not per-object).
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from logging import getLogger
from typing import Any
from uuid import UUID

import httpx
from fastapi import HTTPException

from app.database import DbSession
from app.repositories import UserConnectionRepository
from app.services.providers import api_client
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

RESPONSE_READ_CHUNK_BYTES = 64 * 1024
_FRAMING_HEADERS = ("Content-Encoding", "Content-Length", "Transfer-Encoding")


@dataclass(frozen=True, slots=True)
class AuthenticatedJsonResponse:
    """A provider payload and the instant OW received its successful response."""

    payload: Any
    received_at: datetime


def _retry_after(response: httpx.Response) -> dict[str, str] | None:
    value = response.headers.get("Retry-After")
    return {"Retry-After": value} if value else None


def request_bounded_response(
    client: httpx.Client,
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
    timeout: float,
    max_response_bytes: int,
    provider_name: str,
) -> httpx.Response:
    """Read identity-encoded provider bytes with bounded allocation.

    Errors need only status and headers: their stream is closed unread, which keeps provider bodies out of
    memory and error handling. Content-Length is deliberately not trusted as proof of the body size.
    """
    bounded_headers = httpx.Headers(headers)
    bounded_headers["Accept-Encoding"] = "identity"
    with client.stream(method=method, url=url, headers=bounded_headers, params=params, timeout=timeout) as response:
        if response.status_code >= 400:
            # An empty replacement body must not inherit a content decoder or framing headers for the
            # discarded upstream body.
            error_headers = httpx.Headers(response.headers)
            for name in _FRAMING_HEADERS:
                if name in error_headers:
                    del error_headers[name]
            return httpx.Response(response.status_code, headers=error_headers, request=response.request, content=b"")
        if response.headers.get("Content-Encoding", "").strip().lower() not in {"", "identity"}:
            raise HTTPException(
                status_code=502, detail=f"{provider_name.capitalize()} response used unsupported content encoding"
            )
        body = bytearray()
        for chunk in response.iter_raw(chunk_size=RESPONSE_READ_CHUNK_BYTES):
            if len(chunk) > max_response_bytes - len(body):
                raise HTTPException(
                    status_code=502, detail=f"{provider_name.capitalize()} response exceeded its size limit"
                )
            body.extend(chunk)
        return httpx.Response(
            response.status_code, headers=response.headers, request=response.request, content=bytes(body)
        )


def _raise_for_status(response: httpx.Response, provider_name: str) -> None:
    """Redacted HTTPException for an error status, carrying Retry-After when the provider sent one."""
    if response.status_code < 400:
        return
    if response.status_code == 401:
        raise HTTPException(
            status_code=401,
            detail=f"{provider_name.capitalize()} authorization expired. Please re-authorize.",
            headers=_retry_after(response),
        )
    raise HTTPException(
        status_code=response.status_code,
        detail=f"{provider_name.capitalize()} API error",
        headers=_retry_after(response),
    )


def _payload(response: httpx.Response, *, expect_json: bool, provider_name: str) -> Any:
    if not expect_json:
        return {"status_code": response.status_code, "accepted": response.status_code == 202}
    result = response.json()
    if isinstance(result, dict):
        has_error = result.get("error") is not None and result.get("error")
        has_error_code = "code" in result and result.get("code") not in (200, None)
        if has_error or has_error_code:
            log_structured(
                logger, "error", "API returned error in body", provider_name=provider_name, error_msg="<redacted>"
            )
            raise HTTPException(
                status_code=result.get("code", 400),
                detail=f"{provider_name.capitalize()} API error: provider returned an error response",
            )
    return result


def make_bounded_authenticated_request(
    db: DbSession,
    user_id: UUID,
    connection_repo: UserConnectionRepository,
    oauth: BaseOAuthTemplate,
    api_base_url: str,
    provider_name: str,
    endpoint: str,
    *,
    max_response_bytes: int,
    timeout_seconds: float,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    expect_json: bool = True,
    http2: bool = False,
) -> AuthenticatedJsonResponse:
    """One GET with a bounded body, no 429 sleep and redacted provider errors.

    A 429 is raised at once with its Retry-After so the caller can schedule a durable retry. A 401 reloads
    the token once (another worker may have refreshed it), as upstream's request does.
    """
    access_token = api_client.get_valid_token(db, user_id, provider_name, connection_repo, oauth)
    request_headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json", **(headers or {})}
    url = f"{api_base_url}{endpoint}"
    token_reloaded = False
    while True:
        try:
            with httpx.Client(http2=http2) as client:
                response = request_bounded_response(
                    client,
                    method="GET",
                    url=url,
                    headers=request_headers,
                    params=params or {},
                    timeout=timeout_seconds,
                    max_response_bytes=max_response_bytes,
                    provider_name=provider_name,
                )
        except HTTPException:
            raise
        except Exception as error:
            log_structured(
                logger,
                "error",
                "API request failed",
                provider_name=provider_name,
                user_id=str(user_id),
                error=f"<redacted {type(error).__name__}>",
            )
            raise HTTPException(
                status_code=500, detail=f"Failed to fetch data from {provider_name.capitalize()}"
            ) from error
        received_at = datetime.now(timezone.utc)

        if response.status_code == 401 and not token_reloaded:
            token_reloaded = True
            if new_token := api_client._reload_token_after_401(
                db, user_id, provider_name, connection_repo, oauth, access_token
            ):
                access_token = new_token
                request_headers["Authorization"] = f"Bearer {access_token}"
                continue
        if response.status_code == 401:  # Survived the reload above; see the module docstring for 403.
            api_client._note_auth_failure(db, user_id, provider_name, oauth)
        if response.status_code >= 400:
            log_structured(
                logger,
                "error",
                "API error",
                provider_name=provider_name,
                user_id=str(user_id),
                status_code=response.status_code,
            )
        _raise_for_status(response, provider_name)
        api_client._note_auth_success(db, user_id, provider_name)
        return AuthenticatedJsonResponse(
            _payload(response, expect_json=expect_json, provider_name=provider_name), received_at
        )
