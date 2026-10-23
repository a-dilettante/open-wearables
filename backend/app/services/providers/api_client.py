"""Simple API client for making authenticated requests to provider APIs."""

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import httpx
from fastapi import HTTPException, status

from app.config import settings
from app.database import DbSession
from app.integrations.redis_client import get_redis_client
from app.repositories import UserConnectionRepository
from app.services.providers.garmin.personal_auth import personal_access_token
from app.services.providers.templates.base_oauth import BaseOAuthTemplate
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)

# Rate limiting configuration (Garmin: 100 req / 60s window)
MAX_RETRIES = 3
RETRY_BASE_DELAY = 15.0  # Base delay for exponential backoff (seconds): 15s, 30s, 60s
_RESPONSE_READ_CHUNK_BYTES = 64 * 1024


@dataclass(frozen=True, slots=True)
class AuthenticatedJsonResponse:
    """A provider payload and the instant OW received its successful response."""

    payload: Any
    received_at: datetime


def _request_bounded_response(
    client: httpx.Client,
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
    data: dict[str, Any] | None,
    json: dict[str, Any] | None,
    timeout: float,
    max_response_bytes: int,
    provider_name: str,
    redact_provider_errors: bool,
) -> httpx.Response:
    """Bound allocation while reading identity-encoded provider bytes.

    Redacted HTTP errors need only status and headers. Closing their stream
    without reading it keeps provider bodies out of memory and error handling.
    Content-Length is deliberately not trusted as proof of the body size.
    """
    bounded_headers = httpx.Headers(headers)
    bounded_headers["Accept-Encoding"] = "identity"
    with client.stream(
        method=method,
        url=url,
        headers=bounded_headers,
        params=params,
        data=data,
        json=json,
        timeout=timeout,
    ) as response:
        if redact_provider_errors and response.status_code >= 400:
            # An empty replacement body must not inherit a content decoder or
            # framing headers for the discarded upstream body.
            error_headers = httpx.Headers(response.headers)
            for name in ("Content-Encoding", "Content-Length", "Transfer-Encoding"):
                if name in error_headers:
                    del error_headers[name]
            return httpx.Response(response.status_code, headers=error_headers, request=response.request, content=b"")
        if response.headers.get("Content-Encoding", "").strip().lower() not in {"", "identity"}:
            raise HTTPException(
                status_code=502, detail=f"{provider_name.capitalize()} response used unsupported content encoding"
            )
        body = bytearray()
        for chunk in response.iter_raw(chunk_size=_RESPONSE_READ_CHUNK_BYTES):
            if len(chunk) > max_response_bytes - len(body):
                raise HTTPException(
                    status_code=502, detail=f"{provider_name.capitalize()} response exceeded its size limit"
                )
            body.extend(chunk)
        return httpx.Response(
            response.status_code, headers=response.headers, request=response.request, content=bytes(body)
        )


def get_valid_token(
    db: DbSession,
    user_id: UUID,
    provider_name: str,
    connection_repo: UserConnectionRepository,
    oauth: BaseOAuthTemplate,
    *,
    revoke_on_failure: bool = True,
) -> str:
    """Get a valid access token, refreshing if necessary.

    Used by make_authenticated_request and by calls that send the token outside
    of it, e.g. provider deregistration.
    """
    connection = connection_repo.get_by_user_and_provider(db, user_id, provider_name)
    if not connection:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"User not connected to {provider_name}",
        )

    if provider_name == "garmin" and connection.auth_mode == "personal_api":
        return personal_access_token(db, user_id)

    # SDK-based providers don't have access tokens
    if not connection.access_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"No access token available for {provider_name} (SDK-based provider?)",
        )

    # Check if token is expired (with 5 minute buffer)
    if connection.token_expires_at and connection.token_expires_at < datetime.now(timezone.utc) + timedelta(minutes=5):
        if not connection.refresh_token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=f"Token expired and no refresh token available for {provider_name}",
            )
        # Scope distributed lock per user/provider to avoid concurrent refresh race conditions.

        redis_client = get_redis_client()
        lock_key = f"token_refresh_lock:{provider_name}:{user_id}"

        with redis_client.lock(lock_key, timeout=60, blocking_timeout=10, sleep=0.2):
            # Fetch and refresh connection instance inside the lock
            connection = connection_repo.get_by_user_and_provider(db, user_id, provider_name)
            if not connection:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail=f"User not connected to {provider_name}",
                )
            if not connection.access_token:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail=f"No access token available for {provider_name} (SDK-based provider?)",
                )

            db.refresh(connection)

            # 1. If the token never expires, return it directly
            # 2. If it expires in the future (> 5 min buffer), return existing token
            now = datetime.now(timezone.utc)
            if not connection.token_expires_at or connection.token_expires_at >= now + timedelta(minutes=5):
                return connection.access_token

            # Guard against missing refresh token before attempting OAuth refresh
            if not connection.refresh_token:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail=f"Token expired and no refresh token available for {provider_name}",
                )

            token_response = oauth.refresh_access_token(
                db, user_id, connection.refresh_token, revoke_on_failure=revoke_on_failure
            )
            return token_response.access_token

    return connection.access_token


def make_authenticated_request(
    db: DbSession,
    user_id: UUID,
    connection_repo: UserConnectionRepository,
    oauth: BaseOAuthTemplate,
    api_base_url: str,
    provider_name: str,
    endpoint: str,
    method: str = "GET",
    params: dict[str, Any] | None = None,
    form_data: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    json_data: dict[str, Any] | None = None,
    expect_json: bool = True,
    http2: bool = False,
    check_body_errors: bool = True,
    timeout_seconds: float | None = None,
    max_response_bytes: int | None = None,
    max_rate_limit_retries: int | None = None,
    include_response_metadata: bool = False,
    redact_provider_errors: bool = False,
) -> Any:
    """Make authenticated request to provider API.

    Handles token refresh automatically if needed.

    Args:
        db: Database session
        user_id: User ID
        connection_repo: Repository to fetch user connections
        oauth: OAuth instance for token refresh
        api_base_url: Base URL of the provider API
        provider_name: Name of the provider (for error messages)
        endpoint: API endpoint path (e.g., "/v3/workouts/")
        method: HTTP method (default: GET)
        params: Query parameters
        form_data: Form-encoded request body, mutually exclusive with json_data.
            Used by providers whose API is RPC-over-POST, e.g. Withings.
        headers: Additional headers (Authorization header will be added automatically)
        json_data: JSON body for POST/PUT requests
        expect_json: Whether to parse response as JSON (default True).
            Set to False for endpoints that return empty bodies (e.g., 202 Accepted).
        http2: Enable HTTP/2 for this request (default False). Requires the h2
            package (installed via httpx[http2]).  Use for providers that require
            HTTP/2, e.g. Sensor Bio.  Other providers are unaffected.
        check_body_errors: Raise when a 200 body carries an ``error`` or a non-200 ``code``
            (default True). Set to False for providers whose envelope carries its own
            status, e.g. Withings, so the caller can tell a throttle from a failure.
        timeout_seconds: Per-request HTTP timeout. None uses
            ``settings.provider_request_timeout_seconds``.
        max_response_bytes: Optional response-body ceiling enforced while
            streaming raw bytes. Bounded reads demand identity encoding and
            refuse encoded bodies before consuming them.
        max_rate_limit_retries: Number of 429 retries. None preserves the
            existing provider behavior; zero returns Retry-After immediately.
        include_response_metadata: Return the payload with its response-received
            timestamp for receipts that must prove a fresh upstream fetch.
        redact_provider_errors: Omit provider bodies and transport details from
            logs/errors when the endpoint can contain health data.

    Returns:
        Any: API response JSON, or dict with status_code if expect_json=False

    Raises:
        HTTPException: If API request fails
    """
    if form_data is not None and json_data is not None:
        raise ValueError("form_data and json_data are mutually exclusive")

    # Get valid token (will auto-refresh if needed)
    access_token = get_valid_token(db, user_id, provider_name, connection_repo, oauth)

    # Prepare headers
    request_headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
    }
    if headers:
        request_headers.update(headers)

    # Make request with retry logic for rate limiting
    url = f"{api_base_url}{endpoint}"
    max_retries = MAX_RETRIES if max_rate_limit_retries is None else max(0, max_rate_limit_retries)
    request_timeout = settings.provider_request_timeout_seconds if timeout_seconds is None else timeout_seconds

    for attempt in range(max_retries + 1):
        try:
            with httpx.Client(http2=http2) as client:
                if max_response_bytes is None:
                    response = client.request(
                        method=method,
                        url=url,
                        headers=request_headers,
                        params=params or {},
                        data=form_data,
                        json=json_data,
                        timeout=request_timeout,
                    )
                else:
                    response = _request_bounded_response(
                        client,
                        method=method,
                        url=url,
                        headers=request_headers,
                        params=params or {},
                        data=form_data,
                        json=json_data,
                        timeout=request_timeout,
                        max_response_bytes=max_response_bytes,
                        provider_name=provider_name,
                        redact_provider_errors=redact_provider_errors,
                    )
            response_received_at = datetime.now(timezone.utc)

            # Handle 429 rate limiting with retry
            if response.status_code == 429:
                if attempt < max_retries:
                    backoff_delay = RETRY_BASE_DELAY * (2**attempt)  # 1s, 2s, 4s
                    log_structured(
                        logger,
                        "warning",
                        "Rate limited (429), retrying",
                        provider_name=provider_name,
                        attempt=attempt + 1,
                        max_retries=max_retries,
                        backoff_delay=backoff_delay,
                    )
                    time.sleep(backoff_delay)
                    continue
                # Max retries exceeded
                log_structured(
                    logger,
                    "error",
                    "Rate limited (429), max retries exceeded",
                    provider_name=provider_name,
                    attempt=attempt + 1,
                    max_retries=max_retries,
                )
                raise HTTPException(
                    status_code=429,
                    detail=(
                        f"{provider_name.capitalize()} API error"
                        if redact_provider_errors
                        else f"{provider_name.capitalize()} API error: {response.text}"
                    ),
                    headers=(
                        {"Retry-After": response.headers["Retry-After"]}
                        if response.headers.get("Retry-After")
                        else None
                    ),
                )

            response.raise_for_status()

            # Handle non-JSON responses (e.g., 202 Accepted with empty body)
            if not expect_json:
                result = {
                    "status_code": response.status_code,
                    "accepted": response.status_code == 202,
                }
                return AuthenticatedJsonResponse(result, response_received_at) if include_response_metadata else result

            result = response.json()

            # Some APIs (like Suunto) return 200 OK but include error in response body
            if check_body_errors and isinstance(result, dict):
                # Check for common error patterns
                # Only treat as error if "error" field has a value (not None/null)
                has_error = result.get("error") is not None and result.get("error")
                has_error_code = "code" in result and result.get("code") not in (200, None)

                if has_error or has_error_code:
                    error_msg = (
                        "provider returned an error response"
                        if redact_provider_errors
                        else result.get("message") or result.get("error") or str(result)
                    )
                    log_structured(
                        logger,
                        "error",
                        "API returned error in body",
                        provider_name=provider_name,
                        error_msg=error_msg,
                    )
                    raise HTTPException(
                        status_code=result.get("code", 400),
                        detail=f"{provider_name.capitalize()} API error: {error_msg}",
                    )

            return AuthenticatedJsonResponse(result, response_received_at) if include_response_metadata else result

        except httpx.HTTPStatusError as e:
            # Handle 429 from raise_for_status (shouldn't happen due to early check, but just in case)
            if e.response.status_code == 429 and attempt < max_retries:
                backoff_delay = RETRY_BASE_DELAY * (2**attempt)
                log_structured(
                    logger,
                    "warning",
                    "Rate limited (429), retrying",
                    provider_name=provider_name,
                    attempt=attempt + 1,
                    max_retries=max_retries,
                    backoff_delay=backoff_delay,
                )
                time.sleep(backoff_delay)
                continue

            log_structured(
                logger,
                "error",
                "API error",
                provider_name=provider_name,
                user_id=str(user_id),
                error=("<redacted>" if redact_provider_errors else e.response.text),
            )
            if e.response.status_code == 401:
                raise HTTPException(
                    status_code=401,
                    detail=f"{provider_name.capitalize()} authorization expired. Please re-authorize.",
                    headers=(
                        {"Retry-After": e.response.headers["Retry-After"]}
                        if max_response_bytes is not None
                        and redact_provider_errors
                        and e.response.headers.get("Retry-After")
                        else None
                    ),
                )
            raise HTTPException(
                status_code=e.response.status_code,
                detail=(
                    f"{provider_name.capitalize()} API error"
                    if redact_provider_errors
                    else f"{provider_name.capitalize()} API error: {e.response.text}"
                ),
                headers=(
                    {"Retry-After": e.response.headers["Retry-After"]}
                    if e.response.headers.get("Retry-After")
                    else None
                ),
            )
        except HTTPException:
            # Re-raise HTTPExceptions as-is
            raise
        except Exception as e:
            log_structured(
                logger,
                "error",
                "API request failed",
                provider_name=provider_name,
                user_id=str(user_id),
                error=("<redacted>" if redact_provider_errors else str(e)),
            )
            raise HTTPException(
                status_code=500,
                detail=(
                    f"Failed to fetch data from {provider_name.capitalize()}"
                    if redact_provider_errors
                    else f"Failed to fetch data from {provider_name.capitalize()}: {str(e)}"
                ),
            )

    # Should not reach here, but just in case
    raise HTTPException(
        status_code=500,
        detail=f"Failed to complete request to {provider_name.capitalize()} after retries",
    )


def download_binary_content(
    db: DbSession,
    user_id: UUID,
    connection_repo: UserConnectionRepository,
    oauth: BaseOAuthTemplate,
    provider_name: str,
    url: str,
) -> bytes:
    """Download binary content from a full URL using OAuth Bearer authentication.

    Used for endpoints that return binary data (e.g. Garmin activityFiles FIT download).
    The URL may contain additional auth params (e.g. token=...) alongside the Bearer header.
    Retries up to MAX_RETRIES times on 429 with exponential backoff.
    """
    access_token = get_valid_token(db, user_id, provider_name, connection_repo, oauth)
    headers = {"Authorization": f"Bearer {access_token}"}

    for attempt in range(MAX_RETRIES + 1):
        response = httpx.get(
            url, headers=headers, timeout=settings.provider_request_timeout_seconds, follow_redirects=True
        )
        if response.status_code == 429 and attempt < MAX_RETRIES:
            backoff_delay = RETRY_BASE_DELAY * (2**attempt)
            log_structured(
                logger,
                "warning",
                "Rate limited (429) on binary download, retrying",
                provider_name=provider_name,
                attempt=attempt + 1,
                max_retries=MAX_RETRIES,
                backoff_delay=backoff_delay,
            )
            time.sleep(backoff_delay)
            continue
        response.raise_for_status()
        return response.content

    raise HTTPException(status_code=500, detail=f"Failed to download binary content from {provider_name}")
