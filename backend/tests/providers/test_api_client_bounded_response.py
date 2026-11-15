"""Synthetic streaming regressions; no provider or database calls are needed."""

import inspect
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException

from app.services.providers import api_client, api_client_fork

_CLIENT = httpx.Client
_BLOCK_BYTES = 64 * 1024


class CountingStream(httpx.SyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.yielded_chunks = 0
        self.yielded_bytes = 0
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        for chunk in self.chunks:
            self.yielded_chunks += 1
            self.yielded_bytes += len(chunk)
            yield chunk

    def close(self) -> None:
        self.closed = True


class GrantBookkeeping:
    def __init__(self) -> None:
        self.failures = 0
        self.successes = 0
        self.reloads = 0
        self.reloaded_token: str | None = None


@pytest.fixture
def no_external_calls(monkeypatch: pytest.MonkeyPatch) -> GrantBookkeeping:
    """Token, Redis grant bookkeeping and sleeps are upstream's; stub them and record the calls."""
    bookkeeping = GrantBookkeeping()
    monkeypatch.setattr(api_client, "get_valid_token", lambda *args: "synthetic-token")

    def reload_token(*args: Any) -> str | None:
        bookkeeping.reloads += 1
        return bookkeeping.reloaded_token

    def note_failure(*args: Any) -> None:
        bookkeeping.failures += 1

    def note_success(*args: Any) -> None:
        bookkeeping.successes += 1

    monkeypatch.setattr(api_client, "_reload_token_after_401", reload_token)
    monkeypatch.setattr(api_client, "_note_auth_failure", note_failure)
    monkeypatch.setattr(api_client, "_note_auth_success", note_success)

    def reject_sleep(seconds: float) -> None:
        raise AssertionError("bounded single-attempt request must not sleep")

    monkeypatch.setattr(api_client.time, "sleep", reject_sleep)
    return bookkeeping


def _install_transport(
    monkeypatch: pytest.MonkeyPatch,
    stream: CountingStream,
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> tuple[list[httpx.Request], list[dict[str, Any]]]:
    requests: list[httpx.Request] = []
    client_options: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status_code, headers=headers or {}, stream=stream)

    def create_client(**kwargs: Any) -> httpx.Client:
        client_options.append(kwargs)
        return _CLIENT(transport=httpx.MockTransport(handler), **kwargs)

    monkeypatch.setattr(api_client.httpx, "Client", create_client)
    return requests, client_options


def _request(**options: Any) -> api_client_fork.AuthenticatedJsonResponse:
    options.setdefault("timeout_seconds", 20.0)
    return api_client_fork.make_bounded_authenticated_request(
        db=None,
        user_id=UUID("00000000-0000-4000-8000-000000000001"),
        connection_repo=None,
        oauth=None,
        api_base_url="https://synthetic.invalid",
        provider_name="strava",
        endpoint="/native-evidence",
        **options,
    )


@pytest.mark.parametrize("declared_length", [None, "1", "1000000"])
def test_exact_byte_limit_ignores_absent_or_false_content_length(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None, declared_length: str | None
) -> None:
    body = b'{"samples":[1,2]}'
    stream = CountingStream([body[:4], body[4:]])
    headers = {"Content-Type": "application/json"}
    if declared_length is not None:
        headers["Content-Length"] = declared_length
    requests, _ = _install_transport(monkeypatch, stream, headers=headers)

    result = _request(max_response_bytes=len(body), headers={"accept-encoding": "gzip"})

    assert result.payload == {"samples": [1, 2]}
    assert requests[0].headers["Accept-Encoding"] == "identity"
    assert requests[0].headers["Authorization"] == "Bearer synthetic-token"
    assert stream.yielded_bytes == len(body)
    assert stream.closed


@pytest.mark.parametrize("declared_length", [None, "1", "1000000"])
def test_one_byte_over_limit_refuses_and_closes(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None, declared_length: str | None
) -> None:
    body = b'{"samples":[1,2]}'
    stream = CountingStream([body])
    headers = {} if declared_length is None else {"Content-Length": declared_length}
    _install_transport(monkeypatch, stream, headers=headers)

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=len(body) - 1)

    assert caught.value.status_code == 502
    assert caught.value.detail == "Strava response exceeded its size limit"
    assert stream.closed


def test_size_refusal_closes_before_consuming_the_tail(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    stream = CountingStream([b"a" * _BLOCK_BYTES, b"b" * _BLOCK_BYTES, b"tail must remain unread"])
    _install_transport(monkeypatch, stream)

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=_BLOCK_BYTES)

    assert caught.value.status_code == 502
    assert stream.yielded_chunks == 2
    assert stream.yielded_bytes == 2 * _BLOCK_BYTES
    assert stream.closed


def test_large_raw_transport_chunk_is_checked_in_bounded_slices(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    # A transport may yield a larger buffer; iter_raw must expose bounded slices
    # to the accumulator and stop before asking the transport for another one.
    stream = CountingStream([b"a" * (3 * _BLOCK_BYTES), b"tail must remain unread"])
    _install_transport(monkeypatch, stream)

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=_BLOCK_BYTES)

    assert caught.value.status_code == 502
    assert stream.yielded_chunks == 1
    assert stream.closed


@pytest.mark.parametrize("encoding", ["gzip", "br", "deflate", "gzip, br", " GZip "])
def test_encoded_success_is_refused_without_body_iteration(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None, encoding: str
) -> None:
    # Deliberately not a valid compressed stream: rejection must precede decode.
    stream = CountingStream([b"synthetic body must remain unread"])
    _install_transport(monkeypatch, stream, headers={"Content-Encoding": encoding})

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=128)

    assert caught.value.status_code == 502
    assert caught.value.detail == "Strava response used unsupported content encoding"
    assert stream.yielded_chunks == 0
    assert stream.closed


@pytest.mark.parametrize("status_code", [401, 403, 404, 429, 500])
def test_redacted_error_preserves_status_and_retry_after_without_consuming_body(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: GrantBookkeeping, status_code: int
) -> None:
    stream = CountingStream([b"sensitive synthetic provider body must remain unread"])
    requests, _ = _install_transport(
        monkeypatch,
        stream,
        status_code=status_code,
        headers={"Retry-After": "27", "Content-Encoding": "gzip", "Content-Length": "1000000"},
    )

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=1)

    assert caught.value.status_code == status_code
    assert caught.value.headers == {"Retry-After": "27"}
    if status_code != 401:
        assert caught.value.detail == "Strava API error"
    else:
        assert caught.value.detail == "Strava authorization expired. Please re-authorize."
    assert len(requests) == 1
    assert stream.yielded_chunks == 0
    assert stream.closed
    # Only a 401 that survives the token reload (none was available here) feeds upstream's auth_failing clock;
    # a 403 for one activity never does.
    assert no_external_calls.failures == (1 if status_code == 401 else 0)
    assert no_external_calls.reloads == (1 if status_code == 401 else 0)
    assert no_external_calls.successes == 0


def test_401_retries_once_with_a_reloaded_token(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: GrantBookkeeping
) -> None:
    statuses = iter([401, 200])
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(next(statuses), stream=CountingStream([b'{"ok":true}']))

    monkeypatch.setattr(
        api_client.httpx, "Client", lambda **kwargs: _CLIENT(transport=httpx.MockTransport(handler), **kwargs)
    )
    no_external_calls.reloaded_token = "reloaded-token"

    result = _request(max_response_bytes=64)

    assert result.payload == {"ok": True}
    assert [request.headers["Authorization"] for request in requests] == [
        "Bearer synthetic-token",
        "Bearer reloaded-token",
    ]
    assert no_external_calls.failures == 0
    assert no_external_calls.successes == 1


def test_bounded_success_keeps_response_metadata_http2_and_request_options(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    body = b'{"samples":[1,2]}'
    stream = CountingStream([body])
    requests, options = _install_transport(monkeypatch, stream, headers={"Content-Encoding": "identity"})
    before = datetime.now(timezone.utc)

    result = _request(
        max_response_bytes=len(body),
        http2=True,
        timeout_seconds=7.5,
        params={"resolution": "native"},
    )

    assert isinstance(result, api_client_fork.AuthenticatedJsonResponse)
    assert result.payload == {"samples": [1, 2]}
    assert before <= result.received_at <= datetime.now(timezone.utc)
    assert options == [{"http2": True}]
    assert requests[0].url.params["resolution"] == "native"
    assert requests[0].extensions["timeout"] == {"connect": 7.5, "read": 7.5, "write": 7.5, "pool": 7.5}
    assert stream.closed


def test_bounded_non_json_success_keeps_status_metadata(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    stream = CountingStream([])
    _install_transport(monkeypatch, stream, status_code=202)

    result = _request(max_response_bytes=0, expect_json=False)

    assert isinstance(result, api_client_fork.AuthenticatedJsonResponse)
    assert result.payload == {"status_code": 202, "accepted": True}
    assert stream.closed


def _sequence_transport(monkeypatch: pytest.MonkeyPatch, statuses: list[int]) -> list[httpx.Request]:
    replies = iter(statuses)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(next(replies), stream=CountingStream([b'{"ok":true}']))

    monkeypatch.setattr(
        api_client.httpx, "Client", lambda **kwargs: _CLIENT(transport=httpx.MockTransport(handler), **kwargs)
    )
    return requests


def test_401_that_survives_a_reloaded_token_feeds_auth_failing_once(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: GrantBookkeeping
) -> None:
    requests = _sequence_transport(monkeypatch, [401, 401])
    no_external_calls.reloaded_token = "reloaded-token"

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=64)

    assert caught.value.status_code == 401
    assert len(requests) == 2
    assert no_external_calls.reloads == 1
    assert no_external_calls.failures == 1
    assert no_external_calls.successes == 0


def test_403_for_one_activity_never_feeds_auth_failing_or_reloads(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: GrantBookkeeping
) -> None:
    requests = _sequence_transport(monkeypatch, [403])

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=64)

    assert caught.value.status_code == 403
    assert len(requests) == 1
    assert (no_external_calls.reloads, no_external_calls.failures, no_external_calls.successes) == (0, 0, 0)


def test_upstream_helpers_the_fork_calls_keep_their_signatures() -> None:
    """``api_client_fork`` calls these upstream helpers, three of them private, positionally: a renamed,
    reordered, added or removed parameter must fail here, not at a demand refresh."""
    positional = inspect.Parameter.POSITIONAL_OR_KEYWORD
    keyword = inspect.Parameter.KEYWORD_ONLY
    empty = inspect.Parameter.empty
    common = [("db", positional, empty), ("user_id", positional, empty), ("provider_name", positional, empty)]
    expected = {
        api_client.get_valid_token: [
            *common,
            ("connection_repo", positional, empty),
            ("oauth", positional, empty),
            ("revoke_on_failure", keyword, True),
        ],
        api_client._reload_token_after_401: [
            *common,
            ("connection_repo", positional, empty),
            ("oauth", positional, empty),
            ("rejected_token", positional, empty),
        ],
        api_client._note_auth_failure: [*common, ("oauth", positional, empty)],
        api_client._note_auth_success: common,
    }

    for helper, parameters in expected.items():
        signature = inspect.signature(helper)
        assert [(p.name, p.kind, p.default) for p in signature.parameters.values()] == parameters, helper.__name__
