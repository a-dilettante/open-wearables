"""Synthetic streaming regressions; no provider or database calls are needed."""

import gzip
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException

from app.services.providers import api_client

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


@pytest.fixture
def no_external_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api_client, "_get_valid_token", lambda *args: "synthetic-token")

    def reject_sleep(seconds: float) -> None:
        raise AssertionError("bounded single-attempt request must not sleep")

    monkeypatch.setattr(api_client.time, "sleep", reject_sleep)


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


def _request(**options: Any) -> Any:
    return api_client.make_authenticated_request(
        db=None,
        user_id=UUID("00000000-0000-4000-8000-000000000001"),
        connection_repo=None,
        oauth=None,
        api_base_url="https://synthetic.invalid",
        provider_name="strava",
        endpoint="/native-evidence",
        max_rate_limit_retries=0,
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

    assert result == {"samples": [1, 2]}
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
        _request(max_response_bytes=len(body) - 1, redact_provider_errors=True)

    assert caught.value.status_code == 502
    assert caught.value.detail == "Strava response exceeded its size limit"
    assert stream.closed


def test_size_refusal_closes_before_consuming_the_tail(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    stream = CountingStream([b"a" * _BLOCK_BYTES, b"b" * _BLOCK_BYTES, b"tail must remain unread"])
    _install_transport(monkeypatch, stream)

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=_BLOCK_BYTES, redact_provider_errors=True)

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
        _request(max_response_bytes=_BLOCK_BYTES, redact_provider_errors=True)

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
        _request(max_response_bytes=128, redact_provider_errors=True)

    assert caught.value.status_code == 502
    assert caught.value.detail == "Strava response used unsupported content encoding"
    assert stream.yielded_chunks == 0
    assert stream.closed


@pytest.mark.parametrize("status_code", [401, 403, 404, 429, 500])
def test_redacted_error_preserves_status_and_retry_after_without_consuming_body(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None, status_code: int
) -> None:
    stream = CountingStream([b"sensitive synthetic provider body must remain unread"])
    requests, _ = _install_transport(
        monkeypatch,
        stream,
        status_code=status_code,
        headers={"Retry-After": "27", "Content-Encoding": "gzip", "Content-Length": "1000000"},
    )

    with pytest.raises(HTTPException) as caught:
        _request(max_response_bytes=1, redact_provider_errors=True)

    assert caught.value.status_code == status_code
    assert caught.value.headers == {"Retry-After": "27"}
    if status_code != 401:
        assert caught.value.detail == "Strava API error"
    else:
        assert caught.value.detail == "Strava authorization expired. Please re-authorize."
    assert len(requests) == 1
    assert stream.yielded_chunks == 0
    assert stream.closed


def test_bounded_success_keeps_response_metadata_http2_and_request_options(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    body = b'{"samples":[1,2]}'
    stream = CountingStream([body])
    requests, options = _install_transport(monkeypatch, stream, headers={"Content-Encoding": "identity"})
    before = datetime.now(timezone.utc)

    result = _request(
        max_response_bytes=len(body),
        include_response_metadata=True,
        http2=True,
        timeout_seconds=7.5,
        params={"resolution": "native"},
    )

    assert isinstance(result, api_client.AuthenticatedJsonResponse)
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

    result = _request(max_response_bytes=0, expect_json=False, include_response_metadata=True)

    assert isinstance(result, api_client.AuthenticatedJsonResponse)
    assert result.payload == {"status_code": 202, "accepted": True}
    assert stream.closed


def test_default_request_branch_keeps_existing_encoding_behavior(
    monkeypatch: pytest.MonkeyPatch, no_external_calls: None
) -> None:
    stream = CountingStream([gzip.compress(b'{"samples":[1,2]}', mtime=0)])
    requests, options = _install_transport(monkeypatch, stream, headers={"Content-Encoding": "gzip"})

    def reject_bounded_request(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("unbounded request used the bounded helper")

    monkeypatch.setattr(api_client, "_request_bounded_response", reject_bounded_request)
    result = _request(headers={"Accept-Encoding": "gzip"})

    assert result == {"samples": [1, 2]}
    assert requests[0].headers["Accept-Encoding"] == "gzip"
    assert options == [{"http2": False}]
    assert stream.closed
