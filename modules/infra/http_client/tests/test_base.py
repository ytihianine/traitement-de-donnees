"""Tests for HttpInterface: what it gives every HTTP client on top of request() and close().

The client under test replays scripted outcomes: no network access, and the retry policy
records its waits instead of sleeping.
"""

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest

from modules.infra.http_client.base import MAX_RETRY_ATTEMPTS, HttpInterface
from modules.infra.http_client.config import ClientConfig
from modules.infra.http_client.types import HTTPResponse

OK = HTTPResponse(raw="ok")


class HttpError(Exception):
    """Error raised by request(). HttpInterface retries it when its status code is 429."""

    def __init__(self, status_code: int, retry_after: str | None = None) -> None:
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code
        self.response = SimpleNamespace(headers={} if retry_after is None else {"Retry-After": retry_after})


class ScriptedClient(HttpInterface):
    """Client whose request() records its arguments and replays the given outcomes, then returns OK."""

    def __init__(self, *outcomes: HTTPResponse | Exception, base_url: str | None = None) -> None:
        super().__init__(config=ClientConfig(base_url=base_url))
        self.outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def request(self, method: str, url: str, **kwargs: Any) -> HTTPResponse:  # type: ignore[override]
        self.calls.append({"method": method, "url": url, **kwargs})
        outcome = self.outcomes.pop(0) if self.outcomes else OK
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def close(self) -> None:
        self.closed = True


Send = Callable[[ScriptedClient], HTTPResponse]

VERBS = [
    pytest.param(lambda client: client.get("items"), id="get"),
    pytest.param(lambda client: client.post("items"), id="post"),
    pytest.param(lambda client: client.put("items"), id="put"),
    pytest.param(lambda client: client.patch("items"), id="patch"),
    pytest.param(lambda client: client.delete("items"), id="delete"),
]


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Seconds waited between attempts, recorded by the retry policy of every verb instead of sleeping."""
    recorded: list[float] = []
    for verb in (HttpInterface.get, HttpInterface.post, HttpInterface.put, HttpInterface.patch, HttpInterface.delete):
        # A verb without retry policy never sleeps: the retry tests report it.
        if hasattr(verb, "retry"):
            monkeypatch.setattr(verb.retry, "sleep", recorded.append)
    return recorded


def test_clients_must_provide_request_and_close() -> None:
    assert HttpInterface.__abstractmethods__ == {"request", "close"}


# ------------------------------------------------------------------
# Requests
# ------------------------------------------------------------------


def test_build_url_resolves_endpoint_against_base_url() -> None:
    client = ScriptedClient(base_url="https://api.example.com/v1/")

    assert client._build_url("items") == "https://api.example.com/v1/items"


def test_build_url_keeps_endpoint_without_base_url() -> None:
    assert ScriptedClient()._build_url("https://api.example.com/items") == "https://api.example.com/items"


@pytest.mark.parametrize(
    ("send", "expected_call"),
    [
        pytest.param(
            lambda client: client.get("items", params={"page": 2}, timeout=5),
            {"method": "GET", "url": "items", "params": {"page": 2}, "timeout": 5},
            id="get",
        ),
        pytest.param(
            lambda client: client.post("items", json={"name": "a"}),
            {"method": "POST", "url": "items", "data": None, "json": {"name": "a"}},
            id="post",
        ),
        pytest.param(
            lambda client: client.put("items/1", data=b"raw"),
            {"method": "PUT", "url": "items/1", "data": b"raw", "json": None},
            id="put",
        ),
        pytest.param(
            lambda client: client.patch("items/1", json={"name": "b"}, headers={"X-Id": "7"}),
            {"method": "PATCH", "url": "items/1", "data": None, "json": {"name": "b"}, "headers": {"X-Id": "7"}},
            id="patch",
        ),
        pytest.param(
            lambda client: client.delete("items/1"),
            {"method": "DELETE", "url": "items/1"},
            id="delete",
        ),
    ],
)
def test_verb_methods_delegate_to_request(send: Send, expected_call: dict[str, Any]) -> None:
    client = ScriptedClient()

    assert send(client) is OK
    assert client.calls == [expected_call]


# ------------------------------------------------------------------
# Retry on HTTP 429
# ------------------------------------------------------------------


@pytest.mark.parametrize("send", VERBS)
def test_rate_limited_request_is_retried_with_doubling_waits(send: Send, waits: list[float]) -> None:
    client = ScriptedClient(HttpError(429), HttpError(429))

    assert send(client) is OK
    assert len(client.calls) == 3
    assert waits == [2, 4]


def test_rate_limited_request_gives_up_after_max_attempts(waits: list[float]) -> None:
    errors = [HttpError(429) for _ in range(MAX_RETRY_ATTEMPTS)]
    client = ScriptedClient(*errors)

    with pytest.raises(HttpError) as raised:
        client.get("items")

    assert raised.value is errors[-1]
    assert len(client.calls) == MAX_RETRY_ATTEMPTS
    assert len(waits) == MAX_RETRY_ATTEMPTS - 1


@pytest.mark.parametrize(
    ("retry_after", "expected_wait"),
    [
        pytest.param("10", 10, id="longer-than-backoff"),
        pytest.param("1", 2, id="shorter-than-backoff"),
        pytest.param("600", 120, id="capped"),
        pytest.param("Tue, 01 Dec 2026 10:00:00 GMT", 2, id="http-date-ignored"),
    ],
)
def test_rate_limit_wait_follows_retry_after_header(retry_after: str, expected_wait: int, waits: list[float]) -> None:
    client = ScriptedClient(HttpError(429, retry_after=retry_after))

    assert client.get("items") is OK
    assert waits == [expected_wait]


@pytest.mark.parametrize(
    "error",
    [HttpError(500), ConnectionError("connection refused")],
    ids=["http-500", "no-status-code"],
)
def test_other_errors_are_raised_without_retry(error: Exception, waits: list[float]) -> None:
    client = ScriptedClient(error)

    with pytest.raises(type(error)) as raised:
        client.get("items")

    assert raised.value is error
    assert len(client.calls) == 1
    assert waits == []


# ------------------------------------------------------------------
# Context manager
# ------------------------------------------------------------------


def test_context_manager_returns_the_client_and_closes_it() -> None:
    client = ScriptedClient()

    with client as entered:
        assert entered is client
        assert not client.closed

    assert client.closed


def test_context_manager_closes_the_client_when_the_block_raises() -> None:
    client = ScriptedClient()

    with pytest.raises(RuntimeError), client:
        raise RuntimeError("failure")

    assert client.closed
