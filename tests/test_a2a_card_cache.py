"""The Agent Card cache of the A2A client tools: one GET per peer (base URL and auth) for 300 s, a failed
fetch kept 30 s, the signature still checked on every call and never satisfied by an expired card,
``a2a_discover`` always fresh, and a send that finds the card's RPC URL gone reads the card again."""

from __future__ import annotations

import urllib.error

import pytest

from plugins.platforms.a2a import protocol, tools
from tests.plugins.test_a2a_card_signature import CARD, _keypair, _sign, _trust_env

BASE = "https://peer.example"
RPC = "https://peer.example/rpc"


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch) -> Clock:
    c = Clock()
    monkeypatch.setattr(tools, "_CARD_CACHE", tools._CardCache(clock=c))
    return c


class Wire:
    """Stubbed HTTP: each card GET is counted (``card`` answers it, ``get_error`` fails it); each
    SendMessage POST is recorded (``post_error`` fails it)."""

    def __init__(self, monkeypatch) -> None:
        self.gets: list[tuple[str, str]] = []
        self.posts: list[str] = []
        self.card: dict = dict(CARD)
        self.get_error: Exception | None = None
        self.post_error: Exception | None = None
        monkeypatch.setattr(tools, "_http_get_json", self.get)
        monkeypatch.setattr(tools, "_http_post_json", self.post)

    def get(self, url, headers, timeout):
        self.gets.append((url, headers.get("Authorization", "")))
        if self.get_error is not None:
            raise self.get_error
        return self.card

    def post(self, url, body, headers, timeout):
        self.posts.append(url)
        if self.post_error is not None:
            raise self.post_error
        return {"jsonrpc": "2.0", "id": body["id"],
                "result": protocol.build_task("task-1", "ctx-1", protocol.STATE_COMPLETED, "ok")}


@pytest.fixture
def wire(monkeypatch) -> Wire:
    return Wire(monkeypatch)


def _send(token: str = "tok") -> str:
    auth = {"type": "bearer", "token": token} if token else {}
    return tools._send_task("peer", {"url": BASE + "/", "auth": auth, "timeout": 5}, "hello", "")[0]


def test_calls_within_the_ttl_fetch_the_card_once_per_peer_and_auth(clock, wire):
    for _ in range(3):
        assert _send() == "ok"
    assert len(wire.gets) == 1 and wire.posts == [RPC] * 3
    clock.now += tools._CardCache.TTL_FETCHED - 1
    _send()
    assert len(wire.gets) == 1
    _send(token="other")  # another auth header value is another entry
    assert [auth for _url, auth in wire.gets] == ["Bearer tok", "Bearer other"]


def test_an_expired_card_is_fetched_again(clock, wire):
    _send()
    clock.now += tools._CardCache.TTL_FETCHED + 1
    wire.card = {**CARD, "supportedInterfaces": [{"url": BASE + "/v2", "protocolBinding": "JSONRPC"}]}
    _send()
    assert len(wire.gets) == 2 and wire.posts == [RPC, BASE + "/v2"]


def test_a_failed_fetch_is_kept_for_30_seconds(clock, wire):
    wire.get_error = urllib.error.URLError("connection refused")
    wire.post_error = urllib.error.URLError("connection refused")  # the base URL is down too
    for _ in range(3):
        with pytest.raises(urllib.error.URLError):
            _send()
    assert len(wire.gets) == 1 and wire.posts == [BASE] * 3  # the failure stays: no GET per call
    clock.now += tools._CardCache.TTL_FAILED + 1
    wire.get_error = wire.post_error = None
    assert _send() == "ok"
    assert len(wire.gets) == 2 and wire.posts[-1] == RPC


def test_the_signature_is_checked_on_every_call_against_the_kept_card(clock, wire, monkeypatch):
    _send()
    _trust_env(monkeypatch, {"keys": [_keypair()[1]]}, require=True)  # the kept card is unsigned
    with pytest.raises(ValueError, match="Agent Card rejected: card has no signatures"):
        _send()
    assert len(wire.gets) == 1 and wire.posts == [RPC]


def test_a_required_signature_is_never_met_by_an_expired_card(clock, wire, monkeypatch):
    priv, jwk, algo = _keypair()
    jwk["kid"] = "signer-1"
    _trust_env(monkeypatch, {"keys": [jwk]}, require=True)
    wire.card = _sign(CARD, priv, algo, kid="signer-1")
    _send()
    _send()
    assert len(wire.gets) == 1 and wire.posts == [RPC, RPC]
    clock.now += tools._CardCache.TTL_FETCHED + 1
    wire.get_error = urllib.error.URLError("card endpoint unavailable")
    for _ in range(2):  # the failed fetch is kept, and refuses as the fetch itself did
        with pytest.raises(ValueError, match="Agent Card rejected: the Agent Card could not be fetched"):
            _send()
    assert len(wire.gets) == 2 and wire.posts == [RPC, RPC]


def test_discover_fetches_fresh_and_refreshes_the_kept_card(clock, wire):
    _send(token="")
    moved = {**CARD, "supportedInterfaces": [{"url": BASE + "/moved", "protocolBinding": "JSONRPC"}]}
    wire.card = moved
    assert f"URL: {BASE}/moved" in tools.a2a_discover({"url": BASE})
    assert f"URL: {BASE}/moved" in tools.a2a_discover({"url": BASE})
    assert len(wire.gets) == 3
    _send(token="")
    assert len(wire.gets) == 3 and wire.posts == [RPC, BASE + "/moved"]


@pytest.mark.parametrize("error", [
    urllib.error.URLError("connection refused"),
    ConnectionResetError("reset by peer"),
    urllib.error.HTTPError(RPC, 404, "not found", {}, None),
    urllib.error.HTTPError(RPC, 410, "gone", {}, None),
], ids=["no-connection", "reset", "404", "410"])
def test_a_send_that_finds_the_rpc_url_gone_reads_the_card_again(clock, wire, error):
    _send()
    _send()
    assert len(wire.gets) == 1
    wire.post_error = error
    with pytest.raises(type(error)):
        _send()
    wire.post_error = None
    _send()
    assert len(wire.gets) == 2


def test_another_send_error_keeps_the_card(clock, wire):
    _send()
    wire.post_error = urllib.error.HTTPError(RPC, 500, "boom", {}, None)
    with pytest.raises(urllib.error.HTTPError):
        _send()
    wire.post_error = None
    _send()
    assert len(wire.gets) == 1


def test_at_most_64_peers_are_kept_the_oldest_evicted(clock, wire):
    peers = [{"url": f"https://peer{i}.example", "auth": {}, "timeout": 5} for i in range(65)]
    for peer in peers:
        tools._peer_endpoint("peer", peer)
    assert len(wire.gets) == 65
    tools._peer_endpoint("peer", peers[-1])
    assert len(wire.gets) == 65
    tools._peer_endpoint("peer", peers[0])
    assert len(wire.gets) == 66 and wire.gets[-1][0] == "https://peer0.example/.well-known/agent-card.json"
