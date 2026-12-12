"""Read-only task queries count in their own rate-limit bucket (10x the limit), apart from the
caller's SendMessage traffic."""

from __future__ import annotations

import urllib.error

import pytest

from plugins.platforms.a2a import protocol

from tests.plugins.test_a2a_phase23 import _make_live_adapter, _post_json, _send_body

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

_READ = {"bucket": "read", "multiplier": 10}


def _status(url, body) -> int:
    try:
        _post_json(url, body)
        return 200
    except urllib.error.HTTPError as e:
        return e.code


def _get_task_body():
    return {"jsonrpc": "2.0", "id": "1", "method": "GetTask", "params": {"id": "no-such-task"}}


def test_read_bucket_refuses_at_ten_times_the_limit_plus_one(monkeypatch):
    monkeypatch.setenv("A2A_RATE_LIMIT", "2")
    rl = protocol.RateLimiter()
    assert all(rl.allow("peer", **_READ) for _ in range(20))
    assert rl.allow("peer", **_READ) is False


def test_exhausting_the_read_bucket_leaves_the_normal_one(monkeypatch):
    monkeypatch.setenv("A2A_RATE_LIMIT", "2")
    rl = protocol.RateLimiter()
    while rl.allow("peer", **_READ):
        pass
    assert rl.allow("peer") is True
    assert rl.allow("peer") is True
    assert rl.allow("peer") is False


def test_get_task_does_not_spend_the_send_message_budget(monkeypatch):
    monkeypatch.delenv("A2A_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("A2A_PEER_TOKENS", raising=False)
    monkeypatch.setenv("A2A_RATE_LIMIT", "2")
    adapter, base = _make_live_adapter(monkeypatch)

    import asyncio

    async def run():
        assert await adapter.connect() is True

        def _calls():
            before = protocol.metrics.rate_limit_triggers
            sends = [_status(base + "/", _send_body("hi")) for _ in range(3)]
            assert sends[2] == 429
            assert protocol.metrics.rate_limit_triggers == before + 1
            # 20 GetTask pass the rate limiter (the unknown task id is a JSON-RPC error, never a 429)
            assert 429 not in [_status(base + "/", _get_task_body()) for _ in range(20)]
            assert _status(base + "/", _get_task_body()) == 429
            assert protocol.metrics.rate_limit_triggers == before + 2

        await asyncio.to_thread(_calls)
        await adapter.disconnect()

    asyncio.run(run())


def test_exhausted_read_bucket_does_not_block_send_message(monkeypatch):
    monkeypatch.delenv("A2A_BEARER_TOKEN", raising=False)
    monkeypatch.delenv("A2A_PEER_TOKENS", raising=False)
    monkeypatch.setenv("A2A_RATE_LIMIT", "2")
    adapter, base = _make_live_adapter(monkeypatch)

    import asyncio

    async def run():
        assert await adapter.connect() is True

        def _calls():
            reads = [_status(base + "/", _get_task_body()) for _ in range(21)]
            assert reads[-1] == 429 and 429 not in reads[:-1]
            assert _status(base + "/", _send_body("hi")) == 200

        await asyncio.to_thread(_calls)
        await adapter.disconnect()

    asyncio.run(run())
