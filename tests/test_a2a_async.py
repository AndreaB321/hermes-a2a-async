"""A2A async tasks, server side: ``returnImmediately`` acknowledges at once with a WORKING task, the
task has no reply window (it completes whenever the agent replies), SubscribeToTask waits until it is
terminal, a new message to a context with a live async task is refused as busy, and the watchdog fails
an async task only when no turn runs for its session."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
import urllib.request

import pytest

from plugins.platforms.a2a import protocol
from tests.waiting import wait_until


@pytest.fixture(autouse=True)
def _no_tokens(monkeypatch):
    for var in ("A2A_BEARER_TOKEN", "A2A_PEER_TOKENS", "A2A_HOST", "A2A_TRUSTED_PEERS"):
        monkeypatch.delenv(var, raising=False)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _adapter(monkeypatch, release: threading.Event | None = None, reply: str | None = "DONE"):
    """Live adapter whose mocked agent replies ``reply`` (None = never) at once, or, given ``release``,
    once the test sets that Event (a 10 s deadline, so a test that fails first cannot hang)."""
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(port))
    adapter = A2AAdapter(PlatformConfig(enabled=True, extra={"port": port}))
    seen: list = []

    async def handle_message(event):
        seen.append(event)
        if release is not None:
            await asyncio.to_thread(release.wait, 10)
        if reply is not None:
            await adapter.send(event.source.chat_id, reply, metadata={"notify": True})

    adapter.handle_message = handle_message  # type: ignore[method-assign]
    adapter._message_handler = object()
    return adapter, f"http://127.0.0.1:{port}/", seen


def _rpc(url: str, method: str, params: dict, timeout: float = 15) -> dict:
    body = json.dumps({"jsonrpc": "2.0", "id": "1", "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def _send(url: str, text: str, ctx: str = "", *, immediate: bool = True, legacy: bool = False) -> dict:
    params: dict = {"message": protocol.text_message(protocol.ROLE_USER, text, context_id=ctx)}
    if immediate:
        params["configuration"] = {"blocking": False} if legacy else {"returnImmediately": True}
    return protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])


def _subscribe(url: str, task_id: str, timeout: float = 20) -> list[dict]:
    body = json.dumps({"jsonrpc": "2.0", "id": "s", "method": "SubscribeToTask", "params": {"id": task_id}}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode()
    return [json.loads(line[5:].strip()) for line in raw.splitlines() if line.startswith("data:")]


def _get_task(url: str, task_id: str) -> dict:
    return _rpc(url, "GetTask", {"id": task_id})["result"]


def _live(adapter, fn):
    async def run():
        assert await adapter.connect() is True
        try:
            return await asyncio.to_thread(fn)
        finally:
            await adapter.disconnect()
    return asyncio.run(run())


@pytest.mark.parametrize("legacy", [False, True])
def test_return_immediately_answers_working_then_completes(monkeypatch, legacy):
    """G1: the acknowledgement arrives in < 1 s as WORKING; the task completes later."""
    release = threading.Event()
    adapter, url, _ = _adapter(monkeypatch, release)

    def flow():
        t0 = time.monotonic()
        task = _send(url, "slow job", legacy=legacy)
        elapsed = time.monotonic() - t0
        assert task["status"]["state"] == protocol.STATE_WORKING and task["contextId"] and task["id"]
        assert elapsed < 1.0, elapsed
        release.set()  # the agent replies only after the acknowledgement
        deadline = time.monotonic() + 10
        while (got := _get_task(url, task["id"]))["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.2)
        return got

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(got["artifacts"][0]) == "DONE"


def test_blocking_send_unchanged(monkeypatch):
    adapter, url, _ = _adapter(monkeypatch)
    task = _live(adapter, lambda: _send(url, "quick", immediate=False))
    assert task["status"]["state"] == protocol.STATE_COMPLETED


def test_async_task_outlives_reply_timeout_and_subscriber_gets_result(monkeypatch):
    """G2: with A2A_REPLY_TIMEOUT=1 an async task whose agent replies after two reply windows ends
    COMPLETED, and a SubscribeToTask stream opened while it runs receives that final result. The
    proof that the windows have passed: two blocking tasks sent after it, one after the other, have
    failed with "did not reply in time"; only then does the agent reply. Waiters wake (and would
    check a reply deadline) every keepalive period, here 0.25 s, so one window is not enough."""
    import plugins.platforms.a2a.adapter as mod

    monkeypatch.setenv("A2A_REPLY_TIMEOUT", "1")
    monkeypatch.setattr(mod, "_SSE_KEEPALIVE", 0.25)
    release = threading.Event()
    adapter, url, _ = _adapter(monkeypatch, release, reply="LATE ANSWER")

    def flow():
        task = _send(url, "long job")
        streamed: list = []
        stream = threading.Thread(target=lambda: streamed.append(_subscribe(url, task["id"])), daemon=True)
        stream.start()
        wait_until(lambda: adapter.tasks._listeners.get(task["id"]), what="the SubscribeToTask stream to open")
        timed_out = [_send(url, f"blocking job {i}", immediate=False) for i in range(2)]
        release.set()
        stream.join(20)
        return timed_out, streamed, _get_task(url, task["id"])

    timed_out, streamed, got = _live(adapter, flow)
    for blocking in timed_out:
        assert blocking["status"]["state"] == protocol.STATE_FAILED, blocking
        assert protocol.extract_text(blocking["status"]["message"]) == "[agent did not reply in time]"
    assert got["status"]["state"] == protocol.STATE_COMPLETED, got
    [events] = streamed
    states = [e["result"]["statusUpdate"]["status"]["state"] for e in events if "statusUpdate" in e.get("result", {})]
    assert states[-1] == protocol.STATE_COMPLETED, events
    artifacts = [e["result"]["artifactUpdate"] for e in events if "artifactUpdate" in e.get("result", {})]
    assert protocol.extract_text(artifacts[0]["artifact"]) == "LATE ANSWER"


def test_new_message_to_context_with_live_async_task_is_rejected_busy(monkeypatch):
    """G3: while an async task runs on a context, a new message there is REJECTED as busy and never
    reaches the agent; once it finishes the context is usable again."""
    release = threading.Event()
    adapter, url, seen = _adapter(monkeypatch, release)

    def flow():
        first = _send(url, "first")
        busy = _send(url, "second", ctx=first["contextId"], immediate=False)
        busy_async = _send(url, "third", ctx=first["contextId"])
        release.set()  # "first" ends only after both were refused
        deadline = time.monotonic() + 10
        while _get_task(url, first["id"])["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.2)
        after = _send(url, "fourth", ctx=first["contextId"], immediate=False)
        return busy, busy_async, after

    busy, busy_async, after = _live(adapter, flow)
    for task in (busy, busy_async):
        assert task["status"]["state"] == protocol.STATE_REJECTED
        busy_text = protocol.extract_text(task["status"]["message"])
        assert busy_text.startswith("context busy:") and "a2a_task_get" in busy_text and "a2a_task_cancel" in busy_text
    assert after["status"]["state"] == protocol.STATE_COMPLETED
    assert len(seen) == 2  # "first" and "fourth" only


def test_watchdog_fails_async_task_only_without_a_running_turn(monkeypatch):
    """An async task past the orphan grace stays WORKING while its session has a running turn, and
    is failed once no turn runs for it."""
    import plugins.platforms.a2a.adapter as mod

    adapter, url, _ = _adapter(monkeypatch, reply=None)

    def flow():
        task = _send(url, "never answered")
        key = adapter._async_tasks[task["id"]][1] or "a2a-test-session"
        adapter._async_tasks[task["id"]] = (task["contextId"], key, time.time())
        monkeypatch.setattr(mod, "_orphan_timeout", lambda: -1.0)  # its grace has already passed
        adapter._active_sessions[key] = asyncio.Event()
        assert adapter._fail_orphans_once() == []
        assert _get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING
        del adapter._active_sessions[key]
        assert adapter._fail_orphans_once() == [task["id"]]
        deadline = time.monotonic() + 10
        while (got := _get_task(url, task["id"]))["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        return got

    assert _live(adapter, flow)["status"]["state"] == protocol.STATE_FAILED
