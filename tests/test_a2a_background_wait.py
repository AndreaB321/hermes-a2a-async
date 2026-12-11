"""A2A async tasks whose agent moved a long command to a background process: a final reply sent while
the task's session owns a running process that will notify the session on exit does not complete the
task. It stays WORKING with that reply as progress, and the next final reply on its context (the turn
the process notice starts has its own event id) completes it. The watchdog completes it with the reply
it has once no such process ran for ten minutes. Without such a process, and for blocking tasks, the
final reply completes the task at once. A turn that ends with no reply at all fails its task."""

from __future__ import annotations

import asyncio
import json
import socket
import time
import urllib.request
from types import SimpleNamespace

import pytest

from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome
from plugins.platforms.a2a import protocol
from terminal_backends.process_registry import ProcessSession, process_registry
from tests.plugins.test_a2a_plugin import _bare_adapter
from tests.waiting import wait_until

INTERIM = "I don't have FINE-T1 yet; I'll be notified when it exits."


@pytest.fixture(autouse=True)
def _no_tokens(monkeypatch):
    for var in ("A2A_BEARER_TOKEN", "A2A_PEER_TOKENS", "A2A_HOST", "A2A_TRUSTED_PEERS"):
        monkeypatch.delenv(var, raising=False)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _adapter(monkeypatch):
    """Live adapter whose mocked agent never replies by itself: the test plays the turns."""
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(port))
    adapter = A2AAdapter(PlatformConfig(enabled=True, extra={"port": port}))
    seen: list = []

    async def handle_message(event):
        seen.append(event)

    adapter.handle_message = handle_message  # type: ignore[method-assign]
    adapter._message_handler = object()
    return adapter, f"http://127.0.0.1:{port}/", seen


def _rpc(url: str, method: str, params: dict) -> dict:
    body = json.dumps({"jsonrpc": "2.0", "id": "1", "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode())


def _send(url: str, text: str, *, immediate: bool = True) -> dict:
    params: dict = {"message": protocol.text_message(protocol.ROLE_USER, text)}
    if immediate:
        params["configuration"] = {"returnImmediately": True}
    return protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])


def _get_task(url: str, task_id: str) -> dict:
    return _rpc(url, "GetTask", {"id": task_id})["result"]


def _status_text(task: dict) -> str:
    message = task["status"].get("message")
    return protocol.extract_text(message) if message else ""


def _wait_terminal(url: str, task_id: str) -> dict:
    deadline = time.monotonic() + 10
    while (got := _get_task(url, task_id))["status"]["state"] == protocol.STATE_WORKING:
        assert time.monotonic() < deadline, got
        time.sleep(0.05)
    return got


def _live(adapter, fn):
    async def run():
        assert await adapter.connect() is True
        try:
            return await asyncio.to_thread(fn)
        finally:
            await adapter.disconnect()
    return asyncio.run(run())


def _on_loop(adapter, coro):
    return asyncio.run_coroutine_threadsafe(coro, adapter._loop).result(timeout=10)


def _background_process(monkeypatch, session_key: str, *, notify: bool = True) -> ProcessSession:
    """A running background process of ``session_key`` in the real process registry."""
    proc = ProcessSession(id=f"proc_a2a_test_{int(time.time() * 1e6)}", command="sleep 1000 && echo FINE-T1",
                          session_key=session_key, notify_on_complete=notify, started_at=time.time())
    monkeypatch.setitem(process_registry._running, proc.id, proc)
    return proc


def _start(adapter, url, seen, monkeypatch, *, immediate: bool = True):
    """Send a task, wait for its turn to be dispatched, and give it a known session key."""
    task = _send(url, "run `sleep 1000 && echo FINE-T1` and tell me its output", immediate=immediate) \
        if immediate else None
    deadline = time.monotonic() + 10
    while not seen:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    event = seen[0]
    task_id = event.message_id
    key = adapter._task_sessions.get(task_id) or "a2a-test-session"
    adapter._task_sessions[task_id] = key
    if task_id in adapter._async_tasks:
        adapter._async_tasks[task_id] = (event.source.chat_id, key, time.time())
    return task, event, key


def _turn(adapter, event, key: str, reply: str, *, reply_to: str | None, running: bool) -> None:
    """One agent turn ending with its final reply, as the gateway runs it: with ``running`` the
    session's turn guard is held during the send (the reply waits for attachments) and the turn's
    completion releases it."""
    if running:
        adapter._active_sessions[key] = asyncio.Event()
    try:
        _on_loop(adapter, adapter.send(event.source.chat_id, reply, reply_to=reply_to, metadata={"notify": True}))
    finally:
        adapter._active_sessions.pop(key, None)
    _on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))


@pytest.mark.parametrize("running", [True, False], ids=["deferred-reply", "direct-reply"])
def test_final_reply_beside_notifying_process_waits_for_the_notice_turn(monkeypatch, running):
    """G1: the final reply sent while the session owns a running notifying background process leaves
    the task WORKING with that reply as progress; the notice turn's final reply, anchored to its own
    event, completes the task with its text. Interim sends meanwhile are progress."""
    adapter, url, seen = _adapter(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        proc = _background_process(monkeypatch, key)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=running)
        waiting = _get_task(url, task["id"])
        assert waiting["status"]["state"] == protocol.STATE_WORKING, waiting
        assert _status_text(waiting) == "waiting for background process: " + INTERIM

        proc.exited = True  # the process ends; the gateway injects its notice as a new turn
        notice = MessageEvent(text="[process proc_x exited]", message_type=MessageType.TEXT,
                              source=event.source, internal=True, message_id="notice-evt-1")
        assert adapter.note_progress(event.source.chat_id, "reading the output")
        assert _status_text(_get_task(url, task["id"])) == "reading the output"
        _turn(adapter, notice, key, "FINE-T1", reply_to="notice-evt-1", running=running)
        return _wait_terminal(url, task["id"])

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_COMPLETED, got
    assert protocol.extract_text(got["artifacts"][0]) == "FINE-T1"


def test_waiting_task_completes_with_its_last_reply_ten_minutes_after_the_process_ended(monkeypatch):
    """G2: no final reply follows the process's end (fake clock): the orphan sweep leaves the task
    alone, and the watchdog completes it with the reply it has 600 s after it first saw no process."""
    import plugins.platforms.a2a.adapter as mod

    adapter, url, seen = _adapter(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        proc = _background_process(monkeypatch, key)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=False)
        monkeypatch.setattr(mod, "_orphan_timeout", lambda: 0.0)
        stamps = (adapter.tasks._tasks[task["id"]]["created_at"], adapter._async_tasks[task["id"]][2])
        wait_until(lambda: time.time() > max(stamps), what="the task to be older than the zero orphan timeout")
        assert adapter._fail_orphans_once() == []
        t0 = 1_000_000.0
        assert adapter._settle_background_once(now=t0) == []  # still running: no clock
        proc.exited = True
        assert adapter._settle_background_once(now=t0 + 5000) == []  # first tick without one
        assert adapter._settle_background_once(now=t0 + 5000 + 599) == []
        assert _get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING
        assert adapter._settle_background_once(now=t0 + 5000 + 600) == [task["id"]]
        return _wait_terminal(url, task["id"])

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_COMPLETED, got
    assert protocol.extract_text(got["artifacts"][0]) == INTERIM


@pytest.mark.parametrize("process", ["none", "silent"])
def test_final_reply_without_notifying_process_completes_at_once(monkeypatch, process):
    """G3: with no background process, or only one that will not notify the session, the final
    reply completes the async task at once, as before."""
    adapter, url, seen = _adapter(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        if process == "silent":
            _background_process(monkeypatch, key, notify=False)
        _turn(adapter, event, key, "ALL DONE", reply_to=event.message_id, running=False)
        return _wait_terminal(url, task["id"])

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_COMPLETED, got
    assert protocol.extract_text(got["artifacts"][0]) == "ALL DONE"


def test_blocking_task_completes_beside_notifying_process(monkeypatch):
    """A blocking task is unchanged: its final reply completes it even while a notifying background
    process of its session runs."""
    import threading

    adapter, url, seen = _adapter(monkeypatch)

    def flow():
        result: dict = {}
        caller = threading.Thread(target=lambda: result.update(_send(url, "quick", immediate=False)))
        caller.start()
        _task, event, key = _start(adapter, url, seen, monkeypatch, immediate=False)
        _background_process(monkeypatch, key)
        _turn(adapter, event, key, "BLOCKING DONE", reply_to=event.message_id, running=False)
        caller.join(timeout=10)
        return result

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_COMPLETED, got
    assert protocol.extract_text(got["artifacts"][0]) == "BLOCKING DONE"


class TestEmptyTurnEnd:
    """A turn that ends with no text and no files must not complete the task with ""."""

    def _end_turn(self, draining, send_notice=False):
        from gateway.platforms.event import ProcessingOutcome

        adapter = _bare_adapter()
        adapter.gateway_runner = SimpleNamespace(_draining=draining)
        fut = adapter._add_pending("task-empty", "ctx-empty")
        event = SimpleNamespace(message_id="task-empty", _streamed_final_response="")

        async def run():
            if send_notice:  # the gateway's shutdown notice: interim marker, anchored to no task
                await adapter.send("ctx-empty", "Gateway shutting down", metadata={"_interim_send": True})
            await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)

        try:
            asyncio.run(run())
            return fut.result(timeout=0)
        finally:
            adapter._pop_pending("task-empty")

    def test_empty_turn_during_shutdown_is_failed_as_interrupted(self):
        state, text = self._end_turn(draining=True, send_notice=True)
        assert state == protocol.STATE_FAILED
        assert text == ("[interrupted: the agent's gateway restarted before the task finished; "
                        "the work did not complete]")

    def test_empty_turn_not_shutting_down_is_failed_without_reply(self):
        assert self._end_turn(draining=False) == (
            protocol.STATE_FAILED, "[the agent ended its turn without a reply]")

    def test_shutdown_notice_does_not_complete_task(self):
        adapter = _bare_adapter()
        fut = adapter._add_pending("task-n", "ctx-n")
        try:
            asyncio.run(adapter.send("ctx-n", "restarting", reply_to="task-n", metadata={"_interim_send": True}))
            assert fut.done() is False
        finally:
            adapter._pop_pending("task-n")
