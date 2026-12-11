"""A2A async stage 2, cancel side: CancelTask stops the running turn through the core stop path
(``cancel_session_processing``) and no later reply completes the task; a notify send that is a
command reply (anchored to another event, as ``_dispatch_inline_reply`` sends it) completes no
task; the caller's follower turns a CANCELED result into a short note."""

from __future__ import annotations

import asyncio
import time

from plugins.platforms.a2a import follower, protocol
from tests.plugins.test_a2a_async import _adapter, _get_task, _live, _no_tokens, _rpc, _send
from tests.waiting import wait_until


def _final(adapter, context_id: str, text: str, reply_to: str) -> None:
    """A notify send from the HTTP-side test thread, run on the adapter's loop."""
    asyncio.run_coroutine_threadsafe(
        adapter.send(context_id, text, reply_to=reply_to, metadata={"notify": True}), adapter._loop).result(5)


def test_command_reply_on_context_with_live_task_leaves_it_working(monkeypatch):
    """G3: a /stop acknowledgement (notify, anchored to the command's own event) is not the
    running task's final reply; the turn's own final reply (anchored to the task id) is."""
    adapter, url, _ = _adapter(monkeypatch, reply=None)

    def flow():
        task = _send(url, "long job")
        # Had the command reply completed the task, "REAL ANSWER" could not: the artifact checks it.
        _final(adapter, task["contextId"], "Stopped.", reply_to="cmd-event-1")
        after_command = _get_task(url, task["id"])
        _final(adapter, task["contextId"], "REAL ANSWER", reply_to=task["id"])
        deadline = time.monotonic() + 5
        while (got := _get_task(url, task["id"]))["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        return after_command, got

    after_command, got = _live(adapter, flow)
    assert after_command["status"]["state"] == protocol.STATE_WORKING, after_command
    assert got["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(got["artifacts"][0]) == "REAL ANSWER"


def test_cancel_stops_the_turn_and_a_late_final_reply_delivers_nothing(monkeypatch):
    """G2: CancelTask on a running async task calls the core stop path for that task's session,
    the task is CANCELED, and the turn's final reply arriving afterwards changes nothing."""
    adapter, url, _ = _adapter(monkeypatch, reply=None)
    stopped: list = []

    async def cancel_session_processing(session_key, **kwargs):
        stopped.append(session_key)

    adapter.cancel_session_processing = cancel_session_processing  # type: ignore[method-assign]

    def flow():
        task = _send(url, "long job")
        session_key = adapter._async_tasks[task["id"]][1]
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        deadline = time.monotonic() + 5
        while not stopped:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        _final(adapter, task["contextId"], "LATE ANSWER", reply_to=task["id"])
        # send() has returned; the task's waiter thread is the one thing left to record an outcome.
        wait_until(lambda: task["id"] not in adapter._async_tasks, what="the task's waiter thread to finish")
        return session_key, cancelled, _get_task(url, task["id"])

    session_key, cancelled, got = _live(adapter, flow)
    assert session_key and stopped == [session_key]
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert got["status"]["state"] == protocol.STATE_CANCELED
    assert "artifacts" not in got and "message" not in got["status"], got


def test_follower_note_for_a_cancelled_task():
    rec = {"peer": "bob", "task_id": "t1", "context_id": "c1",
           "result": {"state": protocol.STATE_CANCELED, "text": ""}}
    text = follower.format_result(rec)
    assert "state=canceled" in text and "cancelled before it finished" in text
