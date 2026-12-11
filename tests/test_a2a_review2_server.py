"""A2A async tasks beside background processes, server side (second review).

A task waits only for the notifying background processes its own work started: a process that was
already running in the context's session when the task was dispatched (left by an earlier task, or
by a cancelled one) neither keeps it WORKING nor lends it its notice turn's reply. And a final reply
held for its turn's attachments is released only by its own grace timer, never by the timer of an
earlier deferral of the same task.

CancelTask stops a context's turn only for the task whose turn it is, and a task queued behind a
cancelled turn ends at once; one live async task per context holds against concurrent sends."""

from __future__ import annotations

import asyncio
import concurrent.futures
import itertools
import threading
import time

import pytest

import plugins.platforms.a2a.adapter as mod
from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome
from plugins.platforms.a2a import exchange, protocol
from terminal_backends.process_registry import ProcessSession, process_registry
from tests.plugins.test_a2a_async import _send as _send_ctx
from tests.plugins.test_a2a_background_wait import (INTERIM, _adapter, _get_task, _live, _no_tokens, _on_loop, _rpc,
                                                    _start, _status_text, _turn, _wait_terminal)
from tests.waiting import wait_until

KEY = "a2a-review2-session"
_ids = itertools.count()


def _keyed_adapter(monkeypatch):
    """The background-wait adapter, its tasks dispatched under the known session ``KEY``."""
    adapter, url, seen = _adapter(monkeypatch)
    adapter._event_session_key = lambda _event: KEY  # type: ignore[method-assign]
    return adapter, url, seen


def _process(monkeypatch, *, notify: bool = True) -> ProcessSession:
    """A running background process of session ``KEY`` in the real process registry."""
    proc = ProcessSession(id=f"proc_a2a_review2_{next(_ids)}_{time.time_ns()}", command="sleep 1000",
                          session_key=KEY, notify_on_complete=notify, started_at=time.time())
    monkeypatch.setitem(process_registry._running, proc.id, proc)
    return proc


def _notice(event) -> MessageEvent:
    """The turn the gateway injects when a background process exits: internal, with no message id,
    so its final reply carries no anchor (``_reply_anchor_for_event``)."""
    return MessageEvent(text="[background process exited]", message_type=MessageType.TEXT,
                        source=event.source, internal=True)


def _until(predicate, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


@pytest.mark.parametrize("running", [True, False], ids=["deferred-reply", "direct-reply"])
def test_process_running_before_the_task_does_not_hold_it(monkeypatch, running):
    """G1: a notifying process of the session registered before SendMessage does not keep the new
    async task open: the task completes with its turn's reply, the context takes new messages, and
    the old process's notice turn, when it ends, changes nothing."""
    adapter, url, seen = _keyed_adapter(monkeypatch)
    old = _process(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        _turn(adapter, event, key, "OWN ANSWER", reply_to=event.message_id, running=running)
        done = _wait_terminal(url, task["id"])
        old.exited = True
        _turn(adapter, _notice(event), key, "OLD PROCESS OUTPUT", reply_to=None, running=running)
        after = _get_task(url, task["id"])
        follow_up = _send_ctx(url, "next question", ctx=task["contextId"])
        return done, after, follow_up

    done, after, follow_up = _live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_COMPLETED, done
    assert protocol.extract_text(done["artifacts"][0]) == "OWN ANSWER"
    assert after["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(after["artifacts"][0]) == "OWN ANSWER"
    assert follow_up["status"]["state"] == protocol.STATE_WORKING, follow_up


@pytest.mark.parametrize("running", [True, False], ids=["deferred-reply", "direct-reply"])
def test_process_started_by_the_task_still_holds_it_beside_an_older_one(monkeypatch, running):
    """G2: with an older notifying process still running, a process started during the task keeps
    it WORKING until the notice turn of that process replies."""
    adapter, url, seen = _keyed_adapter(monkeypatch)
    _process(monkeypatch)  # older, never exits during the test

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        own = _process(monkeypatch)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=running)
        waiting = _get_task(url, task["id"])
        own.exited = True
        _turn(adapter, _notice(event), key, "FINE-T1", reply_to=None, running=running)
        return waiting, _wait_terminal(url, task["id"])

    waiting, done = _live(adapter, flow)
    assert waiting["status"]["state"] == protocol.STATE_WORKING, waiting
    assert _status_text(waiting) == "waiting for background process: " + INTERIM
    assert done["status"]["state"] == protocol.STATE_COMPLETED, done
    assert protocol.extract_text(done["artifacts"][0]) == "FINE-T1"


def test_settle_sweep_ignores_a_process_older_than_the_task(monkeypatch):
    """The watchdog settles a waiting task ten minutes after its own process ended, although an
    older notifying process of the session is still running."""
    adapter, url, seen = _keyed_adapter(monkeypatch)
    _process(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        own = _process(monkeypatch)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=False)
        t0 = 1_000_000.0
        assert adapter._settle_background_once(now=t0) == []  # its own process runs
        own.exited = True
        assert adapter._settle_background_once(now=t0 + 10) == []  # first idle tick
        assert adapter._settle_background_once(now=t0 + 10 + 600) == [task["id"]]
        return _wait_terminal(url, task["id"])

    done = _live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_COMPLETED, done
    assert protocol.extract_text(done["artifacts"][0]) == INTERIM


@pytest.mark.parametrize("end", ["complete", "cancel"])
def test_baseline_is_dropped_when_the_task_ends(monkeypatch, end):
    """G3: the set of processes recorded at dispatch lives as long as the task: the adapter holds
    no entry for it once the task completed or was cancelled."""
    adapter, url, seen = _keyed_adapter(monkeypatch)
    old = _process(monkeypatch)

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        recorded = adapter._bg_baseline.get(task["id"])
        own = _process(monkeypatch)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=False)
        if end == "cancel":
            _rpc(url, "CancelTask", {"id": task["id"]})
        else:
            own.exited = True
            _turn(adapter, _notice(event), key, "FINE-T1", reply_to=None, running=False)
        state = _wait_terminal(url, task["id"])["status"]["state"]
        _until(lambda: task["id"] not in adapter._async_tasks)
        return recorded, state, task["id"] in adapter._bg_baseline, len(adapter._bg_baseline)

    recorded, state, kept, size = _live(adapter, flow)
    assert recorded == frozenset({old.id})
    assert state == (protocol.STATE_CANCELED if end == "cancel" else protocol.STATE_COMPLETED)
    assert not kept and size == 0


def test_old_grace_timer_does_not_release_the_notice_turns_reply(monkeypatch):
    """G4: the first final reply is held for attachments (grace timer armed), the turn ends and the
    task waits for its process; the process exits and the notice turn's final reply is held under
    the same task. The first timer must not complete the task with it before that turn's
    attachments arrive: the turn's end releases it, attachments included. The test fires the first
    timer itself, as the loop would once its grace period is over, unless it was disarmed."""
    adapter, url, seen = _keyed_adapter(monkeypatch)
    monkeypatch.setattr(mod, "_ATTACHMENT_GRACE", 60.0)  # no grace timer fires by itself in this test

    def flow():
        task, event, key = _start(adapter, url, seen, monkeypatch)
        ctx = event.source.chat_id
        own = _process(monkeypatch)
        armed: list = []  # (handle, callback, args) of each grace timer the adapter arms
        call_later = adapter._loop.call_later

        def spy(delay, callback, *args, **kwargs):
            handle = call_later(delay, callback, *args, **kwargs)
            if callback == adapter._release_deferred:
                armed.append((handle, callback, args))
            return handle
        monkeypatch.setattr(adapter._loop, "call_later", spy)

        async def first_grace_period_ends():
            handle, callback, args = armed[0]
            if not handle.cancelled():  # an armed timer fires once its grace period is over
                callback(*args)

        adapter._active_sessions[key] = asyncio.Event()
        _on_loop(adapter, adapter.send(ctx, INTERIM, reply_to=event.message_id, metadata={"notify": True}))
        adapter._active_sessions.pop(key, None)
        _on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))
        assert _get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING

        own.exited = True
        notice = _notice(event)
        adapter._active_sessions[key] = asyncio.Event()  # the notice turn runs
        _on_loop(adapter, adapter.send(ctx, "FINE-T1", reply_to=None, metadata={"notify": True}))
        assert len(armed) == 2  # the first deferral's timer and the notice turn's
        _on_loop(adapter, first_grace_period_ends())
        mid = _get_task(url, task["id"])
        out = exchange.context_dir(ctx) / "late.bin"
        out.write_bytes(b"attachment of the notice turn")
        _on_loop(adapter, adapter.send_document(ctx, str(out), reply_to=None))
        adapter._active_sessions.pop(key, None)
        _on_loop(adapter, adapter.on_processing_complete(notice, ProcessingOutcome.SUCCESS))
        return mid, _wait_terminal(url, task["id"])

    mid, done = _live(adapter, flow)
    assert mid["status"]["state"] == protocol.STATE_WORKING, mid
    assert done["status"]["state"] == protocol.STATE_COMPLETED, done
    assert protocol.extract_text(done["artifacts"][0]) == "FINE-T1"
    files = [p for a in done["artifacts"] for p in a["parts"] if "text" not in p]
    assert len(files) == 1, done["artifacts"]


# -- CancelTask stops only the running task's turn; one live async task per context is atomic --

def _blocking(url: str, text: str, ctx: str) -> dict:
    return _send_ctx(url, text, ctx=ctx, immediate=False)


def _stopping_core(adapter, seen) -> list:
    """Record each session the adapter stops; like the core, stopping ends the running turn (the
    first dispatched event) as CANCELLED."""
    stopped: list = []

    async def cancel_session_processing(session_key, **_kwargs):
        stopped.append(session_key)
        await adapter.on_processing_complete(seen[0], ProcessingOutcome.CANCELLED)

    adapter.cancel_session_processing = cancel_session_processing  # type: ignore[method-assign]
    return stopped


def _two_blocking_tasks(pool, url, seen, ctx: str):
    """Task A dispatched (its turn runs), then task B on the same context (queued behind it)."""
    first = pool.submit(_blocking, url, "task A", ctx)
    _until(lambda: len(seen) == 1)
    second = pool.submit(_blocking, url, "task B", ctx)
    _until(lambda: len(seen) == 2)
    return first, second, seen[0].message_id, seen[1].message_id


def test_cancel_of_a_queued_blocking_task_leaves_the_running_turn_alone(monkeypatch):
    """G1: CancelTask of task B, queued behind task A's turn on the same context, does not stop
    that turn: A still completes with its reply, B is CANCELED."""
    adapter, url, seen = _adapter(monkeypatch)
    stopped = _stopping_core(adapter, seen)
    ctx = f"ctx-cancel-queued-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            first, second, a_id, b_id = _two_blocking_tasks(pool, url, seen, ctx)
            cancelled = _rpc(url, "CancelTask", {"id": b_id})["result"]
            b_done = second.result(10)
            # CancelTask schedules a stop on the loop before it answers: one loop round trip runs it
            _on_loop(adapter, asyncio.sleep(0))
            _on_loop(adapter, adapter.send(ctx, "A ANSWER", reply_to=a_id, metadata={"notify": True}))
            return cancelled, b_done, first.result(10)

    cancelled, b_done, a_done = _live(adapter, flow)
    assert stopped == []
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert b_done["status"]["state"] == protocol.STATE_CANCELED, b_done
    assert a_done["status"]["state"] == protocol.STATE_COMPLETED, a_done
    assert protocol.extract_text(a_done["artifacts"][0]) == "A ANSWER"


def test_cancel_of_the_running_blocking_task_fails_the_tasks_queued_behind_it(monkeypatch):
    """G2: CancelTask of task A stops its turn; task B, whose queued event that stop discards,
    ends FAILED at once with a text naming the cancelled task instead of waiting for its timeout."""
    monkeypatch.setenv("A2A_REPLY_TIMEOUT", "8")
    adapter, url, seen = _adapter(monkeypatch)
    stopped = _stopping_core(adapter, seen)
    ctx = f"ctx-cancel-running-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            first, second, a_id, _b_id = _two_blocking_tasks(pool, url, seen, ctx)
            key = adapter._task_sessions[a_id]
            t0 = time.monotonic()
            cancelled = _rpc(url, "CancelTask", {"id": a_id})["result"]
            b_done = second.result(15)
            waited = time.monotonic() - t0
            _until(lambda: stopped)
            return key, a_id, cancelled, first.result(10), b_done, waited

    key, a_id, cancelled, a_done, b_done, waited = _live(adapter, flow)
    assert key and stopped == [key]
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert a_done["status"]["state"] == protocol.STATE_CANCELED, a_done
    assert b_done["status"]["state"] == protocol.STATE_FAILED, b_done
    assert "was cancelled" in _status_text(b_done) and a_id in _status_text(b_done), b_done
    assert waited < 5, waited


def _held_user_persist(monkeypatch) -> tuple[list, threading.Event]:
    """Widen the window between the busy check and the task's registration: writing the inbound
    message to the conversation log waits until the test sets the returned ``release`` Event (at
    most 10 s); ``entered`` gets one item per write that reached the window."""
    real = protocol.persist_message
    entered: list = []
    release = threading.Event()

    def held(context_id, role, text, *args, **kwargs):
        if role == "user":
            entered.append(context_id)
            release.wait(timeout=10)
        return real(context_id, role, text, *args, **kwargs)

    monkeypatch.setattr(protocol, "persist_message", held)
    return entered, release


def test_concurrent_async_sends_on_one_context_admit_exactly_one(monkeypatch):
    """G4: two returnImmediately sends racing on one context: one is accepted (WORKING), the other
    REJECTED as busy, and only one turn is dispatched."""
    adapter, url, seen = _adapter(monkeypatch)
    entered, release = _held_user_persist(monkeypatch)
    ctx = f"ctx-async-race-{time.time_ns()}"
    start = threading.Barrier(2)

    def send(text):
        start.wait(5)
        return _send_ctx(url, text, ctx=ctx)

    def flow():
        try:
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                sends = [pool.submit(send, "one"), pool.submit(send, "two")]
                # the first admission stays in its window until the other send is decided (or got in too)
                wait_until(lambda: any(f.done() for f in sends) or len(entered) == 2, what="the second send decided")
                release.set()
                results = [f.result(15) for f in sends]
        finally:
            release.set()
        _on_loop(adapter, asyncio.sleep(0))  # each accepted send scheduled its turn's dispatch before answering
        return results, len(seen)

    results, dispatched = _live(adapter, flow)
    states = sorted(r["status"]["state"] for r in results)
    assert states == sorted([protocol.STATE_WORKING, protocol.STATE_REJECTED]), results
    rejected = next(r for r in results if r["status"]["state"] == protocol.STATE_REJECTED)
    assert "context busy" in _status_text(rejected)
    assert dispatched == 1


@pytest.mark.parametrize("first", ["blocking", "async"])
def test_blocking_and_async_send_racing_on_one_context_are_decided_atomically(monkeypatch, first):
    """A blocking and a returnImmediately send on one context, the second arriving while the first
    is still being admitted: the async one is refused while a blocking task is there, and a
    blocking one is refused while an async task owns the context."""
    adapter, url, seen = _adapter(monkeypatch)
    entered, release = _held_user_persist(monkeypatch)
    ctx = f"ctx-mixed-race-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            admitted = pool.submit(_send_ctx, url, "first", ctx=ctx, immediate=first == "async")
            try:
                wait_until(lambda: entered, timeout=5, what="the first send in its admission window")
                second = _send_ctx(url, "second", ctx=ctx, immediate=first == "blocking")
            finally:
                release.set()
            _until(lambda: seen)
            if first == "blocking":  # answer the blocking task so its request returns
                _on_loop(adapter, adapter.send(ctx, "ANSWER", reply_to=seen[0].message_id, metadata={"notify": True}))
            return admitted.result(15), second, len(seen)

    admitted, second, dispatched = _live(adapter, flow)
    assert second["status"]["state"] == protocol.STATE_REJECTED, second
    assert "context busy" in _status_text(second)
    assert admitted["status"]["state"] == (protocol.STATE_COMPLETED if first == "blocking" else protocol.STATE_WORKING)
    assert dispatched == 1


@pytest.mark.parametrize("immediate", [True, False], ids=["async", "blocking"])
def test_context_is_free_again_after_an_exception_during_file_import(monkeypatch, immediate):
    """G4: a send that fails while importing its files leaves no claim on the context: the next
    returnImmediately send there is accepted."""
    adapter, url, _seen = _adapter(monkeypatch)
    ctx = f"ctx-import-error-{time.time_ns()}"

    real, calls = adapter._receive_files, []

    def fails_once(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise OSError("disk full")
        return real(*args, **kwargs)

    monkeypatch.setattr(adapter, "_receive_files", fails_once)

    def flow():
        params = {"message": protocol.text_message(protocol.ROLE_USER, "with a file", context_id=ctx)}
        with pytest.raises(OSError):
            adapter._prepare_task(params, "peer", async_mode=immediate, client_ip="127.0.0.1")
        claims = (dict(adapter._async_contexts), dict(adapter._admitting))
        return claims, _send_ctx(url, "next", ctx=ctx)

    claims, after = _live(adapter, flow)
    assert claims == ({}, {})
    assert after["status"]["state"] == protocol.STATE_WORKING, after
