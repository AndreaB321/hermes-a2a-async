"""CancelTask also stops the background processes the cancelled task started: those of its session not
running when it was dispatched, through the registry's own ``kill_process``, best effort per process.
A process that was already running, one of another session, one started by another task's turn and
every process of a task whose cancel is refused are left alone."""

from __future__ import annotations

import concurrent.futures
import contextvars
import itertools
import json
import logging
import sys
import threading
import time
import urllib.request

import pytest

from gateway.platforms.event import MessageEvent, MessageType
from plugins.platforms.a2a import adapter as adapter_mod
from plugins.platforms.a2a import protocol
from terminal_backends.process_registry import ProcessRegistry, ProcessSession, process_registry
from tests.plugins.test_a2a_async import _adapter, _get_task, _live, _rpc, _send
from tests.plugins.test_a2a_background_wait import INTERIM, _turn
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

_ids = itertools.count()
_LOGGER = "plugins.platforms.a2a.adapter"
_PROFILE: contextvars.ContextVar[str] = contextvars.ContextVar("a2a_cancel_test_profile")


def _key() -> str:
    return f"a2a-cancel-procs-{time.time_ns()}"


def _keyed_adapter(monkeypatch, key: str):
    """A live adapter whose mocked agent never replies by itself; every task runs in session ``key``."""
    adapter, url, seen = _adapter(monkeypatch, reply=None)
    adapter._event_session_key = lambda _event: key  # type: ignore[method-assign]
    return adapter, url, seen


def _process(monkeypatch, key: str, *, notify: bool = True) -> ProcessSession:
    """A running background process of session ``key`` in the real process registry."""
    proc = ProcessSession(id=f"proc_a2a_cancel_{next(_ids):03d}_{time.time_ns()}", command="sleep 1000",
                          session_key=key, notify_on_complete=notify, started_at=time.time())
    monkeypatch.setitem(process_registry._running, proc.id, proc)
    return proc


def _kills(monkeypatch, fail: set[str] | None = None) -> list[tuple[str, str, bool]]:
    """Replace the registry's kill: each call is recorded as (id, source, consume_output); an id in
    ``fail`` raises."""
    calls: list[tuple[str, str, bool]] = []

    def kill_process(_self, session_id, *, source="process.kill", consume_output=True):
        calls.append((session_id, source, consume_output))
        if fail and session_id in fail:
            raise RuntimeError("kill failed")
        return {"status": "killed", "session_id": session_id}

    monkeypatch.setattr(ProcessRegistry, "kill_process", kill_process)
    return calls


def _stops_done() -> None:
    """Wait until every stop the cancels started off their request thread has returned."""
    wait_until(lambda: not any(t.name.startswith("a2a-cancel-") for t in threading.enumerate()),
               what="the cancel's process stops")


def _cancel_async_task(monkeypatch, key: str, start_processes) -> tuple[dict, list]:
    """Send a return-immediately task, call ``start_processes()`` once it is dispatched (its turn's
    processes), cancel it. Returns the CancelTask result and what ``start_processes`` returned."""
    adapter, url, seen = _keyed_adapter(monkeypatch, key)

    def flow():
        task = _send(url, "long job")
        wait_until(lambda: seen, what="the task's turn dispatched")
        started = start_processes()
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        _stops_done()
        return cancelled, started

    return _live(adapter, flow)


def test_cancel_stops_the_task_s_own_processes(monkeypatch, caplog):
    """Both processes its turn started (one notifying, one silent) are stopped through the registry's
    kill, output consumed; one log line names how many."""
    key = _key()
    calls = _kills(monkeypatch)
    caplog.set_level(logging.INFO, logger=_LOGGER)
    cancelled, own = _cancel_async_task(
        monkeypatch, key, lambda: [_process(monkeypatch, key), _process(monkeypatch, key, notify=False)])
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert calls == [(p.id, "a2a.cancel", True) for p in sorted(own, key=lambda p: p.id)]
    assert any("stopped 2 of its 2 background process(es)" in r.getMessage() for r in caplog.records)


def test_cancel_stops_the_task_s_own_process_not_one_already_running(monkeypatch):
    key = _key()
    calls = _kills(monkeypatch)
    old = _process(monkeypatch, key)
    cancelled, own = _cancel_async_task(monkeypatch, key, lambda: _process(monkeypatch, key))
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert [c[0] for c in calls] == [own.id]
    assert old.id not in [c[0] for c in calls]


def test_cancel_stops_the_task_s_own_process_not_one_of_another_session(monkeypatch):
    key = _key()
    calls = _kills(monkeypatch)
    cancelled, (own, other) = _cancel_async_task(
        monkeypatch, key, lambda: (_process(monkeypatch, key), _process(monkeypatch, key + "-other")))
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert [c[0] for c in calls] == [own.id]
    assert other.id not in [c[0] for c in calls]


def test_cancel_of_a_task_waiting_for_its_process_stops_it_and_the_notice_delivers_nothing(monkeypatch):
    """The task's turn ended and it waits for its background process: the cancel stops that process,
    and the notice turn's reply afterwards leaves the task CANCELED with no result."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)

    def flow():
        task = _send(url, "run the long job")
        event = wait_until(lambda: seen and seen[0], what="the task's turn dispatched")
        own = _process(monkeypatch, key)
        _turn(adapter, event, key, INTERIM, reply_to=event.message_id, running=False)
        waiting = task["id"] in adapter._awaiting_bg
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        _stops_done()
        notice = MessageEvent(text="[background process exited]", message_type=MessageType.TEXT,
                              source=event.source, internal=True)
        _turn(adapter, notice, key, "LATE RESULT", reply_to=None, running=False)
        wait_until(lambda: task["id"] not in adapter._async_tasks, what="the task's waiter thread to finish")
        return own, waiting, cancelled, _get_task(url, task["id"])

    own, waiting, cancelled, got = _live(adapter, flow)
    assert waiting
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert [c[0] for c in calls] == [own.id]
    assert got["status"]["state"] == protocol.STATE_CANCELED
    assert "artifacts" not in got and "message" not in got["status"], got


def test_refused_cancel_stops_nothing(monkeypatch):
    """A finished task's process (still running) and an unknown task id: refused, nothing stopped."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)

    def flow():
        task = _send(url, "quick job")
        event = wait_until(lambda: seen and seen[0], what="the task's turn dispatched")
        _process(monkeypatch, key, notify=False)  # silent: the task does not wait for it
        _turn(adapter, event, key, "DONE", reply_to=event.message_id, running=False)
        wait_until(lambda: _get_task(url, task["id"])["status"]["state"] == protocol.STATE_COMPLETED,
                   what="the task completed")
        return _rpc(url, "CancelTask", {"id": task["id"]}), _rpc(url, "CancelTask", {"id": "no-such-task"})

    finished, unknown = _live(adapter, flow)
    assert finished["error"]["code"] == protocol.ERR_TASK_NOT_CANCELABLE, finished
    assert unknown["error"]["code"] == protocol.ERR_TASK_NOT_FOUND, unknown
    assert calls == []


def test_a_failing_stop_does_not_block_the_others_or_the_cancel(monkeypatch, caplog):
    key = _key()
    fail: set[str] = set()
    calls = _kills(monkeypatch, fail)
    caplog.set_level(logging.INFO, logger=_LOGGER)

    def start():
        procs = sorted((_process(monkeypatch, key), _process(monkeypatch, key)), key=lambda p: p.id)
        fail.add(procs[0].id)  # the first one tried
        return procs

    cancelled, (broken, fine) = _cancel_async_task(monkeypatch, key, start)
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert [c[0] for c in calls] == [broken.id, fine.id]
    logged = [r for r in caplog.records if broken.id in r.getMessage()]
    assert logged and logged[0].exc_info is not None
    assert any("stopped 1 of its 2 background process(es)" in r.getMessage() for r in caplog.records)


def test_cancel_of_the_running_blocking_task_stops_its_own_process(monkeypatch):
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    old = _process(monkeypatch, key)
    ctx = f"ctx-cancel-procs-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            blocking = pool.submit(_send, url, "long job", ctx, immediate=False)
            event = wait_until(lambda: seen and seen[0], what="the task's turn dispatched")
            own = _process(monkeypatch, key)
            cancelled = _rpc(url, "CancelTask", {"id": event.message_id})["result"]
            _stops_done()
            return own, cancelled, blocking.result(10)

    own, cancelled, done = _live(adapter, flow)
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert done["status"]["state"] == protocol.STATE_CANCELED, done
    assert [c[0] for c in calls] == [own.id]
    assert old.id not in [c[0] for c in calls]


def test_cancel_of_a_queued_blocking_task_stops_no_process_of_the_running_turn(monkeypatch):
    """Task B waits behind task A's turn on the same context: a process started after B was
    dispatched is A's turn's, and B's cancel leaves it alone."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    ctx = f"ctx-cancel-procs-queued-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            first = pool.submit(_send, url, "task A", ctx, immediate=False)
            wait_until(lambda: len(seen) == 1, what="task A dispatched")
            second = pool.submit(_send, url, "task B", ctx, immediate=False)
            wait_until(lambda: len(seen) == 2, what="task B dispatched")
            a_id, b_id = seen[0].message_id, seen[1].message_id
            try:
                _process(monkeypatch, key)
                cancelled = _rpc(url, "CancelTask", {"id": b_id})["result"]
                b_done = second.result(10)
            finally:
                adapter._resolve_task(a_id, protocol.STATE_COMPLETED, "A ANSWER")
            return cancelled, b_done, first.result(10)

    cancelled, b_done, a_done = _live(adapter, flow)
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert b_done["status"]["state"] == protocol.STATE_CANCELED, b_done
    assert a_done["status"]["state"] == protocol.STATE_COMPLETED, a_done
    assert calls == []


def test_cancel_answers_before_a_slow_stop_returns(monkeypatch, caplog):
    """The stops run off the request thread: CancelTask has answered while the registry's kill of a
    process that ignores SIGTERM is still blocked; the count is logged once it returns."""
    key = _key()
    gate, entered, returned = threading.Event(), threading.Event(), []

    def kill_process(_self, session_id, *, source="process.kill", consume_output=True):
        entered.set()
        gate.wait(10)
        returned.append(session_id)
        return {"status": "killed", "session_id": session_id}

    monkeypatch.setattr(ProcessRegistry, "kill_process", kill_process)
    caplog.set_level(logging.INFO, logger=_LOGGER)
    try:
        adapter, url, seen = _keyed_adapter(monkeypatch, key)

        def flow():
            task = _send(url, "long job")
            wait_until(lambda: seen, what="the task's turn dispatched")
            own = _process(monkeypatch, key)
            cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
            answered_first = not returned
            wait_until(entered.is_set, what="the stop started")
            gate.set()
            _stops_done()
            return own, cancelled, answered_first

        own, cancelled, answered_first = _live(adapter, flow)
    finally:
        gate.set()
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert answered_first
    assert returned == [own.id]
    assert any("stopped 1 of its 1 background process(es)" in r.getMessage() for r in caplog.records)


def test_a_queued_blocking_task_gets_its_set_when_its_turn_runs_and_its_cancel_stops_its_process(monkeypatch):
    """A, B, C on one context: only A (running) has a start-of-task set. Once A ends, B runs and gets
    one (C, still queued, does not); a process started then is B's, and B's cancel stops it."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    ctx = f"ctx-cancel-procs-promoted-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            sends = []
            for n, text in enumerate(("task A", "task B", "task C"), start=1):
                sends.append(pool.submit(_send, url, text, ctx, immediate=False))
                wait_until(lambda n=n: len(seen) == n, what=f"{text} dispatched")
            a_id, b_id, c_id = (e.message_id for e in seen)
            try:
                queued = {t: t in adapter._bg_baseline for t in (a_id, b_id, c_id)}
                adapter._resolve_task(a_id, protocol.STATE_COMPLETED, "A ANSWER")
                a_done = sends[0].result(10)
                promoted = {t: t in adapter._bg_baseline for t in (b_id, c_id)}
                own = _process(monkeypatch, key)
                cancelled = _rpc(url, "CancelTask", {"id": b_id})["result"]
                _stops_done()
            finally:
                for t in (a_id, b_id, c_id):
                    adapter._resolve_task(t, protocol.STATE_COMPLETED, "END")
            return queued, a_done, promoted, own, cancelled, sends[1].result(10)

    queued, a_done, promoted, own, cancelled, b_done = _live(adapter, flow)
    assert list(queued.values()) == [True, False, False]
    assert a_done["status"]["state"] == protocol.STATE_COMPLETED, a_done
    assert list(promoted.values()) == [True, False]
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert b_done["status"]["state"] == protocol.STATE_CANCELED, b_done
    assert [c[0] for c in calls] == [own.id]


def test_a_finished_blocking_task_leaves_no_start_of_task_set(monkeypatch):
    key = _key()
    adapter, url, seen = _keyed_adapter(monkeypatch, key)

    def flow():
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            blocking = pool.submit(_send, url, "job", f"ctx-cancel-procs-done-{time.time_ns()}", immediate=False)
            task_id = wait_until(lambda: seen and seen[0], what="the task's turn dispatched").message_id
            recorded = task_id in adapter._bg_baseline
            adapter._resolve_task(task_id, protocol.STATE_COMPLETED, "DONE")
            return recorded, blocking.result(10), task_id in adapter._bg_baseline

    recorded, done, left = _live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert recorded and not left


def test_a_cancel_from_another_named_peer_is_refused_and_stops_nothing(monkeypatch):
    key = _key()
    calls = _kills(monkeypatch)
    monkeypatch.setenv("A2A_PEER_TOKENS", "alice:tok-alice,bob:tok-bob")
    adapter, url, seen = _keyed_adapter(monkeypatch, key)

    def rpc(token: str, method: str, params: dict) -> dict:
        body = json.dumps({"jsonrpc": "2.0", "id": "1", "method": method, "params": params}).encode()
        req = urllib.request.Request(url, data=body, method="POST", headers={
            "Content-Type": "application/json", "Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())

    def flow():
        msg = protocol.text_message(protocol.ROLE_USER, "long job")
        task = protocol.unwrap_send_message_response(rpc("tok-alice", "SendMessage", {
            "message": msg, "configuration": {"returnImmediately": True}})["result"])
        wait_until(lambda: seen, what="the task's turn dispatched")
        own = _process(monkeypatch, key)
        refused = rpc("tok-bob", "CancelTask", {"id": task["id"]})
        stopped_by_refusal = list(calls)
        cancelled = rpc("tok-alice", "CancelTask", {"id": task["id"]})["result"]
        _stops_done()
        return own, refused, stopped_by_refusal, cancelled

    own, refused, stopped_by_refusal, cancelled = _live(adapter, flow)
    assert refused["error"]["code"] == protocol.ERR_TASK_NOT_FOUND, refused
    assert stopped_by_refusal == []
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert [c[0] for c in calls] == [own.id]


def test_a_kill_thread_that_cannot_start_still_answers_canceled(monkeypatch, caplog):
    key = _key()
    calls = _kills(monkeypatch)
    real = adapter_mod._daemon_thread

    def no_thread(target, name):
        if name.startswith("a2a-cancel-"):
            raise RuntimeError("can't start new thread")
        return real(target, name)

    monkeypatch.setattr(adapter_mod, "_daemon_thread", no_thread)
    caplog.set_level(logging.ERROR, logger=_LOGGER)
    cancelled, _own = _cancel_async_task(monkeypatch, key, lambda: _process(monkeypatch, key))
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert calls == []
    assert any(r.exc_info and "not stopped" in r.getMessage() for r in caplog.records)


def test_a_registry_that_cannot_be_imported_is_logged_not_fatal(monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, "terminal_backends.process_registry", None)  # the import fails
    caplog.set_level(logging.INFO, logger=_LOGGER)
    assert adapter_mod.A2AAdapter._stop_task_processes("task-no-registry", ["proc-1"]) == 0
    assert any(r.exc_info and "proc-1" in r.getMessage() for r in caplog.records)


def test_a_promoted_task_s_start_set_holds_the_previous_turn_s_processes_and_its_cancel_spares_them(monkeypatch):
    """A's turn starts a process that outlives it; B, queued behind A, gets a start-of-task set when it
    runs: that process is in it, so B's cancel stops only B's own process."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    ctx = f"ctx-cancel-procs-inherited-{time.time_ns()}"

    def flow():
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            first = pool.submit(_send, url, "task A", ctx, immediate=False)
            wait_until(lambda: len(seen) == 1, what="task A dispatched")
            a_proc = _process(monkeypatch, key)
            second = pool.submit(_send, url, "task B", ctx, immediate=False)
            wait_until(lambda: len(seen) == 2, what="task B dispatched")
            a_id, b_id = seen[0].message_id, seen[1].message_id
            try:
                adapter._resolve_task(a_id, protocol.STATE_COMPLETED, "A ANSWER")
                first.result(10)
                start_set = set(adapter._bg_baseline.get(b_id, ()))
                b_proc = _process(monkeypatch, key)
                cancelled = _rpc(url, "CancelTask", {"id": b_id})["result"]
                _stops_done()
            finally:
                for t in (a_id, b_id):
                    adapter._resolve_task(t, protocol.STATE_COMPLETED, "END")
            return a_proc, b_proc, start_set, cancelled, second.result(10)

    a_proc, b_proc, start_set, cancelled, b_done = _live(adapter, flow)
    assert a_proc.id in start_set
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert b_done["status"]["state"] == protocol.STATE_CANCELED, b_done
    assert [c[0] for c in calls] == [b_proc.id]


def test_the_process_stops_run_in_the_adapter_s_profile_scope(monkeypatch):
    key = _key()
    scopes: list = []

    def kill_process(_self, session_id, *, source="process.kill", consume_output=True):
        scopes.append(_PROFILE.get(None))
        return {"status": "killed", "session_id": session_id}

    monkeypatch.setattr(ProcessRegistry, "kill_process", kill_process)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    adapter._scope_ctx.run(_PROFILE.set, "profile-b")

    def flow():
        task = _send(url, "long job")
        wait_until(lambda: seen, what="the task's turn dispatched")
        _process(monkeypatch, key)
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        _stops_done()
        return cancelled

    assert _live(adapter, flow)["status"]["state"] == protocol.STATE_CANCELED
    assert scopes == ["profile-b"]


def test_the_process_list_is_taken_under_the_pending_lock_before_the_task_resolves(monkeypatch):
    """Once the task's Future resolves, its context is free for a next turn whose processes must not
    pass as the cancelled task's: the list is taken first, under the pending lock."""
    key = _key()
    calls = _kills(monkeypatch)
    adapter, url, seen = _keyed_adapter(monkeypatch, key)
    order: list = []
    real_list, real_resolve = adapter_mod._session_processes, adapter._resolve_task

    def listing(session_key, **kw):
        order.append(("list", adapter._pending_lock.locked()))
        return real_list(session_key, **kw)

    def resolve(task_id, state, text):
        order.append(("resolve", state))
        return real_resolve(task_id, state, text)

    monkeypatch.setattr(adapter_mod, "_session_processes", listing)
    adapter._resolve_task = resolve  # type: ignore[method-assign]

    def flow():
        task = _send(url, "long job")
        wait_until(lambda: seen, what="the task's turn dispatched")
        own = _process(monkeypatch, key)
        order.clear()
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        _stops_done()
        return own, cancelled, list(order)

    own, cancelled, during = _live(adapter, flow)
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED
    assert during[:2] == [("list", True), ("resolve", protocol.STATE_CANCELED)], during
    assert [c[0] for c in calls] == [own.id]
