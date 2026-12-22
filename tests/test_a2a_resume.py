"""Async inbound A2A tasks survive a gateway restart (resume.py): the running task is recorded in
``a2a_inbound/``, the stop leaves it WORKING, and the next start restores it with the same ids and
dispatches one turn (a notice + the original request) whose reply completes it. A task already resumed
once, older than 24 h, or with ``resume_after_restart: false`` is failed as interrupted instead (once).
A restart is simulated by disconnecting the adapter and connecting a new one over the same home."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import json
import logging
import os
import stat
import threading
import time
import urllib.request
from types import SimpleNamespace

import pytest

from gateway.platforms.event import ProcessingOutcome
from gateway.run import GatewayRunner
from gateway.session import SessionStore
from hermes_constants import get_hermes_home
from plugins.platforms.a2a import chain, follower, protocol, resume, tools
from plugins.platforms.a2a.adapter import _INTERRUPTED_TEXT
from tests.plugins import test_a2a_background_wait as bw
from tests.plugins import test_a2a_chain as ch
from tests.plugins.test_a2a_async_client import FakeCtx, _in_home, _start
from tests.plugins.test_a2a_progress import _Subscriber
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


class _Crash(BaseException):
    """The process dies while the resumed turn is being dispatched (not an error the adapter handles)."""


def _gateway(monkeypatch, port: int | None = None, handle=None):
    """A live-able adapter on ``port`` (one gateway life) whose agent never replies by itself."""
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    port = port or bw._free_port()
    monkeypatch.setenv("A2A_PORT", str(port))
    adapter = A2AAdapter(PlatformConfig(enabled=True, extra={"port": port}))
    seen: list = []

    def record(event):
        seen.append(event)
        if handle is not None:
            handle(event)

        async def done():
            return None
        return done()

    adapter.handle_message = record  # type: ignore[method-assign]
    adapter._message_handler = object()
    return adapter, port, f"http://127.0.0.1:{port}/", seen


def _folder():
    return get_hermes_home() / resume.INBOUND_DIR


def _record(task_id: str) -> dict:
    return json.loads((_folder() / f"{task_id}.json").read_text(encoding="utf-8"))


def _edit(task_id: str, **fields) -> None:
    path = _folder() / f"{task_id}.json"
    path.write_text(json.dumps({**_record(task_id), **fields}), encoding="utf-8")


def _first_life(monkeypatch, text: str = "write the report", drain: bool = False, extra=None):
    """Gateway life 1: an async task is admitted and its turn runs when the gateway stops: the gateway
    drains before its adapters disconnect (``drain``: the stop interrupts the turn first). -> (task, port)."""
    adapter, port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, text)
        wait_until(lambda: seen, what="the task's turn")
        if drain:
            adapter.gateway_runner = SimpleNamespace(_draining=True)
            bw._on_loop(adapter, adapter.on_processing_complete(seen[0], ProcessingOutcome.SUCCESS))
            assert bw._get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING
        if extra is not None:
            extra(adapter, url, task)
        adapter.gateway_runner = SimpleNamespace(_draining=True)  # the stop drains, then disconnects
        return task

    return bw._live(adapter, flow), port


def _audit() -> list[dict]:
    path = get_hermes_home() / "a2a_audit.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


def test_running_task_is_resumed_with_its_id_and_completed_once_for_the_caller(monkeypatch, tmp_path):
    """The stop leaves the task WORKING; the next start dispatches the notice + the request into its
    session under the same task id; that turn's reply completes it, and the caller's follower gets
    exactly that one result."""
    ctx_a, home_a = FakeCtx(), tmp_path / "home-a"
    home_a.mkdir()
    fol_a: list = []

    def follow(adapter, url, task):
        rec = _record(task["id"])
        assert stat.S_IMODE((_folder() / f"{task['id']}.json").stat().st_mode) == 0o600
        assert rec["resumes"] == 0 and rec["context_id"] == task["contextId"] and "write the report" in rec["text"]
        monkeypatch.setattr(tools, "_load_config", lambda: {"a2a_agents": {"b": {"url": url}}})  # A's peer B
        fol_a.append(_start(ctx_a, home=home_a))
        _in_home(home_a, lambda: fol_a[0].add(follower.new_record(
            peer="b", rpc_url=url.rstrip("/"), task_id=task["id"], context_id=task["contextId"], tenant="",
            caller={"session_key": "a-session", "origin": None})))
        fol_a[0].tick()

    task, port = _first_life(monkeypatch, drain=True, extra=follow)
    fol_a[0].tick()  # the peer is down: transient, nothing delivered
    assert not ctx_a.calls and _record(task["id"])["resumes"] == 0

    adapter, _port, url, seen = _gateway(monkeypatch, port)

    def flow():
        wait_until(lambda: seen, what="the resumed turn")
        event = seen[0]
        assert resume.task_of(event.message_id) == task["id"] and event.source.chat_id == task["contextId"]
        assert event.text.startswith(resume.NOTICE + "\n\n")
        assert "write the report" in event.text and event.text[len(resume.NOTICE) + 2:] == _record(task["id"])["text"]
        assert _record(task["id"])["resumes"] == 1
        assert bw._get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING
        fol_a[0].tick()
        assert not ctx_a.calls
        bw._turn(adapter, event, adapter._task_sessions[task["id"]], "REPORT DONE", reply_to=task["id"], running=False)
        done = bw._wait_terminal(url, task["id"])
        fol_a[0].tick()
        wait_until(lambda: ctx_a.calls, what="the result delivered to the caller")
        return done

    done = bw._live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(done["artifacts"][0]) == "REPORT DONE"
    assert len(seen) == 1 and len(ctx_a.calls) == 1 and "REPORT DONE" in ctx_a.calls[0]["content"]
    assert "interrupted" not in ctx_a.calls[0]["content"]
    assert not list(_folder().iterdir())  # terminal: the record is gone
    assert [(a["event"], a["state"]) for a in _audit() if a.get("event") == "resume"] == [
        ("resume", protocol.STATE_WORKING)]


def _restart(monkeypatch, port: int, *, crash_on_dispatch: bool = False, runner=None, ready: bool = True):
    """One more gateway life on ``port`` that dispatches nothing itself -> (states of the tasks in the
    store, turns dispatched). ``crash_on_dispatch``: the process dies dispatching a resumed turn;
    ``runner``: the gateway runner it sees while connecting; ``ready`` False: no message handler yet."""
    def crash(_event):
        raise _Crash

    adapter, _port, _url, seen = _gateway(monkeypatch, port, handle=crash if crash_on_dispatch else None)
    adapter.gateway_runner = runner
    if not ready:
        adapter._message_handler = None

    async def run():
        try:
            if crash_on_dispatch:
                with pytest.raises(_Crash):
                    await adapter.connect()
            else:
                assert await adapter.connect() is True
            return {r["task_id"]: (r["state"], r["reply"]) for r in adapter.tasks.list(page_size=100)[0]}
        finally:
            adapter.gateway_runner = SimpleNamespace(_draining=True)  # this life ends with a gateway stop too
            await adapter.disconnect()
    return asyncio.run(run()), seen


def test_second_restart_during_the_resumed_turn_fails_the_task_once(monkeypatch):
    task, port = _first_life(monkeypatch)
    states, seen = _restart(monkeypatch, port)
    assert states[task["id"]][0] == protocol.STATE_WORKING and len(seen) == 1  # resumed, then stopped again
    states, seen = _restart(monkeypatch, port)
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen
    assert not list(_folder().iterdir())
    states, seen = _restart(monkeypatch, port)
    assert states == {} and not seen  # reported once
    assert [a["state"] for a in _audit() if a.get("event") == "resume"] == [protocol.STATE_WORKING, protocol.STATE_FAILED]


def test_resumes_is_written_before_the_turn_is_dispatched(monkeypatch):
    """A crash while the resumed turn is handed over must not resume the task a second time."""
    task, port = _first_life(monkeypatch)
    _restart(monkeypatch, port, crash_on_dispatch=True)
    states, seen = _restart(monkeypatch, port)
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen


def test_task_older_than_a_day_is_failed_not_resumed(monkeypatch):
    task, port = _first_life(monkeypatch)
    _edit(task["id"], created=time.time() - resume.RESUME_WINDOW - 60)
    states, seen = _restart(monkeypatch, port)
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen
    assert not list(_folder().iterdir())


def _resume_setting(monkeypatch, value: bool) -> None:
    cfg = {"plugins": {"entries": {"platforms/a2a": {"resume_after_restart": value}}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)


def test_setting_false_keeps_todays_interrupted_failure(monkeypatch):
    """Nothing is recorded; the stop fails the running task as interrupted, as before."""
    _resume_setting(monkeypatch, False)

    def check(adapter, url, task):
        assert not _folder().exists() or not list(_folder().iterdir())
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        event = SimpleNamespace(message_id=task["id"], _streamed_final_response="",
                                source=SimpleNamespace(chat_id=task["contextId"]))
        bw._on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))
        done = bw._wait_terminal(url, task["id"])
        assert (done["status"]["state"], bw._status_text(done)) == (protocol.STATE_FAILED, _INTERRUPTED_TEXT)

    _first_life(monkeypatch, extra=check)


def test_setting_false_at_start_fails_a_recorded_task(monkeypatch):
    task, port = _first_life(monkeypatch)
    _resume_setting(monkeypatch, False)
    states, seen = _restart(monkeypatch, port)
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen


def test_blocking_task_is_not_recorded_and_fails_at_shutdown(monkeypatch):
    adapter, _port, url, seen = _gateway(monkeypatch)
    answers: list = []

    async def run():
        assert await adapter.connect() is True
        sender = threading.Thread(target=lambda: answers.append(bw._send(url, "blocking job", immediate=False)))
        sender.start()
        try:
            await asyncio.to_thread(wait_until, lambda: seen, what="the blocking turn")
            assert not _folder().exists() or not list(_folder().iterdir())
        finally:
            await adapter.disconnect()
        await asyncio.to_thread(sender.join, 10)

    asyncio.run(run())
    assert answers[0]["status"]["state"] == protocol.STATE_FAILED
    assert bw._status_text(answers[0]) == "[agent shutting down]"


def test_completed_and_cancelled_tasks_leave_no_record(monkeypatch):
    adapter, port, url, seen = _gateway(monkeypatch)

    def flow():
        done_task, cancelled = bw._send(url, "first"), None
        wait_until(lambda: seen, what="the first turn")
        assert (_folder() / f"{done_task['id']}.json").is_file()
        bw._turn(adapter, seen[0], "k1", "FIRST DONE", reply_to=done_task["id"], running=False)
        bw._wait_terminal(url, done_task["id"])
        wait_until(lambda: not (_folder() / f"{done_task['id']}.json").exists(), what="the completed task's record removed")
        cancelled = bw._send(url, "second")
        wait_until(lambda: len(seen) == 2, what="the second turn")
        assert (_folder() / f"{cancelled['id']}.json").is_file()
        assert "error" not in bw._rpc(url, "CancelTask", {"id": cancelled["id"]})
        wait_until(lambda: not (_folder() / f"{cancelled['id']}.json").exists(), what="the cancelled task's record removed")

    bw._live(adapter, flow)
    states, again = _restart(monkeypatch, port)
    assert states == {} and not again


def test_untrusted_records_are_set_aside_and_the_others_still_resume(monkeypatch):
    def plant(adapter, url, task):
        good = _record(task["id"])
        (_folder() / "task-broken.json").write_text("{not json", encoding="utf-8")
        unsafe = {**good, "task_id": "task-unsafe", "context_id": "../other-profile"}
        (_folder() / "task-unsafe.json").write_text(json.dumps(unsafe), encoding="utf-8")
        renamed = {**good, "task_id": "task-elsewhere"}  # its name is not its task id
        (_folder() / "task-renamed.json").write_text(json.dumps(renamed), encoding="utf-8")

    task, port = _first_life(monkeypatch, extra=plant)
    states, seen = _restart(monkeypatch, port)
    assert [resume.task_of(e.message_id) for e in seen] == [task["id"]] and list(states) == [task["id"]]
    assert sorted(p.name for p in _folder().iterdir()) == sorted(
        ["task-broken.json.bad", "task-unsafe.json.bad", "task-renamed.json.bad", f"{task['id']}.json"])


def test_a_context_with_another_live_task_is_not_hijacked(monkeypatch):
    """Two records on one context: the first restored owns it; the other is set aside, not dispatched."""
    def twin(adapter, url, task):
        rec = _record(task["id"])
        twin_id = "task-twin"
        (_folder() / f"{twin_id}.json").write_text(json.dumps({**rec, "task_id": twin_id}), encoding="utf-8")

    task, port = _first_life(monkeypatch, extra=twin)
    states, seen = _restart(monkeypatch, port)
    assert len(seen) == 1 and len(states) == 1
    assert [p.name.endswith(".bad") for p in sorted(_folder().iterdir())].count(True) == 1
    assert all(e.source.chat_id == task["contextId"] for e in seen)


def test_chain_calls_of_a_resumed_task_are_kept_and_delivered_others_retired(monkeypatch, peer):
    """B serves A's async task and waits on C; B restarts. The call record of the resumed task is kept,
    C's result is injected into it and its reply completes the task; a call whose inbound task is not
    restored is retired (CancelTask at its peer)."""
    adapter, url, seen, ctx, cancels = ch._harness(monkeypatch, {"peer": peer})
    port = adapter.port

    def flow():
        task = ch._send(url)
        event, key = ch._dispatched(adapter, seen)
        assert "accepted" in ch._b_call(event, key)
        bw._turn(adapter, event, key, "asked C; waiting", reply_to=event.message_id, running=True)
        adapter.gateway_runner._draining = True  # the stop drains, then disconnects
        return task, key

    task, key = bw._live(adapter, flow)
    lost = follower.new_record(peer="peer", rpc_url=peer.url, task_id="task-gone-call", context_id="c9", tenant="",
                               caller={"session_key": "s", "origin": None, "hop": 1,
                                       "inbound": {"task_id": "task-gone", "context_id": "x", "session_key": "s"}})
    follower.ResultFollower(get_hermes_home(), contextvars.copy_context(), ctx)._write(lost)

    adapter2, _port, url2, seen2 = _gateway(monkeypatch, port)
    adapter2.gateway_runner = ch.Runner()

    def resumed():
        event, key2 = ch._dispatched(adapter2, seen2)
        assert key2 == key and resume.task_of(event.message_id) == task["id"]
        wait_until(lambda: cancels, what="CancelTask of the call whose task was not restored")
        assert [r["task_id"] for r in follower.list_records()] == [peer.task_id]
        # The follower loads its records in its own thread: the resumed task waits on the call once it has.
        wait_until(lambda: chain.outstanding(adapter2, task["id"]), what="the follower to load the kept call")
        bw._turn(adapter2, event, key, "still waiting on C", reply_to=event.message_id, running=True)
        assert bw._get_task(url2, task["id"])["status"]["state"] == protocol.STATE_WORKING
        ch._finish(peer, "C SAYS 42")
        adapter2._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected into the resumed task's session")
        assert ctx.calls[0]["session_key"] == key and "C SAYS 42" in ctx.calls[0]["content"]
        ch._injected_turn(adapter2, event, key, ctx, 1, "FINAL: C said 42")
        return bw._wait_terminal(url2, task["id"])

    done = bw._live(adapter2, resumed)
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(done["artifacts"][0]) == "FINAL: C said 42"
    assert cancels == [("CancelTask", "task-gone-call")] and len(ctx.calls) == 1


def test_write_is_atomic_and_private(monkeypatch):
    fake = SimpleNamespace(_scope_ctx=contextvars.copy_context())
    path = _folder() / "task-0123456789abcdef.json"
    resume._write(fake, path, {"a": 1})
    assert stat.S_IMODE(path.stat().st_mode) == 0o600 and json.loads(path.read_text(encoding="utf-8")) == {"a": 1}

    def broken(obj, fh):
        fh.write('{"half": ')
        raise OSError("disk full")

    monkeypatch.setattr(resume.json, "dump", broken)
    with pytest.raises(OSError):
        resume._write(fake, path, {"a": 2})
    assert sorted(p.name for p in _folder().iterdir()) == [path.name]
    assert json.loads(path.read_text(encoding="utf-8")) == {"a": 1}


def test_cleanup_removes_records_older_than_seven_days(monkeypatch):
    folder = _folder()
    folder.mkdir(parents=True)
    old = time.time() - resume.MAX_AGE_SECONDS - 60
    for name in ("task-old.json", "task-old2.json.bad", "task-new.json"):
        (folder / name).write_text("{}", encoding="utf-8")
    for name in ("task-old.json", "task-old2.json.bad"):
        os.utime(folder / name, (old, old))
    follower.cleanup_files()
    assert [p.name for p in folder.iterdir()] == ["task-new.json"]


def _states(adapter) -> dict:
    return {r["task_id"]: (r["state"], r["reply"]) for r in adapter.tasks.list(page_size=100)[0]}


def test_a_task_cancelled_after_the_stop_suspended_it_is_never_resumed(monkeypatch):
    """The drain suspends the task; the HTTP server still answers until the adapters disconnect and
    the caller cancels it: CANCELED for good, no record, nothing restored or run after the restart."""
    def cancel(adapter, url, task):
        done = bw._rpc(url, "CancelTask", {"id": task["id"]})["result"]
        assert done["status"]["state"] == protocol.STATE_CANCELED
        assert not (_folder() / f"{task['id']}.json").exists()

    _task, port = _first_life(monkeypatch, drain=True, extra=cancel)
    states, seen = _restart(monkeypatch, port)
    assert states == {} and not seen


def test_suspended_is_never_shown_to_a_caller_or_audited_as_a_state(monkeypatch):
    """A live SubscribeToTask stream ends without a terminal event when the stop suspends its task;
    GetTask still says WORKING and the audit log never records ``suspended`` as a task state."""
    adapter, _port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        sub = _Subscriber(url, task["id"])
        wait_until(lambda: adapter.tasks._watchers.get(task["id"]), what="the stream to watch the task")
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        bw._on_loop(adapter, adapter.on_processing_complete(seen[0], ProcessingOutcome.SUCCESS))
        assert sub.closed.wait(10)
        return sub.events, bw._get_task(url, task["id"])

    events, got = bw._live(adapter, flow)
    assert resume.SUSPENDED not in json.dumps(events)
    assert got["status"]["state"] == protocol.STATE_WORKING
    assert all(a.get("state") != resume.SUSPENDED for a in _audit())


def test_a_chained_result_arriving_while_suspended_waits_for_the_resumed_task(monkeypatch, peer):
    """The stop suspends B's task while its call to C is out; C's result arrives before B's adapter
    disconnects: it is kept (not retired, C not cancelled) and injected into the resumed task."""
    adapter, url, seen, ctx, cancels = ch._harness(monkeypatch, {"peer": peer})
    port = adapter.port

    def flow():
        task = ch._send(url)
        event, key = ch._dispatched(adapter, seen)
        assert "accepted" in ch._b_call(event, key)
        adapter.gateway_runner._draining = True
        bw._on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))  # interrupted
        wait_until(lambda: adapter._suspended.get(task["contextId"]) == task["id"], what="the task suspended")
        ch._finish(peer, "C SAYS 42")
        adapter._follower.tick()
        assert [r["task_id"] for r in follower.list_records()] == [peer.task_id]
        return task, key

    task, key = bw._live(adapter, flow)
    assert not ctx.calls and not cancels
    adapter2, _port, url2, seen2 = _gateway(monkeypatch, port)
    adapter2.gateway_runner = ch.Runner()

    def resumed():
        event, _key = ch._dispatched(adapter2, seen2)
        assert resume.task_of(event.message_id) == task["id"]
        wait_until(lambda: chain.outstanding(adapter2, task["id"]), what="the follower to load the kept call")
        bw._turn(adapter2, event, key, "still waiting on C", reply_to=event.message_id, running=True)
        adapter2._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected into the resumed task's session")
        ch._injected_turn(adapter2, event, key, ctx, 1, "FINAL: C said 42")
        return bw._wait_terminal(url2, task["id"])

    done = bw._live(adapter2, resumed)
    assert done["status"]["state"] == protocol.STATE_COMPLETED and not cancels


def test_a_disconnect_without_a_gateway_stop_fails_the_task_and_keeps_no_record(monkeypatch):
    """A platform reconcile tears the adapter down while the task's turn may still run: the task fails
    as before the resume feature, and the next adapter resumes nothing."""
    adapter, port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        return task

    task = bw._live(adapter, flow)  # no gateway stop: the adapter alone disconnects
    wait_until(lambda: _states(adapter)[task["id"]][0] == protocol.STATE_FAILED, what="the task failed")
    assert _states(adapter)[task["id"]] == (protocol.STATE_FAILED, "[agent shutting down]")
    wait_until(lambda: not (_folder() / f"{task['id']}.json").exists(), what="its record removed")
    states, again = _restart(monkeypatch, port)
    assert states == {} and not again


def test_a_task_whose_session_runs_a_turn_at_the_start_is_failed_not_dispatched(monkeypatch):
    task, port = _first_life(monkeypatch)
    states, seen = _restart(monkeypatch, port, runner=SimpleNamespace(_is_session_running=lambda key: True))
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen
    assert [(a["state"], "runs another turn" in a.get("text", json.dumps(a))) for a in _audit()
            if a.get("event") == "resume"] == [(protocol.STATE_FAILED, True)]
    assert not list(_folder().iterdir())


def test_a_failed_turn_while_draining_fails_the_task(monkeypatch):
    """Only an interrupted turn is suspended: a FAILURE outcome fails the task as outside a drain."""
    adapter, port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        bw._on_loop(adapter, adapter.on_processing_complete(seen[0], ProcessingOutcome.FAILURE))
        return task, bw._wait_terminal(url, task["id"])

    task, done = bw._live(adapter, flow)
    assert (done["status"]["state"], bw._status_text(done)) == (protocol.STATE_FAILED, "[agent processing failed]")
    assert not (_folder() / f"{task['id']}.json").exists()
    assert _restart(monkeypatch, port) == ({}, [])


def test_a_gateway_not_ready_at_the_start_fails_the_task_as_interrupted(monkeypatch):
    task, port = _first_life(monkeypatch)
    states, seen = _restart(monkeypatch, port, ready=False)
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen
    assert [a["state"] for a in _audit() if a.get("event") == "resume"] == [protocol.STATE_FAILED]


def test_the_resumed_turn_clears_the_gateway_auto_resume_of_its_session(monkeypatch):
    """The gateway's own restart auto-resume (an empty turn, queued after the adapters connect) must
    not run the session a second time: restore clears its resume-pending flag before dispatching."""
    cleared: list = []
    task, port = _first_life(monkeypatch)
    runner = SimpleNamespace(session_store=SimpleNamespace(clear_resume_pending=cleared.append))
    states, seen = _restart(monkeypatch, port, runner=runner)
    assert len(seen) == 1 and states[task["id"]][0] == protocol.STATE_WORKING
    assert len(cleared) == 1 and cleared[0] and task["contextId"] in cleared[0]


def test_a_dispatch_failure_leaves_no_record(monkeypatch):
    def boom(_event):
        raise RuntimeError("loop gone")

    adapter, _port, url, _seen = _gateway(monkeypatch, handle=boom)
    task = bw._live(adapter, lambda: bw._send(url, "write the report"))
    assert task["status"]["state"] == protocol.STATE_FAILED
    assert not _folder().exists() or not list(_folder().iterdir())


def test_symlinked_records_and_folder_are_neither_read_nor_cleaned(monkeypatch, tmp_path):
    task, port = _first_life(monkeypatch)
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / f"{task['id']}.json"
    (_folder() / f"{task['id']}.json").replace(target)
    (_folder() / target.name).symlink_to(target)
    old = time.time() - resume.MAX_AGE_SECONDS - 60
    os.utime(target, (old, old))
    assert _restart(monkeypatch, port) == ({}, [])
    follower.cleanup_files()
    assert target.exists() and (_folder() / target.name).is_symlink()
    (_folder() / target.name).unlink()
    _folder().rmdir()
    _folder().symlink_to(outside)  # the folder itself is a symlink
    assert _restart(monkeypatch, port) == ({}, [])
    follower.cleanup_files()
    assert target.exists() and json.loads(target.read_text(encoding="utf-8"))["task_id"] == task["id"]


def test_a_restored_task_stays_its_owners(monkeypatch):
    """With named peers, a restored task keeps its owner: another peer cannot see or cancel it."""
    monkeypatch.setenv("A2A_PEER_TOKENS", "alice:tok-alice,bob:tok-bob")

    def rpc(url: str, token: str, method: str, params: dict) -> dict:
        body = json.dumps({"jsonrpc": "2.0", "id": "1", "method": method, "params": params}).encode()
        req = urllib.request.Request(url, data=body, method="POST", headers={
            "Content-Type": "application/json", "Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())

    adapter, port, url, seen = _gateway(monkeypatch)

    def first():
        task = protocol.unwrap_send_message_response(rpc(url, "tok-alice", "SendMessage", {
            "message": protocol.text_message(protocol.ROLE_USER, "long job"),
            "configuration": {"returnImmediately": True}})["result"])
        wait_until(lambda: seen, what="the task's turn")
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        return task

    task = bw._live(adapter, first)
    adapter2, _port, url2, seen2 = _gateway(monkeypatch, port)

    def second():
        wait_until(lambda: seen2, what="the resumed turn")
        return ([rpc(url2, "tok-bob", m, {"id": task["id"]}).get("error", {}).get("code") for m in ("GetTask", "CancelTask")],
                rpc(url2, "tok-alice", "GetTask", {"id": task["id"]})["result"]["status"]["state"])

    refused, own = bw._live(adapter2, second)
    assert refused == [protocol.ERR_TASK_NOT_FOUND] * 2 and own == protocol.STATE_WORKING


def _waiter_done(task_id: str) -> None:
    wait_until(lambda: not any(t.name == f"a2a-async-{task_id[:8]}" for t in threading.enumerate()),
               what="the task's waiter thread to finish")


def _suspended_in(adapter, task: dict) -> None:
    wait_until(lambda: adapter._suspended.get(task["contextId"]) == task["id"], what="the task suspended")


def test_the_orphan_sweep_leaves_a_suspended_task_to_the_next_start(monkeypatch):
    """Between the drain and the disconnect the watchdog still sweeps: a suspended task, older than the
    orphan timeout, stays WORKING with its record, and the next start resumes it."""
    def sweep(adapter, url, task):
        _suspended_in(adapter, task)
        adapter.tasks._tasks[task["id"]]["created_at"] -= 2 * 86400  # past any orphan timeout
        adapter._fail_orphans_once()
        assert bw._get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING
        assert (_folder() / f"{task['id']}.json").is_file()

    task, port = _first_life(monkeypatch, drain=True, extra=sweep)
    states, seen = _restart(monkeypatch, port)
    assert states[task["id"]][0] == protocol.STATE_WORKING
    assert [resume.task_of(e.message_id) for e in seen] == [task["id"]]


def _completed_with_a_stuck_record(monkeypatch, *, mark_fails: bool) -> tuple[dict, int]:
    """Gateway life 1: the task completes while its record cannot be removed (``mark_fails``: nor
    rewritten) -> (the completed task, port)."""
    monkeypatch.setattr(resume, "_not_resumable", set())
    adapter, port, url, seen = _gateway(monkeypatch)
    real_unlink = resume.Path.unlink

    def unlink(path, missing_ok=False):
        if path.parent.name == resume.INBOUND_DIR and path.suffix == ".json":
            raise PermissionError("read-only folder")
        return real_unlink(path, missing_ok=missing_ok)

    def no_rewrite(_path, _task_id):
        raise PermissionError("read-only file")

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        with pytest.MonkeyPatch.context() as stuck:
            stuck.setattr(resume.Path, "unlink", unlink)
            if mark_fails:
                stuck.setattr(resume, "_mark_done", no_rewrite)
            bw._turn(adapter, seen[0], "k1", "REPORT DONE", reply_to=task["id"], running=False)
            done = bw._wait_terminal(url, task["id"])
            _waiter_done(task["id"])
        assert done["status"]["state"] == protocol.STATE_COMPLETED
        assert (_folder() / f"{task['id']}.json").is_file()
        return task

    return bw._live(adapter, flow), port


@pytest.mark.parametrize("mark_fails", [False, True], ids=["marked-done", "remembered-in-memory"])
def test_a_completed_task_whose_record_cannot_be_removed_is_not_run_again(monkeypatch, caplog, mark_fails):
    caplog.set_level(logging.WARNING, logger=resume.__name__)
    task, port = _completed_with_a_stuck_record(monkeypatch, mark_fails=mark_fails)
    assert _record(task["id"]).get("done") is (None if mark_fails else True)
    assert any(r.exc_info and task["id"] in r.getMessage() for r in caplog.records)
    states, seen = _restart(monkeypatch, port)
    assert states == {} and not seen  # nothing dispatched, no failure delivered: it had its outcome
    assert not list(_folder().iterdir())
    assert not [a for a in _audit() if a.get("event") == "resume"]


_NOT_RESUMED = {"already resumed once": "already resumed once", "older than 24 h": "older than 24 h",
                "disabled": "resume disabled", "not ready": "gateway not ready", "busy": "runs another turn"}


@pytest.mark.parametrize("why", list(_NOT_RESUMED))
def test_a_task_failed_at_the_start_clears_the_gateway_auto_resume_unless_a_turn_runs_there(monkeypatch, why):
    """The gateway's own auto-resume must not run the work of a task the caller was told did not
    complete; a session running a turn keeps its flag."""
    task, port = _first_life(monkeypatch)
    if why == "already resumed once":
        _edit(task["id"], resumes=1)
    elif why == "older than 24 h":
        _edit(task["id"], created=time.time() - resume.RESUME_WINDOW - 60)
    elif why == "disabled":
        _resume_setting(monkeypatch, False)
    cleared: list = []
    runner = SimpleNamespace(session_store=SimpleNamespace(clear_resume_pending=cleared.append),
                             _is_session_running=lambda key: why == "busy")
    states, seen = _restart(monkeypatch, port, runner=runner, ready=why != "not ready")
    assert states == {task["id"]: (protocol.STATE_FAILED, _INTERRUPTED_TEXT)} and not seen
    assert _NOT_RESUMED[why] in json.dumps([a for a in _audit() if a.get("event") == "resume"])
    if why == "busy":
        assert cleared == []
    else:
        assert len(cleared) == 1 and task["contextId"] in cleared[0]


def test_a_failing_terminal_hook_still_ends_the_task_and_resolves_its_watchers(caplog):
    store = protocol.TaskStore()
    store.create("task-hook", "ctx-hook", "peer")
    watcher = store.watch("task-hook")

    def broken(_task_id):
        raise RuntimeError("hook failed")

    store.on_terminal = broken
    caplog.set_level(logging.ERROR, logger=protocol.__name__)
    out = store.complete("task-hook", protocol.STATE_COMPLETED, "DONE")
    assert out is not None and out["state"] == protocol.STATE_COMPLETED
    assert watcher.result(timeout=0) == (protocol.STATE_COMPLETED, "DONE")
    assert store.get("task-hook")["state"] == protocol.STATE_COMPLETED
    assert any(r.exc_info and "task-hook" in r.getMessage() for r in caplog.records)


def test_a_task_cancelled_before_its_waiter_suspends_it_is_not_kept_suspended(monkeypatch):
    """The stop resolves the task's Future; a CancelTask lands before its waiter thread records the
    suspension: nothing is suspended and its chained calls are retired at once."""
    adapter, _port, url, seen = _gateway(monkeypatch)
    ids: list = []
    answers: list = []
    ended: list = []
    real_await, real_ended = adapter._await_future, chain.task_ended

    def await_then_cancel(*args):
        got = real_await(*args)
        if got[0] == resume.SUSPENDED:  # the Future resolved; the waiter has not recorded anything yet
            answers.append(bw._rpc(url, "CancelTask", {"id": ids[0]}))
        return got

    def task_ended(adapter_, task_id):
        ended.append(task_id)
        return real_ended(adapter_, task_id)

    adapter._await_future = await_then_cancel  # type: ignore[method-assign]
    monkeypatch.setattr(chain, "task_ended", task_ended)

    def flow():
        task = bw._send(url, "write the report")
        ids.append(task["id"])
        wait_until(lambda: seen, what="the task's turn")
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        bw._on_loop(adapter, adapter.on_processing_complete(seen[0], ProcessingOutcome.SUCCESS))
        _waiter_done(task["id"])
        return task, dict(adapter._suspended)

    task, suspended = bw._live(adapter, flow)
    assert answers[0]["result"]["status"]["state"] == protocol.STATE_CANCELED
    assert suspended == {} and task["id"] in ended


def test_a_task_suspended_by_a_stop_that_was_abandoned_is_failed_as_interrupted(monkeypatch):
    """Restart-when-idle gives up (the runner stops draining): a task it suspended waits a while, then
    the watchdog fails it as interrupted and drops its record; no later start resumes it."""
    adapter, port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        adapter.gateway_runner = SimpleNamespace(_draining=True)
        bw._on_loop(adapter, adapter.on_processing_complete(seen[0], ProcessingOutcome.SUCCESS))
        _suspended_in(adapter, task)
        adapter.gateway_runner._draining = False  # the restart was abandoned
        adapter._fail_orphans_once()
        recent = bw._get_task(url, task["id"])["status"]["state"]
        adapter._suspended_at[task["id"]] = time.time() - resume.ABANDONED_AFTER - 1
        adapter._fail_orphans_once()
        return task, recent, bw._get_task(url, task["id"]), dict(adapter._suspended)

    task, recent, done, suspended = bw._live(adapter, flow)
    assert recent == protocol.STATE_WORKING
    assert (done["status"]["state"], bw._status_text(done)) == (protocol.STATE_FAILED, _INTERRUPTED_TEXT)
    assert suspended == {} and not (_folder() / f"{task['id']}.json").exists()
    assert _restart(monkeypatch, port) == ({}, [])


def test_the_private_gateway_names_resume_relies_on_still_exist():
    """Fails loudly when core renames what ``resume._session_busy`` and ``_clear_gateway_resume`` reach
    through ``getattr`` (a rename would silently disable the check)."""
    assert callable(getattr(GatewayRunner, "_is_session_running", None))
    assert "self.session_store = SessionStore(" in inspect.getsource(GatewayRunner._init_session_store)
    assert callable(getattr(SessionStore, "clear_resume_pending", None))


def test_a_turn_the_gateway_parked_at_startup_does_not_fail_the_task(monkeypatch):
    """While its startup restore runs, the gateway queues an inbound message: its processing ends at
    once with no reply and the same event is replayed later. Only the replayed turn's end counts."""
    adapter, _port, url, seen = _gateway(monkeypatch)

    def flow():
        task = bw._send(url, "write the report")
        wait_until(lambda: seen, what="the task's turn")
        event = seen[0]
        adapter.gateway_runner = SimpleNamespace(_startup_restore_queue=[event], _draining=False)
        bw._on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))
        parked = bw._get_task(url, task["id"])["status"]["state"]
        adapter.gateway_runner._startup_restore_queue.clear()
        event._hermes_startup_restore_replay = True  # as _drain_startup_restore_queue marks it
        bw._on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))
        # The task's waiter thread stores the end of the turn, a moment after the hook returned.
        wait_until(lambda: bw._get_task(url, task["id"])["status"]["state"] != protocol.STATE_WORKING, what="the task's end")
        return parked, bw._get_task(url, task["id"])["status"]["state"]

    assert bw._live(adapter, flow) == (protocol.STATE_WORKING, protocol.STATE_FAILED)


def test_the_gateway_startup_queue_names_still_exist():
    """``resume.parked_at_startup`` reads these through ``getattr``; a rename would fail every task
    resumed or received while the gateway starts."""
    from gateway import run_startup
    source = inspect.getsource(run_startup)
    assert "self._startup_restore_queue" in source and "event._hermes_startup_restore_replay = True" in source


def test_the_resumed_turn_has_its_own_message_id_and_its_reply_completes_the_task(monkeypatch):
    """The gateway admits a message id once: the resumed turn must not reuse the task's id (its first
    turn's), and its reply, anchored to the new id, is still the task's."""
    task, port = _first_life(monkeypatch)
    adapter, _port, url, seen = _gateway(monkeypatch, port)

    def flow():
        wait_until(lambda: seen, what="the resumed turn")
        event = seen[0]
        assert event.message_id != task["id"] and resume.task_of(event.message_id) == task["id"]
        bw._on_loop(adapter, adapter.send(task["contextId"], "the report", reply_to=event.message_id,
                                          metadata={"notify": True}))
        bw._on_loop(adapter, adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS))
        done = bw._get_task(url, task["id"])
        return done["status"]["state"], "the report" in json.dumps(done)

    assert bw._live(adapter, flow) == (protocol.STATE_COMPLETED, True)
    assert resume.task_of("task-1") == "task-1" and resume.task_of(None) is None
    assert resume.task_of("task-1.resumex") == "task-1.resumex"
