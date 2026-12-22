"""A2A push notifications and terminal outcomes, server side: the push is sent off the thread that
writes the caller's reply, so a slow callback never holds that reply; it is still sent once. A
recorded async task keeps its push config across a gateway restart (inline, or created later), so
its resumed turn's outcome is pushed. When CancelTask races the agent's final reply, whichever reaches
the task store first is the outcome the caller, GetTask, the push and the audit line all report. A
reply asking for input (input-required) does not end the task: CancelTask and a later outcome can
still end it, and the orphan sweep leaves it alone."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from hermes_constants import get_hermes_home
from plugins.platforms.a2a import adapter as adapter_mod
from plugins.platforms.a2a import protocol, resume
from tests.plugins import test_a2a_background_wait as bw
from tests.plugins import test_a2a_resume as rs
from tests.plugins.test_a2a_async_cancel import _final
from tests.plugins.test_a2a_async import _adapter, _live, _no_tokens, _rpc
from tests.waiting import wait_until


class _Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.server.pushes.append(json.loads(body.decode()))
        self.server.release.wait(timeout=10)  # a held callback is the slow callback under test
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args):
        return


@pytest.fixture
def hook():
    """A loopback push callback; it answers once ``hook.release`` is set (set by default)."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Hook)
    server.pushes, server.release = [], threading.Event()
    server.release.set()
    server.url = f"http://127.0.0.1:{server.server_port}/hook"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.release.set()
    server.shutdown()
    server.server_close()


def _push_state(push: dict) -> str:
    return push["statusUpdate"]["status"]["state"]


def _blocking_send(url: str, text: str, hook_url: str) -> dict:
    params = {"message": protocol.text_message(protocol.ROLE_USER, text),
              "configuration": {"taskPushNotificationConfig": {"url": hook_url}}}
    return protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])


def test_a_slow_push_callback_does_not_hold_the_blocking_reply(monkeypatch, hook):
    """G1: the callback is held; the blocking caller has its reply before it answers, the push arrives once."""
    hook.release.clear()
    adapter, url, _seen = _adapter(monkeypatch)
    sent = protocol.metrics.push_sent

    def flow():
        task = _blocking_send(url, "quick job", hook.url)
        answered_first = protocol.metrics.push_sent == sent  # the callback has not answered yet
        hook.release.set()
        wait_until(lambda: protocol.metrics.push_sent > sent, what="the push to be delivered")
        return task, answered_first

    task, answered_first = _live(adapter, flow)
    assert task["status"]["state"] == protocol.STATE_COMPLETED
    assert answered_first
    assert [_push_state(p) for p in hook.pushes] == [protocol.STATE_COMPLETED]
    assert protocol.metrics.push_sent == sent + 1


def _async_send(url: str, text: str, hook_url: str = "") -> dict:
    cfg: dict = {"returnImmediately": True}
    if hook_url:
        cfg["taskPushNotificationConfig"] = {"url": hook_url}
    params = {"message": protocol.text_message(protocol.ROLE_USER, text), "configuration": cfg}
    return protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])


def _life_stopped_mid_task(monkeypatch, hook_url: str, *, inline: bool) -> tuple[dict, int]:
    """Gateway life 1: an async task with a push config (inline, or created after the send) is
    running when the gateway stops -> (task, port)."""
    adapter, port, url, seen = rs._gateway(monkeypatch)

    def flow():
        task = _async_send(url, "write the report", hook_url if inline else "")
        wait_until(lambda: seen, what="the task's turn")
        if not inline:
            assert "error" not in _rpc(url, "CreateTaskPushNotificationConfig", {
                "taskId": task["id"], "pushNotificationConfig": {"url": hook_url}})
        adapter.gateway_runner = rs.SimpleNamespace(_draining=True)
        return task

    return bw._live(adapter, flow), port


def _resumed_life(monkeypatch, port: int, task: dict, hook) -> dict:
    """Gateway life 2: the task is resumed and its turn replies -> the terminal task (its push delivered)."""
    adapter, _port, url, seen = rs._gateway(monkeypatch, port)

    def flow():
        wait_until(lambda: seen, what="the resumed turn")
        bw._turn(adapter, seen[0], adapter._task_sessions[task["id"]], "REPORT DONE", reply_to=task["id"], running=False)
        done = bw._wait_terminal(url, task["id"])
        wait_until(lambda: hook.pushes, what="the resumed task's push")
        return done

    return bw._live(adapter, flow)


@pytest.mark.usefixtures("a2a_follower_cleanup")
@pytest.mark.parametrize("inline", [True, False], ids=["inline-config", "config-created-later"])
def test_a_resumed_task_pushes_its_completion(monkeypatch, hook, inline):
    """G2: the push config survives the restart; the resumed task's completion is pushed once."""
    task, port = _life_stopped_mid_task(monkeypatch, hook.url, inline=inline)
    rec = rs._record(task["id"])
    assert rec["push_url"] == hook.url and rec["push_config_id"].startswith("cfg-")
    done = _resumed_life(monkeypatch, port, task, hook)
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert [(p["statusUpdate"]["taskId"], _push_state(p)) for p in hook.pushes] == [(task["id"], protocol.STATE_COMPLETED)]


@pytest.mark.usefixtures("a2a_follower_cleanup")
def test_a_deleted_push_config_leaves_the_record(monkeypatch, hook):
    adapter, _port, url, seen = rs._gateway(monkeypatch)

    def flow():
        task = _async_send(url, "write the report", hook.url)
        wait_until(lambda: seen, what="the task's turn")
        before = rs._record(task["id"])
        assert before["push_url"] == hook.url
        cfg_id = before["push_config_id"]
        assert "error" not in _rpc(url, "DeleteTaskPushNotificationConfig", {"taskId": task["id"], "id": cfg_id})
        rec = rs._record(task["id"])
        adapter.gateway_runner = rs.SimpleNamespace(_draining=True)
        return rec

    rec = bw._live(adapter, flow)
    assert not set(resume._PUSH_FIELDS) & set(rec) and rec["resumes"] == 0


@pytest.mark.usefixtures("a2a_follower_cleanup")
def test_a_record_written_without_push_fields_still_restores(monkeypatch, hook):
    """A record of the previous version (no push fields) is resumed as before; nothing is pushed."""
    task, port = _life_stopped_mid_task(monkeypatch, hook.url, inline=True)
    rec = rs._record(task["id"])
    assert set(resume._PUSH_FIELDS) <= set(rec)  # this version wrote them: strip them as the previous one would
    for key in resume._PUSH_FIELDS:
        rec.pop(key)
    (rs._folder() / f"{task['id']}.json").write_text(json.dumps(rec), encoding="utf-8")
    states, seen = rs._restart(monkeypatch, port)
    assert states[task["id"]][0] == protocol.STATE_WORKING and len(seen) == 1


def _gated(reached: threading.Event, gate: threading.Event, fn):
    def wrapper(*args, **kwargs):
        reached.set()
        assert gate.wait(10), "the test never opened the gate"
        return fn(*args, **kwargs)
    return wrapper


def _race(monkeypatch, hook, cancel_first: bool):
    """A blocking task with a push config; CancelTask and the agent's final reply race, in the order
    forced by a gate -> (caller's task, cancel response, GetTask, task id)."""
    adapter, url, seen = _adapter(monkeypatch, reply=None)
    reached, gate, answers = threading.Event(), threading.Event(), []

    def flow():
        sender = threading.Thread(target=lambda: answers.append(_blocking_send(url, "job", hook.url)))
        sender.start()
        event = wait_until(lambda: seen and seen[0], what="the task's turn")
        task_id, ctx = event.message_id, event.source.chat_id
        cancels: list = []
        if cancel_first:
            # CancelTask has written CANCELED to the store and waits before resolving the caller's
            # Future: the final reply resolves it COMPLETED in between.
            monkeypatch.setattr(adapter._turns, "reset", _gated(reached, gate, adapter._turns.reset))
            canceller = threading.Thread(target=lambda: cancels.append(_rpc(url, "CancelTask", {"id": task_id})))
            canceller.start()
            assert reached.wait(10)
            _final(adapter, ctx, "THE ANSWER", reply_to=task_id)
            sender.join(10)
            gate.set()
            canceller.join(10)
        else:
            # The final reply's outcome is being recorded (held while its files are exported) when
            # CancelTask arrives.
            monkeypatch.setattr(adapter_mod, "_export_results", _gated(reached, gate, adapter_mod._export_results))
            _final(adapter, ctx, "THE ANSWER", reply_to=task_id)
            assert reached.wait(10)
            cancels.append(_rpc(url, "CancelTask", {"id": task_id}))
            gate.set()
            sender.join(10)
        wait_until(lambda: hook.pushes, what="the push")
        return answers[0], cancels[0], _rpc(url, "GetTask", {"id": task_id})["result"], task_id

    return _live(adapter, flow)


def _reply_audit(task_id: str) -> list[str]:
    path = get_hermes_home() / "a2a_audit.jsonl"
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    return [a["state"] for a in lines if a.get("task_id") == task_id and a.get("event") == "reply"]


def test_cancel_stored_before_the_final_reply_wins_everywhere(monkeypatch, hook):
    """G3: CancelTask reached the store first: the caller, GetTask, the push and the audit say CANCELED,
    and the late reply is neither returned nor persisted."""
    answer, cancel, got, task_id = _race(monkeypatch, hook, cancel_first=True)
    assert answer["status"]["state"] == protocol.STATE_CANCELED and "artifacts" not in answer, answer
    assert cancel["result"]["status"]["state"] == protocol.STATE_CANCELED
    assert got["status"]["state"] == protocol.STATE_CANCELED
    assert [_push_state(p) for p in hook.pushes] == [protocol.STATE_CANCELED]
    assert _reply_audit(task_id) == [protocol.STATE_CANCELED]
    assert not [m for m in protocol.load_conversation(answer["contextId"]) if "THE ANSWER" in m.get("text", "")]


def test_final_reply_recorded_before_the_cancel_wins_everywhere(monkeypatch, hook):
    """G3: the final reply's outcome reached the store first: CancelTask is refused as not cancelable;
    the caller, GetTask, the push and the audit say COMPLETED."""
    answer, cancel, got, task_id = _race(monkeypatch, hook, cancel_first=False)
    assert answer["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(answer["artifacts"][0]) == "THE ANSWER"
    assert cancel["error"]["code"] == protocol.ERR_TASK_NOT_CANCELABLE
    assert got["status"]["state"] == protocol.STATE_COMPLETED
    assert [_push_state(p) for p in hook.pushes] == [protocol.STATE_COMPLETED]
    assert _reply_audit(task_id) == [protocol.STATE_COMPLETED]


def test_an_export_that_raises_still_ends_the_task(monkeypatch):
    """The outcome claim is held while the result files are exported: an export that raises must not
    leave the task WORKING for ever (no later ``complete`` could end it)."""
    adapter, url, _seen = _adapter(monkeypatch)

    def boom(*_args, **_kwargs):
        raise RuntimeError("export exploded")

    monkeypatch.setattr(adapter_mod, "_export_results", boom)

    def flow():
        params = {"message": protocol.text_message(protocol.ROLE_USER, "quick job")}
        task = protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])
        return task, _rpc(url, "GetTask", {"id": task["id"]})["result"]

    task, stored = _live(adapter, flow)
    assert task["status"]["state"] == protocol.STATE_COMPLETED
    assert stored["status"]["state"] == protocol.STATE_COMPLETED
    assert "could not be exported" in json.dumps(stored)


def _turn(adapter, url: str, seen: list, text: str, ctx: str = "") -> dict:
    """A blocking SendMessage (on ``ctx``) whose turn replies ``text`` -> the caller's task."""
    answers, count = [], len(seen)
    params = {"message": protocol.text_message(protocol.ROLE_USER, "job", context_id=ctx)}
    sender = threading.Thread(target=lambda: answers.append(
        protocol.unwrap_send_message_response(_rpc(url, "SendMessage", params)["result"])))
    sender.start()
    event = wait_until(lambda: len(seen) > count and seen[count], what="the task's turn")
    _final(adapter, event.source.chat_id, text, reply_to=event.message_id)
    sender.join(10)
    return answers[0]


def _asked(adapter, url: str, seen: list) -> dict:
    asked = _turn(adapter, url, seen, f"{protocol.INPUT_REQUIRED_MARKER} which one?")
    assert asked["status"]["state"] == protocol.STATE_INPUT_REQUIRED, asked
    return asked


def test_a_task_waiting_for_input_can_be_cancelled(monkeypatch):
    """The recorded input-required outcome ends the outcome claim: after the peer's follow-up turn
    (a task of its own on the same context), CancelTask of the waiting task succeeds."""
    adapter, url, seen = _adapter(monkeypatch, reply=None)

    def flow():
        asked = _asked(adapter, url, seen)
        follow_up = _turn(adapter, url, seen, "THE ANSWER", ctx=asked["contextId"])
        cancel = _rpc(url, "CancelTask", {"id": asked["id"]})
        return asked, follow_up, cancel, _rpc(url, "GetTask", {"id": asked["id"]})["result"]

    asked, follow_up, cancel, got = _live(adapter, flow)
    assert follow_up["status"]["state"] == protocol.STATE_COMPLETED and follow_up["contextId"] == asked["contextId"]
    assert cancel.get("result", {}).get("status", {}).get("state") == protocol.STATE_CANCELED, cancel
    assert got["status"]["state"] == protocol.STATE_CANCELED


def test_a_task_waiting_for_input_is_completed_by_a_later_outcome(monkeypatch):
    """A later outcome of the waiting task claims it again and is the one GetTask reports."""
    adapter, url, seen = _adapter(monkeypatch, reply=None)

    def flow():
        asked = _asked(adapter, url, seen)
        recorded = adapter._record_outcome(asked["id"], asked["contextId"], "peer", protocol.STATE_COMPLETED, "THE ANSWER")
        return recorded, _rpc(url, "GetTask", {"id": asked["id"]})["result"]

    recorded, got = _live(adapter, flow)
    assert recorded[:2] == (protocol.STATE_COMPLETED, "THE ANSWER")
    assert got["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(got["artifacts"][0]) == "THE ANSWER"


def test_a_task_waiting_for_input_keeps_its_question_through_the_orphan_sweep(monkeypatch):
    """The agent has replied (with a question): a caller that asks for the task later still reads it."""
    monkeypatch.setattr(adapter_mod, "_orphan_timeout", lambda: -1.0)  # every task no request owns is stale
    adapter, url, seen = _adapter(monkeypatch, reply=None)

    def flow():
        asked = _asked(adapter, url, seen)
        adapter._fail_orphans_once()  # the watchdog's own sweep may have run first: the state says
        return _rpc(url, "GetTask", {"id": asked["id"]})["result"]

    got = _live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_INPUT_REQUIRED
    assert "[task orphaned" not in json.dumps(got) and "which one?" in json.dumps(got)


def test_a_question_reaches_a_stream_opened_after_it_was_asked():
    store = protocol.TaskStore()
    store.create("t1", "c1", "p")
    store.complete("t1", protocol.STATE_INPUT_REQUIRED, "which one?")
    assert store.watch("t1").result(timeout=0) == (protocol.STATE_INPUT_REQUIRED, "which one?")


def test_questions_are_trimmed_with_the_finished_tasks(monkeypatch):
    monkeypatch.setattr(protocol.TaskStore, "_MAX_TERMINAL", 2)
    store = protocol.TaskStore()
    for i in range(4):
        store.create(f"t{i}", "c", "p")
        store.complete(f"t{i}", protocol.STATE_INPUT_REQUIRED, "which one?")
    assert [tid for tid in ("t0", "t1", "t2", "t3") if store.get(tid)] == ["t2", "t3"]
