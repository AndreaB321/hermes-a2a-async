"""An async call whose task the peer took on but this side cannot follow: the reply's ``status`` is not an
object, or the pending record cannot be written. The tool raises nothing, sends the task CancelTask,
says no result will arrive, and writes exactly one outcome audit line per peer."""

from __future__ import annotations

import errno
import json

import pytest

from plugins.platforms.a2a import follower, tools
from tests.plugins.test_a2a_async_client import FakeCtx, _home, _start
from tests.plugins.test_a2a_orchestrate_async import GroupPeer, _as_caller, _config, _orch
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


@pytest.fixture
def peers():
    made: list[GroupPeer] = []

    def make(*names: str) -> list[GroupPeer]:
        made.extend(GroupPeer(name) for name in names)
        return made[-len(names):]
    yield make
    for p in made:
        p.close()


def _malformed(monkeypatch, peer: GroupPeer, *, keep_id: bool = True) -> None:
    """The SendMessage replies of ``peer`` carry ``"status": "working"`` (a string, not an object)."""
    post = tools._http_post_json

    def fake(url, body, headers, timeout):
        resp = post(url, body, headers, timeout)
        if body["method"] == "SendMessage" and url.rstrip("/") == peer.url.rstrip("/"):
            task = resp["result"]["task"]
            task["status"] = "working"
            if not keep_id:
                del task["id"]
        return resp
    monkeypatch.setattr(tools, "_http_post_json", fake)


def _outcomes(peer: str) -> list[dict]:
    lines = (_home() / "a2a_audit.jsonl").read_text(encoding="utf-8").splitlines()
    return [r for r in map(json.loads, lines) if r["peer"] == peer and r.get("event") == "outcome"]


def _pending_records() -> list:
    pending = _home() / "a2a_pending"
    return sorted(pending.glob("*.json")) if pending.exists() else []


def _call(agent: str, **args) -> str:
    return _as_caller(tools.a2a_call, {"agent": agent, "message": "go", "wait": False, **args})


def test_unreadable_status_is_cancelled_and_reported(monkeypatch, peers):
    (a,) = peers("a")
    _config(monkeypatch, [a])
    _start(FakeCtx())
    _malformed(monkeypatch, a)
    out = _call("a")
    assert out.startswith("Error: peer 'a' took on task task-a, but its task status is not an object")
    assert "not accepted in a followable way" in out and "CancelTask" in out and "no result will arrive" in out
    wait_until(lambda: a.cancels == ["task-a"], what="CancelTask of the unreadable task")
    assert not _pending_records()
    (line,) = _outcomes("a")
    assert line["state"] == "error" and line["task_id"] == "task-a"


def test_unreadable_status_without_a_task_id_sends_no_cancel(monkeypatch, peers):
    (a,) = peers("a")
    _config(monkeypatch, [a])
    _start(FakeCtx())
    _malformed(monkeypatch, a, keep_id=False)
    out = _call("a")
    assert out.startswith("Error: peer 'a' returned a reply whose task status is not an object")
    assert "no result will arrive" in out
    assert not _pending_records() and not a.cancels
    assert [r["state"] for r in _outcomes("a")] == ["error"]


def test_unreadable_status_with_files_is_cancelled_too(monkeypatch, peers, tmp_path):
    (a,) = peers("a")
    _config(monkeypatch, [a])
    _start(FakeCtx())
    _malformed(monkeypatch, a)
    src = tmp_path / "a.txt"
    src.write_text("x")
    out = _call("a", files=[str(src)])
    assert "not accepted in a followable way" in out
    wait_until(lambda: a.cancels == ["task-a"], what="CancelTask of the unreadable task")
    assert len(_outcomes("a")) == 1


def test_record_write_failure_is_cancelled_and_reported(monkeypatch, peers):
    (a,) = peers("a")
    _config(monkeypatch, [a])
    _start(FakeCtx())

    def disk_full(path, rec):
        raise OSError(errno.ENOSPC, "No space left on device", str(path))
    monkeypatch.setattr(follower, "_write_json", disk_full)
    out = _call("a")
    assert out.startswith("Error: peer 'a' took on task task-a, but its pending record could not be written")
    assert "No space left on device" in out and "CancelTask" in out and "no result will arrive" in out
    wait_until(lambda: a.cancels == ["task-a"], what="CancelTask of the task with no record")
    (line,) = _outcomes("a")
    assert line["state"] == "refused" and line["task_id"] == "task-a"
    assert line["summary"] == tools.RECORD_NOT_WRITTEN


def test_fanout_member_with_unreadable_status_is_cancelled(monkeypatch, peers):
    a, b = peers("a", "b")
    _config(monkeypatch, [a, b])
    _start(FakeCtx())
    _malformed(monkeypatch, a)
    out = _orch({"mode": "all", "wait": False})
    assert f"a: not sent: {tools.UNREADABLE_STATUS}; task task-a was sent CancelTask" in out
    assert "b: task task-b accepted" in out
    wait_until(lambda: a.cancels == ["task-a"], what="CancelTask of the unreadable member's task")
    assert not b.cancels
    assert [r["state"] for r in _outcomes("a")] == ["error"]
    assert len(_outcomes("b")) == 1
