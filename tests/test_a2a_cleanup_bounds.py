"""The periodic A2A clean-up (``follower.cleanup_files``) bounds the stores that only ever grew: the
audit log is rotated past ``AUDIT_MAX_BYTES``, an idle conversation log keeps only its owner line
(or goes, without one) unless its context still has work, and set-aside records and leftovers of
interrupted writes go after a while."""

from __future__ import annotations

import json
import logging
import os
import threading
import time

import pytest

from hermes_constants import get_hermes_home
from plugins.platforms.a2a import follower, protocol, resume, security
from plugins.platforms.a2a.adapter import _live_adapters
from tests.plugins.test_a2a_peer_ownership import _ALICE, _BOB, _named_peers, _rpc, _serve
from tests.plugins.test_a2a_plugin import _make_live_adapter, _send_body

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

DAY = 86400.0


def _age(path, days: float) -> None:
    then = time.time() - days * DAY
    os.utime(path, (then, then))


def _log(context_id: str):
    return get_hermes_home() / "a2a_conversations" / f"{context_id}.jsonl"


def _audit_line(n: int) -> str:
    return json.dumps({"ts": n, "direction": "inbound", "peer": "p", "task_id": str(n), "summary": "x" * 200}) + "\n"


# ── audit log rotation ──────────────────────────────────────────────────────

def test_audit_log_over_the_limit_moves_to_dot_one_and_the_next_line_starts_a_new_file():
    home = get_hermes_home()
    home.mkdir(parents=True, exist_ok=True)
    audit, rotated = home / security.AUDIT_FILE, home / (security.AUDIT_FILE + ".1")
    rotated.write_text("older rotation\n", encoding="utf-8")
    lines = [_audit_line(n) for n in range(follower.AUDIT_MAX_BYTES // len(_audit_line(0)) + 1)]
    audit.write_text("".join(lines), encoding="utf-8")
    assert audit.stat().st_size > follower.AUDIT_MAX_BYTES
    late = audit.open("a", encoding="utf-8")  # a writer that opened the file before the rename

    assert follower.cleanup_files() == 1
    late.write(_audit_line(-1))
    late.close()
    security.audit("inbound", "peer-x", "task-new", "after rotation")

    assert rotated.read_text(encoding="utf-8") == "".join(lines) + _audit_line(-1)  # nothing lost or torn
    fresh = [json.loads(line) for line in audit.read_text(encoding="utf-8").splitlines()]
    assert [r["task_id"] for r in fresh] == ["task-new"]


def test_audit_log_at_the_limit_is_left_as_it_is():
    home = get_hermes_home()
    home.mkdir(parents=True, exist_ok=True)
    audit = home / security.AUDIT_FILE
    audit.write_bytes(b"x" * follower.AUDIT_MAX_BYTES)
    assert follower.cleanup_files() == 0
    assert audit.stat().st_size == follower.AUDIT_MAX_BYTES and not audit.with_name(audit.name + ".1").exists()


# ── conversation logs ───────────────────────────────────────────────────────

def test_idle_conversation_logs_lose_their_messages_unless_their_context_has_work(monkeypatch):
    home = get_hermes_home()
    protocol.stamp_owner("owned-old", "alice")
    for ctx in ("owned-old", "plain-old", "plain-new", "pending-old", "inbound-old", "running-old"):
        protocol.persist_message(ctx, "user", f"secret of {ctx}", "t", input_id=f"in-{ctx}")
        protocol.persist_message(ctx, "agent", "reply", "t")
    for ctx in ("owned-old", "plain-old", "pending-old", "inbound-old", "running-old"):
        _age(_log(ctx), 31)
    _age(_log("plain-new"), 29)
    # Work still open: an undelivered async call, a recorded inbound async task, a live task.
    (home / follower.PENDING_DIR).mkdir(parents=True, exist_ok=True)
    (home / follower.PENDING_DIR / "k1.json").write_text(json.dumps({"task_id": "t1", "context_id": "pending-old"}))
    (home / resume.INBOUND_DIR).mkdir(parents=True, exist_ok=True)
    (home / resume.INBOUND_DIR / "t2.json").write_text(json.dumps({"task_id": "t2", "context_id": "inbound-old"}))
    adapter, _base = _make_live_adapter(monkeypatch)
    adapter.tasks.create("t3", "running-old", "alice", owner="alice")
    _live_adapters.add(adapter)
    try:
        assert follower.cleanup_files() == 2
    finally:
        _live_adapters.discard(adapter)

    assert not _log("plain-old").exists()
    owned = _log("owned-old").read_text(encoding="utf-8").splitlines()
    assert len(owned) == 1 and json.loads(owned[0])["owner"] == "alice"
    assert protocol.context_owner("owned-old") == "alice" and protocol.load_conversation("owned-old") == []
    assert not protocol.logged_input("owned-old", "in-owned-old")
    for ctx in ("plain-new", "pending-old", "inbound-old", "running-old"):
        assert [m["text"] for m in protocol.load_conversation(ctx)] == [f"secret of {ctx}", "reply"], ctx
    # Once its task is gone from the live adapter the log goes too; a log already cut to its owner
    # line is not rewritten again.
    _age(_log("owned-old"), 31)
    before = _log("owned-old").stat().st_mtime
    assert follower.cleanup_files() == 1
    assert not _log("running-old").exists() and _log("owned-old").stat().st_mtime == before


def test_a_log_whose_owner_cannot_be_read_is_left_as_it_is():
    logs = get_hermes_home() / "a2a_conversations"
    logs.mkdir(parents=True, exist_ok=True)
    body = json.dumps({"owner": "alice", "context_id": "another-spelling"}) + "\n" + json.dumps({"ts": 0, "role": "user", "text": "hi"}) + "\n"
    (logs / "odd-ctx.jsonl").write_text(body, encoding="utf-8")
    _age(logs / "odd-ctx.jsonl", 31)
    assert follower.cleanup_files() == 0
    assert (logs / "odd-ctx.jsonl").read_text(encoding="utf-8") == body


def test_a_context_cut_to_its_owner_line_is_still_refused_to_another_peer(monkeypatch):
    """After the clean-up, a fresh adapter (no owner cache) still refuses bob on alice's idle context
    and lets alice continue it."""
    _named_peers(monkeypatch)
    adapter, base = _make_live_adapter(monkeypatch, reply_fn=lambda event: "ok")

    def first():
        return _rpc(base, _ALICE, "SendMessage", _send_body("remember teal-42", ctx="idle-ctx")["params"])["result"]["task"]

    assert _serve(adapter, first)["status"]["state"] == protocol.STATE_COMPLETED
    assert "remember teal-42" in [m["text"] for m in protocol.load_conversation("idle-ctx")]
    _age(_log("idle-ctx"), 31)
    follower.cleanup_files()
    assert protocol.load_conversation("idle-ctx") == [] and protocol.context_owner("idle-ctx") == "alice"

    dispatched: list = []
    again, base = _make_live_adapter(monkeypatch, reply_fn=lambda event: dispatched.append(event.source.user_id) or "ok")

    def later():
        return [_rpc(base, headers, "SendMessage", _send_body("hi", ctx="idle-ctx")["params"])["result"]["task"]["status"]["state"]
                for headers in (_BOB, _ALICE)]

    assert _serve(again, later) == [protocol.STATE_REJECTED, protocol.STATE_COMPLETED]
    assert dispatched == ["alice"]


@pytest.mark.platforms("posix")
def test_a_message_written_while_the_clean_up_removes_the_log_lands_in_the_new_log():
    """A writer that opened the log before the clean-up removed it, and waited for its lock, writes
    to the log now at the path, not to the removed file."""
    import fcntl

    protocol.persist_message("race-ctx", "user", "old", "t")
    path = _log("race-ctx")
    holder = path.open("rb")
    fcntl.flock(holder.fileno(), fcntl.LOCK_EX)  # the clean-up holds the log
    writer = threading.Thread(target=protocol.persist_message, args=("race-ctx", "user", "late", "t2"))
    writer.start()
    writer.join(0.3)
    assert writer.is_alive()  # waiting for the lock
    path.unlink()  # the clean-up removes it, then lets go
    holder.close()
    writer.join(10)
    assert [m["text"] for m in protocol.load_conversation("race-ctx")] == ["late"]


# ── set-aside records and leftovers ─────────────────────────────────────────

def test_old_set_aside_records_and_temporary_files_are_removed(caplog):
    home = get_hermes_home()
    pending, inbound = home / follower.PENDING_DIR, home / resume.INBOUND_DIR
    for folder in (pending, inbound):
        folder.mkdir(parents=True, exist_ok=True)
    ages = {pending / "a.json.failed": 8, pending / "b.json.failed": 6,
            pending / ".c.json.1.2.tmp": 2, pending / ".d.json.1.2.tmp": 0.5,
            inbound / ".t1.abc.tmp": 2, inbound / ".t2.abc.tmp": 0.5,
            pending / "e.json": 8}  # a pending record is never removed by age
    for path, days in ages.items():
        path.write_text(json.dumps({"task_id": path.stem, "context_id": ""}), encoding="utf-8")
        _age(path, days)
    with caplog.at_level(logging.INFO, logger=follower.logger.name):
        assert follower.cleanup_files() == 3
    left = {p for p in ages if p.exists()}
    assert left == {pending / "b.json.failed", pending / ".d.json.1.2.tmp", inbound / ".t2.abc.tmp", pending / "e.json"}
    info = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO and "clean-up" in r.getMessage()]
    assert info == ["A2A: clean-up: 1 set-aside records, 2 temporary files"]


def test_readers_of_a_conversation_log_hold_a_shared_lock_while_they_read(monkeypatch):
    """The clean-up cuts a log under the exclusive lock; a reader that scanned without the shared one
    could reach the cut end before an owner line further in and report the context as unowned."""
    fcntl = pytest.importorskip("fcntl")
    protocol.persist_message("ctx-shared", "user", "hello")
    protocol.stamp_owner("ctx-shared", "alice")
    taken: list[int] = []
    real = fcntl.flock
    monkeypatch.setattr(protocol.fcntl, "flock", lambda fd, op: (taken.append(op), real(fd, op))[1])
    assert protocol.context_owner("ctx-shared") == "alice"
    assert taken == [fcntl.LOCK_SH]
    del taken[:]
    assert [e.get("text") for e in protocol.load_conversation("ctx-shared")] == ["hello"]
    assert taken == [fcntl.LOCK_SH]


def test_two_clean_ups_of_a_profile_never_run_together(monkeypatch):
    """A second clean-up waits for the first: both seeing the audit log over its limit would rotate twice."""
    entered, release, runs = threading.Event(), threading.Event(), []

    def slow(now=None):
        runs.append("start")
        entered.set()
        assert release.wait(10)
        runs.append("end")
        return 0

    monkeypatch.setattr(follower, "_cleanup_files", slow)
    first = threading.Thread(target=follower.cleanup_files, daemon=True)
    first.start()
    assert entered.wait(10)
    assert not follower._cleanup_lock.acquire(blocking=False)  # the running clean-up holds it
    release.set()
    first.join(10)
    follower.cleanup_files()
    assert runs == ["start", "end", "start", "end"]
