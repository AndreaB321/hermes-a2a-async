"""A2A audit lines carry ``message_id``, ``mode``, ``state``, ``context_id``, ``agent``, ``rpc_id``,
``event``, ``session`` and ``turn``, so a reporting tool can pair a caller's request with the peer's task,
see each task's mode and final state, the chat a call was made from and the turn of its conversation. The five original fields keep their names and meaning."""

from __future__ import annotations

import json
import threading

import pytest

from plugins.platforms.a2a import protocol, security, tools
from tests.plugins.test_a2a_async import _adapter, _live, _rpc, _send
from tests.plugins.test_a2a_async_client import FakeCtx, _call, _config, _home, _in_home, _start
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

BASE = ("ts", "direction", "peer", "task_id", "summary")


def _lines() -> list[dict]:
    path = _home() / "a2a_audit.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8-sig").splitlines()]


def _event(event: str, **match) -> list[dict]:
    return [r for r in _lines() if r.get("event") == event and all(r.get(k) == v for k, v in match.items())]


# ── security.audit ──────────────────────────────────────────────────────────

def test_audit_keeps_the_five_fields_and_adds_only_allowed_non_empty_extras():
    security.audit("outbound", "p", "t1", "s" * 600, message_id="m1", mode="async", state="", context_id=None,
                   agent="a", rpc_id="r" * 300, event="request", bogus="x", ts="no")
    rec = _lines()[-1]
    assert list(rec)[:5] == list(BASE) and isinstance(rec["ts"], float)
    assert (rec["direction"], rec["peer"], rec["task_id"], len(rec["summary"])) == ("outbound", "p", "t1", 500)
    assert {k: v for k, v in rec.items() if k not in BASE} == {
        "message_id": "m1", "mode": "async", "agent": "a", "rpc_id": "r" * 200, "event": "request"}


def test_audit_without_extras_is_the_old_record():
    security.audit("inbound", "p", "t1", "hi")
    assert list(_lines()[-1]) == list(BASE)


def test_audit_never_raises_on_a_bad_value():
    class Bad:
        def __str__(self):
            raise RuntimeError("no")

    security.audit("inbound", "p", "t1", "hi", state=Bad())
    security.audit("inbound", "p", "t2", "after")
    assert [r["task_id"] for r in _lines()] == ["t2"]


# ── the caller's lines against a fake peer ──────────────────────────────────

def test_blocking_call_writes_request_and_outcome_lines(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)
    _call({})
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert (req["mode"], req["context_id"], req["peer"]) == ("blocking", peer.sends[0]["message"]["contextId"], "peer")
    assert req["message_id"] == peer.sends[0]["message"]["messageId"]
    assert (out["rpc_id"], out["task_id"], out["state"], out["mode"], out["summary"]) == (
        req["task_id"], peer.task_id, protocol.STATE_COMPLETED, "blocking", "")
    assert peer.reply not in json.dumps(out)


def test_blocking_error_writes_an_error_outcome(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: {"error": {"message": "boom"}})
    _call({})
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert (out["rpc_id"], out["task_id"], out["state"], out["mode"]) == (req["task_id"], "", "error", "blocking")
    assert "boom" in out["summary"]


def test_accepted_async_call_writes_an_async_outcome(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    _start(FakeCtx())
    assert "accepted" in _call({})
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert (req["mode"], out["mode"]) == ("async", "async")
    assert (out["rpc_id"], out["task_id"], out["state"]) == (req["task_id"], peer.task_id, protocol.STATE_WORKING)


def test_refused_file_line_has_event_refused(monkeypatch, tmp_path):
    secret = tmp_path / ".env"
    secret.write_text("TOKEN=x")
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=False)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://127.0.0.1:9/", ""))
    assert _call({"files": [str(secret)]}).startswith("Error:")
    (rec,) = _lines()
    assert (rec["event"], rec["state"]) == ("refused", "refused")


def test_the_request_line_names_the_calling_chat(monkeypatch, peer):
    from gateway.session_context import clear_session_vars, set_session_vars

    _config(monkeypatch, peer.url, is_async=False)
    tokens = set_session_vars(platform="local", chat_id="chat-1", session_id="stored-1")
    try:
        tools.a2a_call({"agent": "peer", "message": "do the thing"})
    finally:
        clear_session_vars(tokens)
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert req["session"] == "stored-1" and "session" not in out


def test_a_call_from_outside_a_chat_names_none(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)
    _call({})
    (req,) = _event("request")
    assert "session" not in req


# ── both sides of one exchange against a live adapter ───────────────────────

@pytest.mark.parametrize("immediate", [False, True])
def test_request_and_inbound_lines_share_the_message_id_and_mode(monkeypatch, immediate):
    adapter, url, _ = _adapter(monkeypatch)
    mode = "async" if immediate else "blocking"
    peer_cfg = {"url": url}

    def flow():
        config = {"returnImmediately": True} if immediate else None
        _p, ctx, *_ = tools._post_send_message("peer", peer_cfg, "hello there", "", configuration=config)
        wait_until(lambda: _event("reply"), what="the server's reply line")
        return ctx

    ctx = _live(adapter, flow)
    (req,) = _event("request", direction="outbound")
    (inb,) = _event("request", direction="inbound")
    (rep,) = _event("reply")
    assert req["message_id"] and req["message_id"] == inb["message_id"]
    assert (req["mode"], inb["mode"]) == (mode, mode)
    assert (req["context_id"], inb["context_id"], rep["context_id"]) == (ctx, ctx, ctx)
    assert "agent" not in inb  # the default agent has no slug: an empty field is left out
    assert (rep["task_id"], rep["state"]) == (inb["task_id"], protocol.STATE_COMPLETED)
    (out,) = _event("outcome")
    assert (out["rpc_id"], out["task_id"], out["mode"]) == (req["task_id"], inb["task_id"], mode)
    assert out["state"] == (protocol.STATE_WORKING if immediate else protocol.STATE_COMPLETED)


def test_busy_context_refusal_leaves_a_rejected_line(monkeypatch):
    release = threading.Event()
    adapter, url, _ = _adapter(monkeypatch, release)

    def flow():
        first = _send(url, "first")
        busy = _send(url, "second", ctx=first["contextId"], immediate=False)
        release.set()
        return first, busy

    first, busy = _live(adapter, flow)
    assert busy["status"]["state"] == protocol.STATE_REJECTED
    (rec,) = _event("refused")
    assert (rec["direction"], rec["state"], rec["context_id"], rec["task_id"]) == (
        "inbound", "rejected", first["contextId"], busy["id"])
    assert rec["summary"].startswith("context busy:")


# ── hostile values and one outcome line per request ─────────────────────────

def test_a_lone_surrogate_in_the_message_id_still_writes_the_inbound_line(monkeypatch):
    adapter, url, _ = _adapter(monkeypatch)
    msg = protocol.text_message(protocol.ROLE_USER, "hello", context_id="")
    msg["messageId"] = "\ud800x"

    def flow():
        _rpc(url, "SendMessage", {"message": msg, "configuration": {"returnImmediately": True}})
        wait_until(lambda: _event("reply"), what="the server's reply line")

    _live(adapter, flow)
    raw = (_home() / "a2a_audit.jsonl").read_text(encoding="utf-8")
    assert raw.isascii()
    (inb,) = _event("request", direction="inbound")
    assert inb["message_id"] == "\ud800x"


def test_peer_and_task_id_are_cut_at_200_chars():
    security.audit("outbound", "p" * 300, "t" * 2_000_000, "s", event="outcome")
    rec = _lines()[-1]
    assert (rec["peer"], rec["task_id"]) == ("p" * 200, "t" * 200)


def test_line_separators_in_values_do_not_split_the_record():
    security.audit("inbound", "p q", "t1", "a b\x85c d\re", context_id="c\x85d")
    security.audit("inbound", "p", "t2", "after")
    raw = (_home() / "a2a_audit.jsonl").read_text(encoding="utf-8")
    assert len(raw.splitlines()) == 2
    assert [r["summary"] for r in _lines()] == ["a b\x85c d\re", "after"]


def test_blocking_fan_out_audits_into_the_caller_s_profile_home(monkeypatch, peer, tmp_path):
    beta = tmp_path / "profile-beta"
    beta.mkdir()
    _config(monkeypatch, peer.url, is_async=False)
    out = _in_home(beta, lambda: tools.a2a_orchestrate({"capability": "*", "message": "do it", "wait": True}))
    assert peer.reply in out
    lines = [json.loads(line) for line in (beta / "a2a_audit.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [r["event"] for r in lines] == ["request", "outcome"]
    assert _event("request") == []


@pytest.mark.parametrize("body", [[1, 2], {"result": {"task": {"id": "t9", "status": "working"}}}],
                         ids=["list-body", "string-status"])
def test_a_malformed_peer_answer_writes_one_error_outcome(monkeypatch, peer, body):
    _config(monkeypatch, peer.url, is_async=False)
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: body)
    _call({})
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert (out["rpc_id"], out["state"]) == (req["task_id"], "error")


def test_list_body_still_raises_the_same_error_to_the_tool(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: [1, 2])
    with pytest.raises(AttributeError, match="'list' object has no attribute 'get'"):
        tools._post_send_message("peer", {"url": peer.url}, "hi", "")


def test_a_persist_failure_writes_one_error_outcome(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)

    def refuse(*_a, **_k):
        raise OSError("disk full")

    monkeypatch.setattr(protocol, "persist_message", refuse)
    with pytest.raises(OSError, match="disk full"):
        tools._post_send_message("peer", {"url": peer.url}, "hi", "")
    (req,) = _event("request")
    (out,) = _event("outcome")
    assert (out["rpc_id"], out["state"], out["summary"]) == (req["task_id"], "error", "disk full")
    assert peer.sends == []


def test_the_peer_s_error_text_is_redacted_in_the_outcome(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=False)
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: {"error": {"message": "mail bob@example.com"}})
    _call({})
    (out,) = _event("outcome")
    assert "bob@example.com" not in out["summary"] and "[redacted-email]" in out["summary"]


# ── server lines of a served agent ──────────────────────────────────────────

def test_served_agent_slug_on_the_inbound_line_and_the_anti_loop_refusal(monkeypatch):
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    monkeypatch.setenv("A2A_MAX_PINGPONG_TURNS", "1")
    adapter = A2AAdapter(PlatformConfig(enabled=True, extra={"agents": {"dev": {"profile": "dev", "tenant": "dev"}}}))
    adapter._forward_to_profile = lambda *a, **k: ("dev reply", protocol.STATE_COMPLETED)  # type: ignore[method-assign]
    for text in ("hello", "again"):
        msg = protocol.text_message(protocol.ROLE_USER, text, context_id="ctx-loop")
        adapter._prepare_task({"tenant": "dev", "message": msg}, "peer-x", agent=adapter._agents["dev"])
    (inb,) = _event("request", direction="inbound")
    assert (inb["agent"], inb["peer"], inb["context_id"], inb["turn"]) == ("dev", "peer-x", "ctx-loop", "1/1")
    (ref,) = _event("refused")
    assert (ref["direction"], ref["state"], ref["context_id"]) == ("inbound", "rejected", "ctx-loop")
    assert ref["summary"].startswith("Anti-loop protection: context ctx-loop exceeded 1 turns.")
    assert ref["turn"] == "2/1"
