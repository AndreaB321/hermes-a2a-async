"""A2A async calls, client side: ``a2a_call`` with wait=false (or a peer configured ``async``) leaves a
pending record and returns a task id; the profile's follower streams / polls the peer and injects the
result into the caller's session exactly once, per profile home."""

from __future__ import annotations

import asyncio
import contextvars
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from plugins.platforms.a2a import follower, protocol, tools
from tests.waiting import wait_until

SESSION_KEY = "agent:main:telegram:dm:123"


pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


def _until(pred, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


class FakeCtx:
    plugin_id = "platforms/a2a"

    def __init__(self, results=()):
        self.calls: list[dict] = []
        self._results = list(results)
        self.injected = threading.Event()

    def inject_message(self, content, role="user", *, session_key=None, origin=None):
        self.calls.append({"content": content, "role": role, "session_key": session_key, "origin": origin})
        ok = self._results.pop(0) if self._results else True
        if ok:
            self.injected.set()
        return ok


class FakePeer:
    """Loopback JSON-RPC peer: no Agent Card (404), task state in ``self.state``; ``on_get`` /
    ``on_subscribe`` hooks run before the answer, ``on_stream(wfile)`` once a stream's headers are sent
    (it may write keepalives and hold the stream open); ``methods`` lists every JSON-RPC method asked."""

    def __init__(self, reply: str = "FULL REPLY TEXT"):
        self.reply, self.task_id, self.context_id = reply, "task-1", "ctx-1"
        self.state = protocol.STATE_WORKING
        self.not_found = False
        self.sends: list[dict] = []
        self.methods: list[str] = []
        self.on_get = self.on_subscribe = lambda: None
        self.on_stream = lambda wfile: None
        peer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                self.send_response(404)
                self.end_headers()

            def _json(self, payload):
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                method, params, rid = body["method"], body.get("params") or {}, body["id"]
                peer.methods.append(method)
                err = {"jsonrpc": "2.0", "id": rid, "error": {"code": protocol.ERR_TASK_NOT_FOUND,
                                                              "message": f"task not found: {peer.task_id}"}}
                if method == "SendMessage":
                    peer.sends.append(params)
                    immediate = (params.get("configuration") or {}).get("returnImmediately") is True
                    state = protocol.STATE_WORKING if immediate else protocol.STATE_COMPLETED
                    task = protocol.build_task(peer.task_id, peer.context_id, state, "" if immediate else peer.reply)
                    return self._json(protocol.jsonrpc_result(rid, protocol.send_message_response(task)))
                if method == "GetTask":
                    peer.on_get()
                    if peer.not_found:
                        return self._json(err)
                    reply = peer.reply if peer.state == protocol.STATE_COMPLETED else ""
                    return self._json(protocol.jsonrpc_result(rid, protocol.build_task(
                        peer.task_id, peer.context_id, peer.state, reply)))
                if method == "SubscribeToTask":
                    peer.on_subscribe()
                    if peer.not_found:
                        return self._json(err)
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    peer.on_stream(self.wfile)
                    if peer.state == protocol.STATE_COMPLETED:
                        for ev in (protocol.artifact_update(peer.task_id, peer.context_id, peer.reply),
                                   protocol.status_update(peer.task_id, peer.context_id, protocol.STATE_COMPLETED)):
                            self.wfile.write(protocol.sse_data(ev, rid).encode())
                    self.wfile.write(protocol.sse_done().encode())
                    self.close_connection = True
                    return None
                return self._json({"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "no"}})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def _config(monkeypatch, url: str, *, is_async: bool = True, allow: bool = True):
    cfg = {"a2a_agents": {"peer": {"url": url, "async": is_async}},
           "plugins": {"entries": {"platforms/a2a": {"allow_gateway_injection": allow}}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)


def _home() -> Path:
    from hermes_constants import get_hermes_home
    return Path(get_hermes_home())


def _in_home(home: Path, fn):
    """Run ``fn`` in a context bound to profile home ``home`` (as a multiplexed profile would be)."""
    import hermes_constants
    ctx = contextvars.copy_context()

    def run():
        tok = hermes_constants.set_hermes_home_override(str(home))
        try:
            return fn()
        finally:
            hermes_constants.reset_hermes_home_override(tok)
    return ctx.run(run)


def _start(ctx: FakeCtx, home: Path | None = None, **kw):
    """register(ctx) + adapter connect() for ``home`` (default: this test's HERMES_HOME)."""
    home = home or _home()
    kw = {"poll_interval": 0.2, "max_backoff": 0.2, **kw}

    def go():
        follower.register_context(ctx)
        return follower.start_follower(contextvars.copy_context(), **kw)
    return _in_home(home, go)


def _record(peer: FakePeer) -> dict:
    return follower.new_record(peer="peer", rpc_url=peer.url, task_id=peer.task_id, context_id=peer.context_id,
                               tenant="", caller={"session_key": SESSION_KEY, "origin": None})


def _pending(rec: dict, home: Path | None = None, suffix: str = ".json") -> Path:
    """The record file (``suffix=".delivered.json"``: the tombstone) of ``rec``, named by its key."""
    return (home or _home()) / "a2a_pending" / f"{follower._key(rec)}{suffix}"


def _called(peer: FakePeer) -> dict:
    """The key fields of the record an a2a_call to ``peer`` leaves (the rpc url without its slash)."""
    return {"peer": "peer", "rpc_url": peer.url.rstrip("/"), "task_id": peer.task_id}


def _call(args: dict, *, session_key: str = SESSION_KEY) -> str:
    from gateway.session_context import clear_session_vars, set_session_vars

    def run():
        tokens = set_session_vars(platform="telegram", chat_id="123", chat_type="dm", session_key=session_key)
        try:
            return tools.a2a_call({"agent": "peer", "message": "do the thing", **args})
        finally:
            clear_session_vars(tokens)
    return contextvars.copy_context().run(run)


# ── G4: exactly-once and inject retry ───────────────────────────────────────

def test_stream_and_poll_both_see_completion_inject_once(monkeypatch, peer):
    """The poll's GetTask is in flight when the stream delivers; its terminal answer then must not
    inject a second time."""
    _config(monkeypatch, peer.url)
    peer.state = protocol.STATE_COMPLETED
    ctx = FakeCtx()
    get_seen = threading.Event()
    delivered: list[bool] = []  # what each _deliver call returned: the stream's and the poll's
    deliver = follower.ResultFollower._deliver

    def spy(self, rec, state, text):
        ok = deliver(self, rec, state, text)
        delivered.append(ok)
        return ok

    monkeypatch.setattr(follower.ResultFollower, "_deliver", spy)

    def on_get():
        get_seen.set()
        ctx.injected.wait(5)  # answer only after the stream has delivered

    peer.on_get, peer.on_subscribe = on_get, lambda: get_seen.wait(5)
    fol = _start(ctx)
    fol.add(_record(peer))
    wait_until(lambda: len(delivered) == 2, what="the stream's and the poll's terminal answers")
    assert get_seen.is_set() and sorted(delivered) == [False, True], delivered
    assert len(ctx.calls) == 1, ctx.calls
    call = ctx.calls[0]
    assert call["session_key"] == SESSION_KEY and call["origin"] is None
    assert call["content"].startswith("[A2A result] peer=peer task=task-1 context=ctx-1 state=completed\n\n")
    assert "<<<A2A_PEER_REPLY task=task-1>>>\nFULL REPLY TEXT\n<<<END_A2A_PEER_REPLY>>>" in call["content"]
    assert not _pending(_record(peer)).exists()
    assert [m["text"] for m in protocol.load_conversation("ctx-1")] == ["FULL REPLY TEXT"]


def test_refused_injection_keeps_record_and_retries_next_tick(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    peer.state = protocol.STATE_COMPLETED
    ctx = FakeCtx(results=[False, True])
    fol = _start(ctx, poll_interval=1.0)
    path = _pending(_record(peer))
    fol.add(_record(peer))
    assert _until(lambda: path.exists() and json.loads(path.read_text()).get("attempts") == 1)
    assert len(ctx.calls) == 1
    assert _until(lambda: len(ctx.calls) == 2 and not path.exists())
    fol.tick()  # a tick: a third delivery would land here
    assert len(ctx.calls) == 2 and ctx.calls[0]["content"] == ctx.calls[1]["content"]
    assert len(protocol.load_conversation("ctx-1")) == 1  # persisted once despite the retry


# ── G5: restart and lost ────────────────────────────────────────────────────

def test_pending_record_delivered_once_after_follower_restart(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    ctx = FakeCtx()
    polled = threading.Event()
    peer.on_get = polled.set
    fol = _start(ctx)
    fol.add(_record(peer))
    assert polled.wait(10)  # a GetTask was asked: the follower saw the task WORKING, delivered nothing
    follower.stop_follower(fol)
    assert _pending(_record(peer)).exists() and not ctx.calls
    peer.state = protocol.STATE_COMPLETED
    restarted = _start(ctx)
    assert _until(lambda: ctx.calls)
    restarted.tick()  # a tick: a second delivery would land here
    assert len(ctx.calls) == 1 and "FULL REPLY TEXT" in ctx.calls[0]["content"]
    assert not _pending(_record(peer)).exists()


def test_task_not_found_delivers_one_lost_result(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    peer.not_found = True
    ctx = FakeCtx()
    fol = _start(ctx)
    fol.add(_record(peer))
    assert _until(lambda: ctx.calls)
    fol.tick()  # a tick: a second delivery would land here
    assert len(ctx.calls) == 1
    assert ctx.calls[0]["content"].startswith("[A2A result] peer=peer task=task-1 context=ctx-1 state=lost\n\n")
    assert not _pending(_record(peer)).exists()


# ── G6: per-profile pending dir and context ─────────────────────────────────

def test_secondary_profile_uses_its_own_pending_dir_and_context(monkeypatch, peer, tmp_path):
    _config(monkeypatch, peer.url)
    peer.state = protocol.STATE_COMPLETED
    release = threading.Event()
    peer.on_subscribe = lambda: release.wait(5)
    beta = tmp_path / "beta"
    beta.mkdir()
    ctx_default, ctx_beta = FakeCtx(), FakeCtx()
    fol_default = _start(ctx_default)
    fol_beta = _start(ctx_beta, home=beta)
    out = _in_home(beta, lambda: _call({"wait": False}))
    assert "Task task-1 accepted" in out, out
    assert _pending(_called(peer), beta).exists()
    assert not (_home() / "a2a_pending").exists()
    release.set()
    assert _until(lambda: ctx_beta.calls)
    fol_default.tick()  # a tick of each follower in its own home: a second delivery would land here
    _in_home(beta, fol_beta.tick)
    assert len(ctx_beta.calls) == 1 and not ctx_default.calls
    assert not _pending(_called(peer), beta).exists()
    assert _in_home(beta, lambda: protocol.load_conversation("ctx-1"))[-1]["text"] == "FULL REPLY TEXT"


# ── G7: fallback rules and the fast path ────────────────────────────────────

def test_no_follower_runs_blocking(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=True)
    out = _call({})
    assert "FULL REPLY TEXT" in out and "ran blocking: no A2A result follower" in out
    assert "configuration" not in peer.sends[-1]


def test_wait_true_blocks_even_for_an_async_peer(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=True)
    _start(FakeCtx())
    out = _call({"wait": True})
    assert out.startswith("[peer · context ctx-1 · completed]\nFULL REPLY TEXT") and "Async call" not in out
    assert "configuration" not in peer.sends[-1]
    assert not (_home() / "a2a_pending").exists()


def test_no_injection_grant_runs_blocking(monkeypatch, peer):
    _config(monkeypatch, peer.url, allow=False)
    _start(FakeCtx())
    out = _call({})
    assert "FULL REPLY TEXT" in out and "plugins.entries.platforms/a2a.allow_gateway_injection" in out


def test_async_peer_with_follower_returns_task_id_fast(monkeypatch, peer):
    _config(monkeypatch, peer.url, is_async=True)
    ctx = FakeCtx()
    _start(ctx)
    t0 = time.monotonic()
    out = _call({})
    assert time.monotonic() - t0 < 1.0
    assert "Task task-1 accepted" in out and "[A2A result] peer=peer task=task-1" in out
    assert "You do not have the answer yet" in out and "Do not give a provisional answer" in out
    assert peer.sends[-1]["configuration"] == {"returnImmediately": True}
    rec = json.loads(_pending(_called(peer)).read_text())
    assert rec["session_key"] == SESSION_KEY and rec["rpc_url"] == peer.url.rstrip("/")
    assert rec["origin"]["platform"] == "telegram" and rec["origin"]["chat_id"] == "123"
    assert "auth" not in rec and "token" not in json.dumps(rec)


# ── G9: end to end, two real adapters ───────────────────────────────────────

def test_end_to_end_async_call_between_two_adapters(monkeypatch):
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter
    from tests.plugins.test_a2a_async import _adapter, _free_port

    release = threading.Event()
    peer_adapter, peer_url, _seen = _adapter(monkeypatch, release, reply="LATE ANSWER, IN FULL")
    caller_port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(caller_port))
    caller = A2AAdapter(PlatformConfig(enabled=True, extra={"port": caller_port}))
    _config(monkeypatch, peer_url, is_async=True)
    ctx = FakeCtx()
    follower.register_context(ctx)

    def flow():
        t0 = time.monotonic()
        out = _call({})
        assert time.monotonic() - t0 < 1.0, out
        assert "accepted" in out and not ctx.calls
        release.set()  # the peer's agent answers only once the call was accepted
        assert _until(lambda: ctx.calls, timeout=20)
        return out

    async def run():
        assert await peer_adapter.connect() and await caller.connect()
        try:
            return await asyncio.to_thread(flow)
        finally:
            await caller.disconnect()
            await peer_adapter.disconnect()

    asyncio.run(run())
    assert len(ctx.calls) == 1
    call = ctx.calls[0]
    assert call["session_key"] == SESSION_KEY
    assert "state=completed\n\n" in call["content"] and "\nLATE ANSWER, IN FULL\n<<<END_A2A_PEER_REPLY>>>" in call["content"]
    assert not follower.list_records()  # only the delivered tombstone is left
