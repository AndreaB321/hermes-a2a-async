"""Fan-out without waiting on the slow: a blocking ``a2a_orchestrate`` in mode first returns at the first
success while the other calls still run, and discards their late replies; the CancelTasks of a group go
out at once, off the tool's and the follower's path; the blocking fan-out sends the peer's ``tenant``."""

from __future__ import annotations

import contextvars
import json
import logging
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from plugins.platforms.a2a import protocol, tools
from tests.plugins.test_a2a_async_client import FakeCtx, _home, _in_home, _start
from tests.plugins.test_a2a_orchestrate_async import GroupPeer, _config, _orch
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


class BlockingPeer:
    """Loopback JSON-RPC peer answering a blocking SendMessage with ``reply`` in ``state``, after
    ``release`` is set when it has one (a slow peer); CancelTask is recorded."""

    def __init__(self, name: str, reply: str, *, slow: bool = False, state: str = protocol.STATE_COMPLETED):
        self.name, self.reply, self.state = name, reply, state
        self.release = threading.Event() if slow else None
        self.sends: list[dict] = []
        self.answered = threading.Event()
        self.cancels: list[str] = []
        peer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                method, params, rid = body["method"], body.get("params") or {}, body["id"]
                if method == "SendMessage":
                    peer.sends.append(params)
                    if peer.release is not None:
                        peer.release.wait(10)  # the slow peer: answers when the test lets it
                    task = protocol.build_task(f"task-{peer.name}", f"ctx-{peer.name}", peer.state, peer.reply)
                    payload = protocol.jsonrpc_result(rid, protocol.send_message_response(task))
                elif method == "CancelTask":
                    peer.cancels.append(params.get("id"))
                    payload = protocol.jsonrpc_result(rid, protocol.build_task(params.get("id"), "", protocol.STATE_CANCELED, ""))
                else:
                    payload = protocol.jsonrpc_error(rid, -32601, "no")
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                if method == "SendMessage":
                    peer.answered.set()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        if self.release is not None:
            self.release.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fast_and_slow(monkeypatch, request):
    """A fast and a slow blocking peer for capability ``research``; the slow one's reply state is the
    test's param (default completed). Yields (fast, slow, persisted texts, finished calls)."""
    state = getattr(request, "param", protocol.STATE_COMPLETED)
    fast, slow = BlockingPeer("fast", "FAST REPLY"), BlockingPeer("slow", "SLOW REPLY", slow=True, state=state)
    cfg = {"a2a_agents": {p.name: {"url": p.url, "capabilities": ["research"]} for p in (fast, slow)}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    persisted: list[str] = []
    persist = protocol.persist_message
    monkeypatch.setattr(protocol, "persist_message", lambda ctx, role, text, *a, **k: (
        persisted.append(text), persist(ctx, role, text, *a, **k))[1])
    finished: dict[str, str] = {}
    call = tools._call_peer_sync

    def recording_call(name, *args):
        finished[name] = call(name, *args)[1]
        return name, finished[name]
    monkeypatch.setattr(tools, "_call_peer_sync", recording_call)
    yield fast, slow, persisted, finished
    fast.close()
    slow.close()


@pytest.fixture
def peers():
    """``GroupPeer`` makers, as in test_a2a_orchestrate_async."""
    made: list[GroupPeer] = []

    def make(*names: str) -> list[GroupPeer]:
        made.extend(GroupPeer(name) for name in names)
        return made[-len(names):]
    yield make
    for p in made:
        p.close()


def _in_thread(fn) -> list:
    """Run ``fn`` on a thread in a copy of this context; the list gets its return value."""
    out: list = []
    scope = contextvars.copy_context()
    threading.Thread(target=lambda: out.append(scope.run(fn)), daemon=True).start()
    return out


def _orchestrate_first() -> list:
    return _in_thread(lambda: tools.a2a_orchestrate({"capability": "research", "message": "go", "mode": "first"}))


def _fanout_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith("a2a-fanout")]


# ── G1: mode first returns at the first success ─────────────────────────────

def test_blocking_first_returns_at_the_first_success_and_discards_the_late_reply(fast_and_slow):
    _fast, slow, persisted, finished = fast_and_slow
    out = _orchestrate_first()
    try:
        wait_until(lambda: out, timeout=5, what="the tool's return while the slow peer still works")
        wait_until(lambda: slow.sends, what="the slow peer's call in flight")
        assert not slow.answered.is_set()
        live = _fanout_threads()
        assert live and all(re.fullmatch(r"a2a-fanout-\d+", t.name) and t.daemon for t in live), [
            (t.name, t.daemon) for t in live]  # own daemon threads: an abandoned call never holds up exit
    finally:
        slow.release.set()
    assert out == ["[first: fast]\nFAST REPLY"]
    wait_until(lambda: "slow" in finished, what="the slow peer's call to return")
    assert finished["slow"] == tools.LATE_REPLY
    wait_until(lambda: not _fanout_threads(), what="the fan-out's worker threads to end")
    assert "FAST REPLY" in persisted and "SLOW REPLY" not in persisted
    assert not slow.cancels  # its task completed: nothing to cancel
    audit = [json.loads(line) for line in (_home() / "a2a_audit.jsonl").read_text(encoding="utf-8").splitlines()]
    assert sorted(r["event"] for r in audit if r["peer"] == "slow") == ["outcome", "request"]


def test_blocking_fanout_is_bounded_and_a_queued_call_never_starts_after_first_answered(monkeypatch):
    n = tools._ORCHESTRATE_MAX_WORKERS + 3
    names = [f"p{i:02d}" for i in range(n)]
    cfg = {"a2a_agents": {name: {"url": "http://127.0.0.1:9/", "capabilities": ["research"]} for name in names}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    lock = threading.Lock()
    started: list[str] = []
    live = [0]
    peak = [0]
    after_answer: list[str] = []
    release = threading.Event()

    def call(name, *a):
        with lock:
            started.append(name)
            if tools._FANOUT_GATE.get().closed:
                after_answer.append(name)
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        try:
            if name == names[0]:
                return name, "FIRST REPLY"
            release.wait(10)  # the slow fake peers
            return name, "late"
        finally:
            with lock:
                live[0] -= 1
    monkeypatch.setattr(tools, "_call_peer_sync", call)
    out = _orchestrate_first()
    try:
        wait_until(lambda: out, timeout=5, what="the tool's return at the first success")
        wait_until(lambda: len(started) >= tools._ORCHESTRATE_MAX_WORKERS, what="the workers' first calls")
    finally:
        release.set()
    assert out == [f"[first: {names[0]}]\nFIRST REPLY"]
    wait_until(lambda: not _fanout_threads(), what="the fan-out's worker threads to end")
    assert not after_answer and len(started) < n  # no queued call started once the fan-out had answered
    assert peak[0] <= tools._ORCHESTRATE_MAX_WORKERS


@pytest.mark.parametrize("fast_and_slow", [protocol.STATE_WORKING], indirect=True)
def test_blocking_first_cancels_a_task_the_late_reply_left_open(fast_and_slow):
    _fast, slow, persisted, finished = fast_and_slow
    out = _orchestrate_first()
    try:
        wait_until(lambda: out, timeout=5, what="the tool's return while the slow peer still works")
    finally:
        slow.release.set()
    assert out == ["[first: fast]\nFAST REPLY"]
    wait_until(lambda: slow.cancels == ["task-slow"], what="CancelTask of the slow peer's open task")
    wait_until(lambda: "slow" in finished, what="the slow peer's call to return")
    assert finished["slow"] == tools.LATE_REPLY and "SLOW REPLY" not in persisted


def test_blocking_all_still_waits_for_every_peer(fast_and_slow):
    fast, slow, persisted, _finished = fast_and_slow
    out = _in_thread(lambda: tools.a2a_orchestrate({"capability": "research", "message": "go"}))
    wait_until(lambda: fast.answered.is_set() and slow.sends, what="both calls sent, the fast one answered")
    assert not out
    slow.release.set()
    wait_until(lambda: out, what="the tool's return")
    assert "FAST REPLY" in out[0] and "SLOW REPLY" in out[0] and "SLOW REPLY" in persisted


def test_blocking_first_records_no_reply_after_the_first_success(monkeypatch, fast_and_slow):
    """The fast peer's reply is recorded, and its worker is held before it hands the reply to the tool;
    the slow peer's reply then reaches the recording step: it is discarded, not persisted."""
    _fast, slow, persisted, finished = fast_and_slow
    recorded, hold = threading.Event(), threading.Event()
    call = tools._call_peer_sync

    def held_call(name, *args):
        result = call(name, *args)
        if name == "fast":
            recorded.set()
            assert hold.wait(10), "the test never let the first reply through"
        return result
    monkeypatch.setattr(tools, "_call_peer_sync", held_call)
    out = _orchestrate_first()
    try:
        assert recorded.wait(10) and "FAST REPLY" in persisted
        wait_until(lambda: slow.sends, what="the slow peer's call in flight")
        slow.release.set()
        wait_until(lambda: "slow" in finished, what="the slow peer's reply to be handled")
    finally:
        slow.release.set()
        hold.set()
    wait_until(lambda: out, what="the tool's return")
    assert out == ["[first: fast]\nFAST REPLY"]
    assert finished["slow"] == tools.LATE_REPLY and "SLOW REPLY" not in persisted


class _HeldGate(tools._FanoutGate):
    """A fan-out gate the tool's own thread may close only once every worker has ended or a second
    peer was called: what a worker does right after handing over the first reply is decided first."""

    peers: tuple = ()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        lock, peers = self.lock, self.peers

        class Lock:
            def __enter__(self):
                if not threading.current_thread().name.startswith("a2a-fanout"):
                    wait_until(lambda: not _fanout_threads() or any(p.sends for p in peers[1:]),
                               what="the worker to end or call the queued peer")
                return lock.__enter__()

            def __exit__(self, *exc):
                return lock.__exit__(*exc)
        self.lock = Lock()


def test_blocking_first_starts_no_queued_call_after_the_first_success(monkeypatch, fast_and_slow):
    """One worker, two peers: the worker that delivers the first success takes no queued call, even
    before the tool's own thread acts."""
    fast, slow, persisted, _finished = fast_and_slow
    monkeypatch.setattr(tools, "_ORCHESTRATE_MAX_WORKERS", 1)
    monkeypatch.setattr(_HeldGate, "peers", (fast, slow))
    monkeypatch.setattr(tools, "_FanoutGate", _HeldGate)
    slow.release.set()  # were it called, it would answer at once
    out = _orchestrate_first()
    wait_until(lambda: out, what="the tool's return")
    wait_until(lambda: not _fanout_threads(), what="the fan-out's worker threads to end")
    assert out == ["[first: fast]\nFAST REPLY"]
    assert not slow.sends and "SLOW REPLY" not in persisted


# ── G2: the CancelTasks of a group are concurrent and off the caller's path ──

def _blocking_cancels(monkeypatch) -> tuple[list[tuple[str, str]], threading.Event]:
    """``tools._task_rpc`` whose CancelTask blocks until the event is set and fails for task-d; the list
    gets (task id, profile home) of each CancelTask as it starts. Other methods go through."""
    from hermes_constants import get_hermes_home
    started: list[tuple[str, str]] = []
    release = threading.Event()
    rpc = tools._task_rpc

    def task_rpc(method, target, *a, **k):
        if method != "CancelTask":
            return rpc(method, target, *a, **k)
        started.append((target["task_id"], str(get_hermes_home())))
        release.wait(10)
        if target["task_id"] == "task-d":
            raise OSError("peer d is down")
        return {}
    monkeypatch.setattr(tools, "_task_rpc", task_rpc)
    return started, release


def test_cancels_at_send_time_go_out_together_and_do_not_hold_the_tool(monkeypatch, peers, tmp_path, caplog):
    caplog.set_level(logging.DEBUG, logger="plugins.platforms.a2a.follower")
    a, b, c, d = peers("a", "b", "c", "d")
    a.answer_at_once = True
    _config(monkeypatch, [a, b, c, d])
    beta = tmp_path / "profile-beta"
    beta.mkdir()
    _start(FakeCtx(), home=beta)
    started, release = _blocking_cancels(monkeypatch)
    out = _in_thread(lambda: _in_home(beta, lambda: _orch({"mode": "first"})))
    try:
        wait_until(lambda: out and len(started) == 3, timeout=5,
                   what="the tool's return with every CancelTask under way at once")
    finally:
        release.set()
    assert "Selected reply of peer a" in out[0] and "were sent CancelTask" in out[0]
    assert sorted(started) == [(f"task-{n}", str(beta)) for n in "bcd"]  # each in the caller's profile
    wait_until(lambda: any("CancelTask of fan-out member task-d" in r.getMessage() and r.exc_info
                           for r in caplog.records), what="the failed CancelTask logged with its traceback")


def test_cancels_after_delivery_go_out_together_and_do_not_hold_it(monkeypatch, peers):
    a, b, c = peers("a", "b", "c")
    _config(monkeypatch, [a, b, c])
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=3600)  # no tick loop: the member's own follow thread delivers
    started, release = _blocking_cancels(monkeypatch)
    delivered: list[bool] = []
    deliver = fol._deliver_group
    monkeypatch.setattr(fol, "_deliver_group", lambda rec: delivered.append(deliver(rec)) or delivered[-1])
    _orch({"mode": "first"})
    a.state = protocol.STATE_COMPLETED
    try:
        wait_until(lambda: True in delivered and len(started) == 2, timeout=5,
                   what="the delivery done with both CancelTasks under way at once")
    finally:
        release.set()
    assert sorted(t for t, _home_ in started) == ["task-b", "task-c"] and len(ctx.calls) == 1
    assert "Selected reply of peer a" in ctx.calls[0]["content"]


# ── G3: the blocking fan-out sends the configured tenant ────────────────────

def test_blocking_fanout_sends_the_peers_tenant(monkeypatch, peers):
    a, b = peers("a", "b")
    cfg = {"a2a_agents": {"a": {"url": a.url, "capabilities": ["research"], "tenant": "acme"},
                          "b": {"url": b.url, "capabilities": ["research"]}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    out = tools.a2a_orchestrate({"capability": "research", "message": "go"})
    assert "REPLY OF A" in out and "REPLY OF B" in out
    assert a.sends[-1]["tenant"] == "acme" and "tenant" not in b.sends[-1]
