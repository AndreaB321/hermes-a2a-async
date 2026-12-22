"""The async result follower's upkeep of long-running records: the tick GetTasks only records whose
stream is silent or gone, concurrently and with a short timeout; a stream that stayed open resets the
resubscribe backoff; a record older than its peer's ``async_max_age`` is delivered once as lost and
its task is cancelled; the peer's progress is kept in the record of a running task."""

from __future__ import annotations

import contextvars
import json
import queue
import threading
import time

import pytest

from plugins.platforms.a2a import follower, protocol, tools
from tests.plugins import test_a2a_orchestrate_async as orch
from tests.plugins.test_a2a_async_client import SESSION_KEY, FakeCtx, _config, _home, _pending, _record, _start
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

TICK = 3600.0  # no tick loop: the tests tick


@pytest.fixture
def release():
    """Set at teardown: a stream a test holds open ends, so its follow thread does too."""
    event = threading.Event()
    yield event
    event.set()


def _keepalive(release: threading.Event):
    def stream(wfile):
        wfile.write(b": keepalive\n\n")
        release.wait(10)
    return stream


# ── the tick ────────────────────────────────────────────────────────────────

def test_tick_skips_get_task_while_the_stream_is_alive_and_polls_once_it_is_silent(monkeypatch, peer, release):
    _config(monkeypatch, peer.url)
    peer.on_stream = _keepalive(release)
    rec = _record(peer)
    now = [rec["created_at"]]
    fol = _start(FakeCtx(), poll_interval=TICK, clock=lambda: now[0])
    fol.add(rec)
    wait_until(lambda: follower._key(rec) in fol._activity, what="the stream's keepalive received")
    fol.tick()
    assert "GetTask" not in peer.methods
    now[0] += 2 * TICK + 1  # nothing received for two poll intervals
    fol.tick()
    assert peer.methods.count("GetTask") == 1


@pytest.mark.parametrize("change", ["removed", "moved"])
def test_live_stream_of_a_peer_removed_or_moved_in_the_config_is_lost_on_the_next_tick(monkeypatch, peer, release,
                                                                                         change):
    """The peer keeps the stream alive with keepalives; the operator then removes it from a2a_agents, or
    points it at another host: the next tick delivers the record once as lost, without a GetTask."""
    _config(monkeypatch, peer.url)
    peer.on_stream = _keepalive(release)
    rec = follower.new_record(peer="peer", rpc_url=peer.url, task_id=peer.task_id, context_id=peer.context_id,
                              tenant="", caller={"session_key": SESSION_KEY, "origin": None}, peer_url=peer.url)
    now = [rec["created_at"]]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    fol.add(rec)
    wait_until(lambda: follower._key(rec) in fol._activity, what="the stream's keepalive received")
    fol.tick()
    assert not ctx.calls
    peers = {} if change == "removed" else {"peer": {"url": peer.url.replace("127.0.0.1", "localhost"), "async": True}}
    cfg = {"a2a_agents": peers, "plugins": {"entries": {"platforms/a2a": {"allow_gateway_injection": True}}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    fol.tick()
    assert len(ctx.calls) == 1 and "GetTask" not in peer.methods
    content = ctx.calls[0]["content"]
    assert content.startswith("[A2A result] peer=peer task=task-1 context=ctx-1 state=lost\n\n")
    expected = "is no longer configured" if change == "removed" else "the endpoint of peer 'peer' changed in the config"
    assert expected in content
    fol.tick()
    assert len(ctx.calls) == 1
    assert not _pending(rec).exists() and _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists()


def test_tick_polls_a_record_whose_follow_thread_has_ended(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    fol = _start(FakeCtx(), poll_interval=TICK)

    def broken(rec):
        raise RuntimeError("stream code failed")

    monkeypatch.setattr(fol, "_subscribe", broken)
    fol.add(_record(peer))
    wait_until(lambda: not fol._followed, what="the follow thread ended")
    fol.tick()
    assert peer.methods.count("GetTask") == 1


def test_tick_polls_silent_records_concurrently_with_a_short_timeout(monkeypatch, peer, release):
    """Five records on a peer whose streams stay silent and whose GetTask hangs: the tick's polls are
    in flight at once (each waits for all the others), each with the 10 s timeout."""
    _config(monkeypatch, peer.url)
    peer.on_stream = lambda wfile: release.wait(10)
    n = 5
    fol = _start(FakeCtx(), poll_interval=TICK)
    for i in range(n):
        fol.add({**_record(peer), "task_id": f"task-{i}"})
    wait_until(lambda: peer.methods.count("SubscribeToTask") == n, what="every record's stream open")
    together = threading.Barrier(n, timeout=5)
    timeouts: list[float] = []

    def hanging(url, body, headers, timeout):
        timeouts.append(timeout)
        together.wait()
        task = protocol.build_task(body["params"]["id"], "ctx-1", protocol.STATE_WORKING, "")
        return protocol.jsonrpc_result(body["id"], task)

    monkeypatch.setattr(tools, "_http_post_json", hanging)
    fol.tick()
    assert not together.broken and timeouts == [10] * n


# ── progress in the record ──────────────────────────────────────────────────

def _progressing(steps: queue.Queue[str], rec_id: str):
    """A stream that writes each text of ``steps`` as a WORKING update ("" as a keepalive) until None."""
    def stream(wfile):
        while (text := steps.get(timeout=10)) is not None:
            update = protocol.status_update(rec_id, "ctx-1", protocol.STATE_WORKING, text)
            wfile.write(protocol.sse_data(update, "s").encode() if text else b": keepalive\n\n")
            wfile.flush()
    return stream


def _kept(rec: dict) -> str:
    return json.loads(_pending(rec).read_text(encoding="utf-8")).get("progress", "")


def test_the_latest_progress_is_kept_in_the_record_at_most_every_two_seconds(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    steps: queue.Queue = queue.Queue()
    peer.on_stream = _progressing(steps, peer.task_id)
    rec = _record(peer)
    now = [rec["created_at"] + 10]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    fol.add(rec)
    steps.put("reading the logs " + "x" * 600)
    wait_until(lambda: _kept(rec).startswith("reading the logs"), what="the first progress kept")
    assert len(_kept(rec)) == 500
    steps.put("checking the disks")
    wait_until(lambda: fol._progress.get(follower._key(rec)) == "checking the disks", what="the second one read")
    assert _kept(rec).startswith("reading the logs")  # too early for another write
    now[0] += 2
    steps.put("")
    wait_until(lambda: _kept(rec) == "checking the disks", what="the second one written on a keepalive")
    assert not ctx.calls
    peer.state = protocol.STATE_COMPLETED
    steps.put(None)
    wait_until(lambda: ctx.calls, what="the result delivered")
    assert "checking the disks" not in ctx.calls[0]["content"] and peer.reply in ctx.calls[0]["content"]
    wait_until(lambda: not fol._followed, what="the follow thread ended")
    assert fol._progress == {}


def test_progress_keeps_a_cancel_mark_made_by_another_process(monkeypatch, peer):
    """a2a_task_cancel in a process without the follower marks the file only; the canceled task is not injected."""
    _config(monkeypatch, peer.url)
    steps: queue.Queue = queue.Queue()
    peer.on_stream = _progressing(steps, peer.task_id)
    rec = _record(peer)
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK)
    fol.add(rec)
    path = _pending(rec)
    path.write_text(json.dumps({**json.loads(path.read_text(encoding="utf-8")), "caller_cancelled": True}), encoding="utf-8")
    steps.put("reading the logs")
    wait_until(lambda: _kept(rec) == "reading the logs", what="the progress kept")
    assert json.loads(path.read_text(encoding="utf-8"))["caller_cancelled"] is True
    fol._deliver(fol._records[follower._key(rec)], protocol.STATE_CANCELED, "")
    steps.put(None)
    assert not ctx.calls and not path.exists()


def test_progress_that_cannot_be_written_does_not_end_the_stream(monkeypatch, peer):
    _config(monkeypatch, peer.url)
    steps: queue.Queue = queue.Queue()
    peer.on_stream = _progressing(steps, peer.task_id)
    rec = _record(peer)
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK)
    fol.add(rec)
    real, refused = fol._write, []

    def full(record):
        if record.get("progress") and "result" not in record:
            refused.append(record["progress"])
            raise OSError(28, "No space left on device")
        real(record)

    monkeypatch.setattr(fol, "_write", full)
    steps.put("reading the logs")
    wait_until(lambda: refused, what="the write refused")
    peer.state = protocol.STATE_COMPLETED
    steps.put(None)
    wait_until(lambda: ctx.calls, what="the result delivered")
    assert peer.methods.count("SubscribeToTask") == 1 and "GetTask" not in peer.methods


@pytest.mark.parametrize("gone", ["delivered", "replaced"])
def test_late_progress_never_writes_a_record_that_is_no_longer_followed(monkeypatch, peer, gone):
    _config(monkeypatch, peer.url)
    fol = _start(FakeCtx(), poll_interval=TICK)
    rec = _record(peer)
    if gone == "delivered":
        fol._delivered.add(follower._key(rec))
    else:
        fol._records[follower._key(rec)] = dict(rec)
    fol._note_progress(rec, "late")
    assert not _pending(rec).exists()


@pytest.mark.parametrize("event", [
    None, [], {}, {"jsonrpc": "2.0", "error": {"code": 1}}, {"statusUpdate": {"status": "working"}},
    {"statusUpdate": {"status": {"state": "TASK_STATE_WORKING", "message": "text"}}},
    {"jsonrpc": "2.0", "result": {"statusUpdate": {"status": {
        "state": "TASK_STATE_COMPLETED", "message": {"parts": [{"text": "the answer"}]}}}}},
], ids=str)
def test_only_the_status_text_of_a_running_task_is_progress(event):
    assert follower._progress_text(event) == ""


# ── resubscribe backoff ─────────────────────────────────────────────────────

class _Waits(threading.Event):
    """A follower's stop event whose resubscribe waits (up to ``longest``) are recorded and return at once."""

    def __init__(self, longest: float):
        super().__init__()
        self.longest, self.backoffs = longest, []

    def wait(self, timeout=None):
        if timeout is not None and timeout <= self.longest:
            self.backoffs.append(timeout)
            return self.is_set()
        return super().wait(timeout)


def test_backoff_starts_again_after_a_stream_that_stayed_open(monkeypatch, peer):
    """Three streams dropped at once back off 1, 2, 4 s; the fourth stays open with keepalives for the
    longest backoff, so the wait after it is 1 s again, not 8 s."""
    _config(monkeypatch, peer.url)
    rec = _record(peer)
    now = [rec["created_at"]]
    subscribed: list[int] = []

    def on_subscribe():
        subscribed.append(1)
        if len(subscribed) == 5:
            peer.state = protocol.STATE_COMPLETED

    def on_stream(wfile):
        if len(subscribed) == 4:
            wfile.write(b": keepalive\n\n")
            now[0] += 31

    peer.on_subscribe, peer.on_stream = on_subscribe, on_stream
    ctx = FakeCtx()
    fol = follower.ResultFollower(_home(), contextvars.copy_context(), ctx, poll_interval=TICK, max_backoff=30.0,
                                  clock=lambda: now[0])
    fol._stop = waits = _Waits(30.0)
    fol.start()
    try:
        fol.add(rec)
        wait_until(lambda: ctx.calls, what="the result streamed on the fifth subscription")
    finally:
        fol.stop()
    assert waits.backoffs == [1.0, 2.0, 4.0, 1.0]


# ── max age ─────────────────────────────────────────────────────────────────

def test_record_past_its_max_age_is_delivered_once_as_lost_and_cancelled(monkeypatch, peer, release):
    """The peer keeps the task working (live stream, keepalives): at 24 h the record is delivered once
    as lost and CancelTask is sent; a real result streamed afterwards is not delivered."""
    _config(monkeypatch, peer.url)
    peer.on_stream = _keepalive(release)
    rec = _record(peer)
    now = [rec["created_at"] + follower.ASYNC_MAX_AGE - 1]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    fol.add(rec)
    wait_until(lambda: "SubscribeToTask" in peer.methods, what="the record's stream open")
    fol.tick()
    assert not ctx.calls and "CancelTask" not in peer.methods
    now[0] += 1
    fol.tick()
    assert len(ctx.calls) == 1 and ctx.calls[0]["session_key"] == SESSION_KEY
    text = ctx.calls[0]["content"]
    assert text.startswith("[A2A result] peer=peer task=task-1 context=ctx-1 state=lost\n\n")
    assert "no result after waiting 24 h (the limit for this peer is 24 h" in text
    assert "asked the peer to cancel the task" in text
    assert peer.methods.count("CancelTask") == 1
    peer.state = protocol.STATE_COMPLETED  # the stream now ends with the real result
    release.set()
    wait_until(lambda: not fol._followed, what="the follow thread ended")
    fol.tick()
    assert len(ctx.calls) == 1 and peer.methods.count("CancelTask") == 1
    assert not _pending(rec).exists() and _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists()


def test_real_result_arriving_while_the_record_expires_is_delivered_once(monkeypatch, peer, release):
    """The tick finds the record past its max age; before it gives it up, the stream delivers the real
    result: that one is injected, the expiry injects nothing and cancels nothing."""
    _config(monkeypatch, peer.url)
    load = tools._load_config
    ctx = FakeCtx()
    armed, held = threading.Event(), []

    def config():
        if armed.is_set() and not held:  # the tick reading the peer's max age
            held.append(True)
            peer.state = protocol.STATE_COMPLETED
            release.set()  # the stream sends the result now...
            ctx.injected.wait(10)  # ...and the tick goes on once it is injected
        return load()

    monkeypatch.setattr(tools, "_load_config", config)
    peer.on_stream = _keepalive(release)
    rec = _record(peer)
    now = [rec["created_at"] + follower.ASYNC_MAX_AGE]
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    fol.add(rec)
    wait_until(lambda: "SubscribeToTask" in peer.methods, what="the record's stream open")
    armed.set()
    fol.tick()
    assert held and len(ctx.calls) == 1
    assert "state=completed" in ctx.calls[0]["content"] and "FULL REPLY TEXT" in ctx.calls[0]["content"]
    fol.tick()
    assert len(ctx.calls) == 1 and "CancelTask" not in peer.methods


def _expiry_claims_first(fol: follower.ResultFollower, task_id: str) -> threading.Event:
    """Order the race on ``task_id``: its real result (follow thread) waits, on its way to ``_deliver``,
    until the expiry has claimed the record; the expiry's own ``_deliver`` then waits until the real one
    is done. Returns the event set once the real result is waiting."""
    real, arrived, claimed, done = fol._deliver, threading.Event(), threading.Event(), threading.Event()

    def deliver(rec, state, text):
        if rec["task_id"] != task_id:
            return real(rec, state, text)
        if state == follower._LOST:  # ``_expire``, after claiming the record
            claimed.set()
            done.wait(10)
            return real(rec, state, text)
        arrived.set()
        claimed.wait(10)
        try:
            return real(rec, state, text)
        finally:
            done.set()

    fol._deliver = deliver
    return arrived


def _logged(context_id: str) -> list[str]:
    return [e["text"] for e in protocol.load_conversation(context_id) if e["role"] == "agent"]


def test_expiry_claiming_before_a_real_result_delivers_once_and_logs_what_it_injects(monkeypatch, peer, release):
    """The tick gives the record up while the stream's real result is on its way to delivery, and the
    real result's thread delivers first: one message, and the conversation log holds the injected
    outcome (lost), not the real reply."""
    _config(monkeypatch, peer.url)
    peer.on_stream = _keepalive(release)
    rec = _record(peer)
    now = [rec["created_at"] + follower.ASYNC_MAX_AGE - 1]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    arrived = _expiry_claims_first(fol, rec["task_id"])
    fol.add(rec)
    wait_until(lambda: "SubscribeToTask" in peer.methods, what="the record's stream open")
    peer.state = protocol.STATE_COMPLETED
    release.set()
    wait_until(arrived.is_set, what="the streamed result on its way to delivery")
    now[0] += 1
    fol.tick()
    assert len(ctx.calls) == 1
    head, body = ctx.calls[0]["content"].split("\n\n", 1)
    assert head.endswith("state=lost") and body.startswith("lost: no result after waiting 24 h")
    assert _logged("ctx-1") == [body]
    fol.tick()
    assert len(ctx.calls) == 1 and _logged("ctx-1") == [body]


def test_expiry_claiming_a_member_before_its_real_result_logs_what_the_group_injects(monkeypatch, group_peers):
    """The same race on a fan-out member: the combined message and the member's conversation log agree."""
    a, b = group_peers("a", "b")
    orch._config(monkeypatch, [a, b])
    now = [time.time()]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    arrived = _expiry_claims_first(fol, b.task_id)
    orch._orch({})
    a.state = protocol.STATE_COMPLETED
    wait_until(lambda: orch._result_kept(a), what="member a's result kept in its record file")
    now[0] = max(r["created_at"] for r in orch._files()) + follower.ASYNC_MAX_AGE
    b.state = protocol.STATE_COMPLETED
    wait_until(arrived.is_set, what="member b's real result on its way to delivery")
    fol.tick()
    assert len(ctx.calls) == 1
    text = ctx.calls[0]["content"]
    assert "--- peer=b task=task-b context=ctx-b state=lost ---\nlost: no result after waiting 24 h" in text
    assert "REPLY OF B" not in text
    logged = _logged("ctx-b")
    assert len(logged) == 1 and logged[0].startswith("lost: no result after waiting 24 h") and logged[0] in text


@pytest.fixture
def group_peers():
    made: list[orch.GroupPeer] = []
    yield lambda *names: made.extend(orch.GroupPeer(name) for name in names) or made
    for p in made:
        p.close()


def test_all_mode_group_with_an_expired_member_delivers(monkeypatch, group_peers):
    a, b = group_peers("a", "b")
    orch._config(monkeypatch, [a, b])
    now = [time.time()]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    orch._orch({})
    a.state = protocol.STATE_COMPLETED
    wait_until(lambda: orch._result_kept(a), what="member a's result kept in its record file")
    fol.tick()
    assert not ctx.calls  # b still works
    now[0] = max(r["created_at"] for r in orch._files()) + follower.ASYNC_MAX_AGE
    fol.tick()
    assert len(ctx.calls) == 1
    text = ctx.calls[0]["content"]
    assert " mode=all capability=research peers=2\n\n" in text and "REPLY OF A" in text
    assert "--- peer=b task=task-b context=ctx-b state=lost ---\nlost: no result after waiting 24 h" in text
    assert b.cancels == ["task-b"] and not a.cancels
    fol.tick()
    assert len(ctx.calls) == 1 and not orch._files()


def test_peer_async_max_age_applies_to_a_record_left_on_disk(monkeypatch, peer):
    """A record a previous run left: its age comes from the file, its limit from the peer's config."""
    cfg = {"a2a_agents": {"peer": {"url": peer.url, "async": True, "async_max_age": 600}},
           "plugins": {"entries": {"platforms/a2a": {"allow_gateway_injection": True}}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    rec = {**_record(peer), "attempts": 0}
    _pending(rec).parent.mkdir(parents=True, exist_ok=True)
    _pending(rec).write_text(json.dumps(rec))
    now = [rec["created_at"] + 599]
    ctx = FakeCtx()
    fol = _start(ctx, poll_interval=TICK, clock=lambda: now[0])
    wait_until(lambda: "SubscribeToTask" in peer.methods, what="the record loaded and followed")
    fol.tick()
    assert not ctx.calls
    now[0] += 1
    fol.tick()
    assert len(ctx.calls) == 1
    assert "no result after waiting 10 min (the limit for this peer is 10 min" in ctx.calls[0]["content"]
