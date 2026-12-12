"""Chained async A2A calls (A -> B -> C): B's turn serving A's async task calls C async. B's reply
then is progress while the call is outstanding; C's result is injected into B's session, and the reply
of that turn completes A's task. Calls of a task that ended (cancel, failure, restart) are retired and
cancelled at their peers, never delivered; authorization and chain depth are checked up front."""

from __future__ import annotations

import inspect
import json
import time

import pytest

from gateway.config import GatewayConfig
from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome
from gateway.run import GatewayRunner
from gateway.session_identity import replace_source
from plugins.platforms.a2a import chain, follower, protocol, resume, tools
from tests.plugins import test_a2a_background_wait as bw
from tests.plugins.test_a2a_async_client import FakeCtx, FakePeer, _in_home, _start
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


class Runner:
    """Stand-in for the gateway runner's injection authorization (``GatewayRunner._plugin_injection_authorized``)."""

    def __init__(self, allowed: bool = True):
        self.allowed, self.sources, self.running = allowed, [], set()

    def _plugin_injection_authorized(self, source, *, plugin_id: str, target: str) -> bool:
        self.sources.append(source)
        return self.allowed

    def _profile_name_for_source(self, source, adapter_profile=None):  # build_source asks the real runner
        return adapter_profile

    def _is_session_running(self, session_key: str) -> bool:  # GatewayRunner's running-turn slot
        return session_key in self.running


def _harness(monkeypatch, peers: dict, *, ctx: FakeCtx | None = None, allowed: bool = True):
    """Agent B: a live adapter whose turns the test plays, its follower injecting into ``ctx``; peers
    by name (C is ``peer``); CancelTask to peers recorded in ``cancels``."""
    adapter, url, seen = bw._adapter(monkeypatch)
    adapter.gateway_runner = Runner(allowed)
    agents = {"b": {"url": url}, **{name: {"url": p.url, "async": True} for name, p in peers.items()}}
    cfg = {"a2a_agents": agents, "plugins": {"entries": {"platforms/a2a": {"allow_gateway_injection": True}}}}
    monkeypatch.setattr(tools, "_load_config", lambda: cfg)
    ctx = ctx or FakeCtx()
    follower.register_context(ctx)
    cancels: list = []
    monkeypatch.setattr(tools, "_task_rpc", lambda method, target, *a, **k: cancels.append((method, target["task_id"])) or {})
    return adapter, url, seen, ctx, cancels


def _send(url: str, text: str = "ask C", metadata: dict | None = None) -> dict:
    msg = protocol.text_message(protocol.ROLE_USER, text)
    if metadata is not None:
        msg["metadata"] = metadata
    return protocol.unwrap_send_message_response(bw._rpc(url, "SendMessage", {
        "message": msg, "configuration": {"returnImmediately": True}})["result"])


def _dispatched(adapter, seen, n: int = 1):
    """The n-th dispatched turn's event and session key (a known key, as ``bw._start`` sets it)."""
    wait_until(lambda: len(seen) >= n, what="the task's turn to be dispatched")
    event = seen[n - 1]
    key = f"a2a-chain-session-{n}"
    task_id = resume.task_of(event.message_id)  # a resumed turn has its own message id
    adapter._task_sessions[task_id] = key
    ctx_id, _old, started = adapter._async_tasks[task_id]
    adapter._async_tasks[task_id] = (ctx_id, key, started)
    return event, key


def _b_call(event, key: str, agent: str = "peer", **args) -> str:
    """``a2a_call`` from B's turn: the session env the gateway sets for that turn."""
    from gateway.session_context import clear_session_vars, set_session_vars
    tokens = set_session_vars(platform="a2a", chat_id=event.source.chat_id, chat_type="dm",
                              user_id=event.source.user_id, user_name=event.source.user_id, session_key=key)
    try:
        return tools.a2a_call({"agent": agent, "message": "C, what is the answer?", "wait": False, **args})
    finally:
        clear_session_vars(tokens)


def _injected_event(event, ctx: FakeCtx, n: int, *, plugin_id: str = FakeCtx.plugin_id) -> MessageEvent:
    """The event the gateway builds for the n-th injected result with no session authority: internal,
    no message id, the injection marker (as ``GatewayRunner._dispatch_plugin_message_injection``)."""
    return MessageEvent(text=ctx.calls[n - 1]["content"], message_type=MessageType.TEXT, source=event.source,
                        internal=True, allow_gateway_control=False, metadata={
                            "hermes_plugin_id": plugin_id, "hermes_plugin_injection": True,
                            "gateway_session_key": ctx.calls[n - 1]["session_key"]})


def _injected_turn(adapter, event, key: str, ctx: FakeCtx, n: int, reply: str) -> None:
    """The turn the gateway runs for the n-th injected result: B's reply, anchored to no event."""
    bw._turn(adapter, _injected_event(event, ctx, n), key, reply, reply_to=None, running=True)


def _identity(plugin_id: str, session_key: str) -> str:
    """The producer identity ``GatewayRunner._admit_plugin_injection`` gives an injected turn."""
    import uuid
    from gateway.run_plugin_injection import _PLUGIN_PRODUCER
    return json.dumps([_PLUGIN_PRODUCER, plugin_id, session_key, uuid.uuid4().hex], separators=(",", ":"))


def _authority_event(event, ctx: FakeCtx, n: int, *, plugin_id: str = FakeCtx.plugin_id,
                     session_key: str | None = None) -> MessageEvent:
    """The event the session authority runs for the n-th injected result: internal, its id the producer
    identity, the session metadata (``_admit_plugin_injection``; restored by ``restore_local_automation``)."""
    key = ctx.calls[n - 1]["session_key"]
    return MessageEvent(text=ctx.calls[n - 1]["content"], message_type=MessageType.TEXT, source=event.source,
                        internal=True, allow_gateway_control=False,
                        message_id=_identity(plugin_id, key if session_key is None else session_key),
                        metadata={"gateway_session_key": key, "gateway_session_id": "sid-" + key})


def _authority_turn(adapter, event, key: str, ctx: FakeCtx, n: int, reply: str, **identity) -> None:
    """The result turn as the session authority runs it: no adapter guard, no ``on_processing_complete``;
    its reply goes out through the gateway's own ``deliver_response`` (send anchored to nothing)."""
    from gateway.session_ingress import deliver_response
    turn = _authority_event(event, ctx, n, **identity)
    assert bw._on_loop(adapter, deliver_response(adapter, turn, key, reply)) is True


def _lane_turn(lane: str):
    """The result-turn player of ``lane``: ``fallback`` (no session authority) or ``authority``."""
    return _injected_turn if lane == "fallback" else _authority_turn


LANES = pytest.mark.parametrize("lane", ["fallback", "authority"])


def _finish(peer: FakePeer, reply: str, state: str = protocol.STATE_COMPLETED) -> None:
    peer.reply, peer.state = reply, state


def _state(url: str, task_id: str) -> str:
    return bw._get_task(url, task_id)["status"]["state"]


@LANES
def test_full_chain_a_gets_one_result_written_after_cs(monkeypatch, peer, tmp_path, lane):
    """A follows B's task; B calls C async and replies interim (progress, not completion); C's result is
    injected into B's session once; that turn's reply completes A's task, and A gets only that. On both
    lanes the gateway runs that turn by (with a session authority: no guard, no processing end)."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})
    ctx_a = FakeCtx()
    home_a = tmp_path / "home-a"
    home_a.mkdir()

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        out = _b_call(event, key)
        assert "accepted" in out, out
        assert peer.sends[0]["message"]["metadata"] == {chain.HOP_KEY: 1}
        rec = follower.list_records()[0]
        assert rec["inbound"] == {"task_id": task["id"], "context_id": event.source.chat_id, "session_key": key,
                                  "peer": event.source.user_id}
        assert rec["hop"] == 1 and adapter.gateway_runner.sources[0].user_id == event.source.user_id

        bw._turn(adapter, event, key, "asked C; waiting", reply_to=event.message_id, running=True)
        got = bw._get_task(url, task["id"])
        assert got["status"]["state"] == protocol.STATE_WORKING
        assert bw._status_text(got) == chain.WAITING_PREFIX + "asked C; waiting"

        fol_a = _start(ctx_a, home=home_a)
        _in_home(home_a, lambda: fol_a.add(follower.new_record(
            peer="b", rpc_url=url.rstrip("/"), task_id=task["id"], context_id=event.source.chat_id, tenant="",
            caller={"session_key": "a-session", "origin": None})))
        fol_a.tick()
        assert not ctx_a.calls

        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected into B's session")
        assert ctx.calls[0]["session_key"] == key and "C SAYS 42" in ctx.calls[0]["content"]
        _lane_turn(lane)(adapter, event, key, ctx, 1, "FINAL: C said 42")
        done = bw._wait_terminal(url, task["id"])
        wait_until(lambda: ctx_a.calls, what="B's final reply delivered to A")
        fol_a.tick()
        return done

    done = bw._live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(done["artifacts"][0]) == "FINAL: C said 42"
    assert len(ctx.calls) == 1 and len(ctx_a.calls) == 1
    assert "FINAL: C said 42" in ctx_a.calls[0]["content"] and "asked C; waiting" not in ctx_a.calls[0]["content"]


def test_blocking_inbound_task_keeps_calls_blocking_with_the_old_note(monkeypatch, peer):
    adapter, _url, _seen, _ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        event = MessageEvent(text="x", message_type=MessageType.TEXT, message_id="t",
                             source=adapter.build_source(chat_id="ctx-blocking", chat_type="dm", user_id="a"))
        return _b_call(event, "blocking-session")

    out = bw._live(adapter, flow)
    assert tools._BLOCKING_NO_WAKE in out and "FULL REPLY TEXT" in out
    assert "returnImmediately" not in json.dumps(peer.sends[0]) and not follower.list_records()


def test_peer_not_authorized_for_injected_turns_runs_blocking(monkeypatch, peer):
    adapter, url, seen, _ctx, _ = _harness(monkeypatch, {"peer": peer}, allowed=False)

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        return task, _b_call(event, key)

    _task, out = bw._live(adapter, flow)
    assert "A2A_ALLOWED_USERS" in out and "FULL REPLY TEXT" in out
    assert "returnImmediately" not in json.dumps(peer.sends[0]) and not follower.list_records()


def test_real_runner_still_has_the_authorization_predicate_the_pre_check_calls():
    """Fails when core renames or reshapes what ``chain.route`` asks the gateway runner."""
    assert {"source", "plugin_id", "target"} <= set(inspect.signature(GatewayRunner._plugin_injection_authorized).parameters)


def test_real_runner_decides_the_chain_checks_as_it_decides_the_injected_turn(monkeypatch, tmp_path):
    """With the real runner and A2A_ALLOWED_USERS, the check ``chain`` makes (before the call and at
    delivery) and the one the dispatch of the injected turn makes (its session origin, restored) agree."""
    import contextvars
    from types import SimpleNamespace

    monkeypatch.setenv("A2A_ALLOWED_USERS", "alice")
    for var in ("A2A_ALLOW_ALL_USERS", "GATEWAY_ALLOWED_USERS", "GATEWAY_ALLOW_ALL_USERS"):
        monkeypatch.delenv(var, raising=False)
    runner = GatewayRunner.__new__(GatewayRunner)
    runner.config, runner.adapters = GatewayConfig(), {}
    adapter, _url, _seen = bw._adapter(monkeypatch)
    adapter.gateway_runner = runner
    runner.adapters[adapter.platform] = adapter
    fol = follower.ResultFollower(tmp_path, contextvars.copy_context(), FakeCtx())
    for peer, allowed in (("alice", True), ("mallory", False)):
        source = adapter.build_source(chat_id="ctx-1", chat_name=f"a2a:{peer}", chat_type="dm", user_id=peer,
                                      user_name=peer)
        restored = replace_source(runner._restored_source(SimpleNamespace(origin=source, transport_profile=None)))
        at_dispatch = runner._plugin_injection_authorized(restored, plugin_id=FakeCtx.plugin_id, target="dispatch")
        assert chain._result_turn_authorized(adapter, fol, "ctx-1", peer, "chain") is allowed
        assert at_dispatch is allowed


@pytest.mark.parametrize("outcome", ["failed", "lost"])
def test_c_failing_or_lost_reaches_bs_turn(monkeypatch, peer, outcome):
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        if outcome == "failed":
            _finish(peer, "", protocol.STATE_FAILED)
        else:
            peer.not_found = True
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's outcome injected into B's session")
        assert _state(url, task["id"]) == protocol.STATE_WORKING
        _injected_turn(adapter, event, key, ctx, 1, f"C {outcome}; sorry")
        return bw._wait_terminal(url, task["id"])

    done = bw._live(adapter, flow)
    assert f"state={outcome}" in ctx.calls[0]["content"]
    assert protocol.extract_text(done["artifacts"][0]) == f"C {outcome}; sorry"


def test_cancel_of_bs_task_cancels_c_and_delivers_nothing(monkeypatch, peer):
    adapter, url, seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        assert bw._rpc(url, "CancelTask", {"id": task["id"]})["result"]["status"]["state"] == protocol.STATE_CANCELED
        wait_until(lambda: cancels, what="CancelTask sent to C")
        _finish(peer, "TOO LATE")
        adapter._follower.tick()

    bw._live(adapter, flow)
    assert cancels == [("CancelTask", peer.task_id)] and not ctx.calls
    assert not follower.list_records() and follower.find_delivered(peer.task_id)


def test_task_ended_while_c_runs_cancels_c(monkeypatch, peer):
    adapter, url, seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        adapter._resolve_task(event.message_id, protocol.STATE_FAILED, "[agent processing failed]")
        wait_until(lambda: cancels, what="CancelTask sent to C")
        _finish(peer, "TOO LATE")
        adapter._follower.tick()

    bw._live(adapter, flow)
    assert cancels == [("CancelTask", peer.task_id)] and not ctx.calls and not follower.list_records()


def test_result_for_an_ended_inbound_task_is_retired_not_injected(monkeypatch, peer):
    """The delivery itself checks the inbound task (the end-of-task sweep may have missed the call):
    nothing is injected, the record becomes a tombstone, and C (input-required: still open) is cancelled."""
    adapter, url, seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})
    monkeypatch.setattr(chain, "task_ended", lambda *_a: None)

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        adapter._resolve_task(event.message_id, protocol.STATE_FAILED, "[agent processing failed]")
        wait_until(lambda: not adapter.open_async_task(task_id=event.message_id), what="B's task to end")
        _finish(peer, "", protocol.STATE_INPUT_REQUIRED)
        adapter._follower.tick()
        wait_until(lambda: cancels, what="CancelTask sent to C")

    bw._live(adapter, flow)
    assert not ctx.calls and cancels == [("CancelTask", peer.task_id)]
    assert not follower.list_records() and follower.find_delivered(peer.task_id)


def test_refused_injection_is_retried_and_delivered_once(monkeypatch, peer):
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer}, ctx=FakeCtx(results=[False]))

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        _finish(peer, "C SAYS 42")
        fol = adapter._follower
        # The stream sees the result (the tick leaves a task with a live stream to it); the tick retries.
        wait_until(lambda: ctx.calls, what="the first, refused injection")
        fol.tick()
        wait_until(lambda: ctx.injected.is_set(), what="the retried injection to be accepted")
        fol.tick()
        fol.tick()

    bw._live(adapter, flow)
    assert len(ctx.calls) == 2 and all("C SAYS 42" in c["content"] for c in ctx.calls)


def test_injection_waits_while_bs_session_runs_a_turn(monkeypatch, peer):
    """C answers before B's turn ended: the result waits, so B's reply still sees the call outstanding."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        adapter._active_sessions[key] = __import__("asyncio").Event()  # the gateway holds it for the whole turn
        assert "accepted" in _b_call(event, key)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        assert not ctx.calls
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)  # guard still held
        adapter._active_sessions.pop(key, None)
        assert _state(url, task["id"]) == protocol.STATE_WORKING
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected after B's turn")

    bw._live(adapter, flow)
    assert len(ctx.calls) == 1


def test_restart_retires_calls_of_lost_inbound_tasks(monkeypatch, peer):
    """connect() retires, before the follower runs, every call whose inbound task this process does not
    serve (a restart failed it): cancelled at the peer, never injected. A plain record is kept."""
    import contextvars

    from hermes_constants import get_hermes_home

    adapter, _url, _seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})
    lost = follower.new_record(peer="peer", rpc_url=peer.url, task_id=peer.task_id, context_id="c1", tenant="",
                               caller={"session_key": "s", "origin": None, "hop": 1,
                                       "inbound": {"task_id": "gone", "context_id": "x", "session_key": "s"}})
    plain = follower.new_record(peer="peer", rpc_url=peer.url, task_id="task-plain", context_id="c2", tenant="",
                                caller={"session_key": "s", "origin": None})
    writer = follower.ResultFollower(get_hermes_home(), contextvars.copy_context(), ctx)  # as a stopped gateway left them
    writer._write(lost)
    writer._write(plain)

    def flow():
        wait_until(lambda: cancels, what="CancelTask of the retired call")
        return [r["task_id"] for r in follower.list_records()]

    assert bw._live(adapter, flow) == ["task-plain"] and cancels == [("CancelTask", peer.task_id)]
    assert follower.find_delivered(peer.task_id) and not ctx.calls


@LANES
def test_task_completes_only_after_both_outstanding_calls(monkeypatch, peer, lane):
    peer2 = FakePeer()
    peer2.task_id = "task-2"
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer, "peer2": peer2})
    try:
        def flow():
            task = _send(url)
            event, key = _dispatched(adapter, seen)
            assert "accepted" in _b_call(event, key) and "accepted" in _b_call(event, key, agent="peer2")
            bw._turn(adapter, event, key, "asked both", reply_to=event.message_id, running=False)
            _finish(peer, "ONE")
            adapter._follower.tick()
            wait_until(lambda: ctx.calls, what="the first result")
            _lane_turn(lane)(adapter, event, key, ctx, 1, "got ONE")
            first = bw._get_task(url, task["id"])
            _finish(peer2, "TWO")
            adapter._follower.tick()
            wait_until(lambda: len(ctx.calls) == 2, what="the second result")
            _lane_turn(lane)(adapter, event, key, ctx, 2, "got ONE and TWO")
            return first, bw._wait_terminal(url, task["id"])

        first, done = bw._live(adapter, flow)
    finally:
        peer2.close()
    assert first["status"]["state"] == protocol.STATE_WORKING
    assert bw._status_text(first) == chain.WAITING_PREFIX + "got ONE"
    assert protocol.extract_text(done["artifacts"][0]) == "got ONE and TWO"


def test_settle_rule_waits_for_calls_then_closes_and_watchdog_leaves_it(monkeypatch, peer):
    import plugins.platforms.a2a.adapter as mod

    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        monkeypatch.setattr(mod, "_orphan_timeout", lambda: 0.0)
        wait_until(lambda: time.time() > adapter._async_tasks[task["id"]][2], what="the task to pass the zero timeout")
        assert adapter._fail_orphans_once() == []
        t0 = 1_000_000.0
        assert adapter._settle_background_once(now=t0) == []
        assert adapter._settle_background_once(now=t0 + 5000) == []  # the call is outstanding: no clock
        assert _state(url, task["id"]) == protocol.STATE_WORKING
        _finish(peer, "C SAYS 42")
        fol = adapter._follower
        fol.tick()
        wait_until(lambda: ctx.calls, what="C's result injected")
        assert adapter._settle_background_once(now=t0 + 5500) == []  # its result turn is in flight: no clock
        assert adapter._settle_background_once(now=t0 + 5500 + 600) == []
        fol._in_flight[task["id"]] -= follower.RESULT_TURN_TIMEOUT + 1  # that turn's end is never seen
        assert adapter._settle_background_once(now=t0 + 6000) == []  # first sight with no call
        assert adapter._settle_background_once(now=t0 + 6000 + 600) == [task["id"]]
        return bw._wait_terminal(url, task["id"])

    done = bw._live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_FAILED  # not COMPLETED with the interim "asked C"
    assert bw._status_text(done) == chain.NO_REPLY_AFTER_RESULT


@pytest.mark.parametrize(("hop", "async_call"), [(2, True), (3, False), (99, False)])
def test_hop_limit(monkeypatch, peer, hop, async_call):
    adapter, url, seen, _ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        _send(url, metadata={chain.HOP_KEY: hop})
        event, key = _dispatched(adapter, seen)
        return _b_call(event, key)

    out = bw._live(adapter, flow)
    if async_call:
        assert "accepted" in out and peer.sends[0]["message"]["metadata"] == {chain.HOP_KEY: hop + 1}
    else:
        assert "async A2A hops deep" in out and "FULL REPLY TEXT" in out and not follower.list_records()


@pytest.mark.parametrize(("raw", "hop"), [(None, 0), ("x", 0), (True, 0), (-4, 0), (2, 2), ("3", 3),
                                          (10**9, 16), (float("inf"), 0), ([1], 0)])
def test_peer_supplied_hop_is_clamped(raw, hop):
    meta = {} if raw is None else {chain.HOP_KEY: raw}
    assert chain.read_hop({"message": {"metadata": meta}}) == hop
    assert chain.read_hop({"message": "junk"}) == 0


def test_record_without_inbound_is_delivered_as_before(monkeypatch, peer):
    ctx = FakeCtx()
    monkeypatch.setattr(tools, "_load_config", lambda: {"a2a_agents": {"peer": {"url": peer.url, "async": True}}})
    fol = _start(ctx)
    fol.add(follower.new_record(peer="peer", rpc_url=peer.url, task_id=peer.task_id, context_id=peer.context_id,
                                tenant="", caller={"session_key": "s", "origin": None}))
    _finish(peer, "PLAIN")
    fol.tick()
    wait_until(lambda: ctx.calls, what="the plain result injected")
    assert "inbound" not in follower.find_delivered(peer.task_id)[0] and "PLAIN" in ctx.calls[0]["content"]


@LANES
def test_two_results_in_one_tick_run_one_result_turn_at_a_time(monkeypatch, peer, lane):
    """C and D end together: one result turn at a time; A's task completes only after both, with the
    reply to the second, which is injected as soon as the first turn's reply is in (no timeout)."""
    peer2 = FakePeer()
    peer2.task_id = "task-2"
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer, "peer2": peer2})
    try:
        def flow():
            task = _send(url)
            event, key = _dispatched(adapter, seen)
            assert "accepted" in _b_call(event, key) and "accepted" in _b_call(event, key, agent="peer2")
            bw._turn(adapter, event, key, "asked both", reply_to=event.message_id, running=False)
            _finish(peer, "ONE")
            _finish(peer2, "TWO")
            fol = adapter._follower
            fol.tick()
            wait_until(lambda: ctx.calls, what="the first result")
            fol.tick()
            assert len(ctx.calls) == 1 and chain.outstanding(adapter, task["id"]) == 2
            _lane_turn(lane)(adapter, event, key, ctx, 1, "got the first")
            first = bw._get_task(url, task["id"])
            fol.tick()
            wait_until(lambda: len(ctx.calls) == 2, what="the second result")
            _lane_turn(lane)(adapter, event, key, ctx, 2, "got both")
            return first, bw._wait_terminal(url, task["id"])

        first, done = bw._live(adapter, flow)
    finally:
        peer2.close()
    assert first["status"]["state"] == protocol.STATE_WORKING
    assert bw._status_text(first) == chain.WAITING_PREFIX + "got the first"
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(done["artifacts"][0]) == "got both"
    assert sorted("ONE" in c["content"] for c in ctx.calls) == [False, True]


def test_in_flight_result_is_cleared_at_task_end_and_by_the_timeout(tmp_path):
    """A result turn whose end is never seen stops counting after RESULT_TURN_TIMEOUT (logged, the task
    marked lapsed); the end of the inbound task clears what is left."""
    import contextvars
    from types import SimpleNamespace

    fol = follower.ResultFollower(tmp_path, contextvars.copy_context(), FakeCtx())
    owner = SimpleNamespace(_follower=fol)
    fol._in_flight["t-old"] = fol.clock() - follower.RESULT_TURN_TIMEOUT - 1
    fol._in_flight["t-live"] = fol.clock()
    assert chain.outstanding(owner, "t-old") == 0 and chain.lapsed(owner, "t-old")
    assert chain.outstanding(owner, "t-live") == 1 and not chain.lapsed(owner, "t-live")
    chain.task_ended(owner, "t-old")
    chain.task_ended(owner, "t-live")
    assert fol._in_flight == {} and fol._lapsed == set() and chain.outstanding(owner, "t-live") == 0


@pytest.mark.parametrize("outcome", [ProcessingOutcome.FAILURE, ProcessingOutcome.SUCCESS], ids=["failure", "empty"])
def test_result_turn_without_a_reply_fails_the_task(monkeypatch, peer, outcome):
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C; waiting", reply_to=event.message_id, running=False)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected")
        bw._on_loop(adapter, adapter.on_processing_complete(_injected_event(event, ctx, 1), outcome))
        return bw._wait_terminal(url, task["id"])

    done = bw._live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_FAILED
    assert bw._status_text(done) == chain.NO_REPLY_AFTER_RESULT


def test_result_turn_without_a_reply_leaves_a_task_with_its_own_process_waiting(monkeypatch, peer):
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._background_process(monkeypatch, key)
        bw._turn(adapter, event, key, "asked C; running a job", reply_to=event.message_id, running=False)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected")
        bw._on_loop(adapter, adapter.on_processing_complete(_injected_event(event, ctx, 1), ProcessingOutcome.FAILURE))
        assert chain.outstanding(adapter, task["id"]) == 0
        return bw._get_task(url, task["id"])

    got = bw._live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_WORKING
    assert bw._status_text(got) == "waiting for background process: asked C; running a job"


def _audit() -> list[dict]:
    from hermes_constants import get_hermes_home
    path = get_hermes_home() / "a2a_audit.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


def test_result_turn_no_longer_authorized_retires_the_call_and_fails_the_task(monkeypatch, peer):
    adapter, url, seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C; waiting", reply_to=event.message_id, running=False)
        adapter.gateway_runner.allowed = False  # the peer left A2A_ALLOWED_USERS meanwhile
        _finish(peer, "", protocol.STATE_INPUT_REQUIRED)
        adapter._follower.tick()
        wait_until(lambda: cancels, what="CancelTask sent to C")
        return task, bw._wait_terminal(url, task["id"])

    task, done = bw._live(adapter, flow)
    assert not ctx.calls and cancels == [("CancelTask", peer.task_id)]
    assert not follower.list_records() and follower.find_delivered(peer.task_id)
    assert done["status"]["state"] == protocol.STATE_FAILED and "A2A_ALLOWED_USERS" in bw._status_text(done)
    lines = [r for r in _audit() if r.get("event") == "chain" and r.get("task_id") == task["id"]]
    assert len(lines) == 1 and lines[0]["state"] == protocol.STATE_FAILED


@pytest.mark.parametrize("missing", ["runner", "adapter"])
def test_result_waits_while_runner_or_adapter_is_missing(monkeypatch, peer, missing):
    """No runner to authorize the result turn, or the adapter not registered (connect / disconnect
    under way): the record is kept and retried, never retired or cancelled."""
    from plugins.platforms.a2a.adapter import _live_adapters

    adapter, url, seen, ctx, cancels = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C; waiting", reply_to=event.message_id, running=False)
        runner = adapter.gateway_runner
        if missing == "runner":
            adapter.gateway_runner = None
        else:
            _live_adapters.discard(adapter)
        try:
            _finish(peer, "C SAYS 42")
            adapter._follower.tick()
            kept = [r["task_id"] for r in follower.list_records()]
            assert not ctx.calls and not cancels and _state(url, task["id"]) == protocol.STATE_WORKING
        finally:
            adapter.gateway_runner = runner
            _live_adapters.add(adapter)
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected once both are back")
        return kept

    assert bw._live(adapter, flow) == [peer.task_id]
    assert len(ctx.calls) == 1 and not cancels


def test_chain_recognises_the_gateways_producer_identity_head():
    """Fails when core renames the head of the identity it gives an injected turn (``reply_of_result_turn``
    compares against it) or stops passing the reply's event to ``send_final_ledgered``."""
    from gateway.platforms.base import BasePlatformAdapter
    from gateway.run_plugin_injection import _PLUGIN_PRODUCER
    assert _PLUGIN_PRODUCER == chain.PLUGIN_PRODUCER
    assert list(inspect.signature(BasePlatformAdapter.send_final_ledgered).parameters)[:3] == ["self", "event", "session_key"]


def _parked_with_result(adapter, url, seen, ctx, peer, reply: str = "asked C; waiting"):
    """B's task T called C and is parked; C's result is injected (its result turn in flight)."""
    task = _send(url)
    event, key = _dispatched(adapter, seen)
    assert "accepted" in _b_call(event, key)
    bw._turn(adapter, event, key, reply, reply_to=event.message_id, running=False)
    _finish(peer, "C SAYS 42")
    adapter._follower.tick()
    wait_until(lambda: ctx.calls, what="C's result injected")
    return task, event, key


@LANES
def test_interim_reply_of_a_result_turn_that_calls_again_keeps_the_task_open(monkeypatch, peer, lane):
    """The result turn calls D async and replies interim: T stays WORKING; D's result turn completes it."""
    peer2 = FakePeer()
    peer2.task_id = "task-2"
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer, "peer2": peer2})
    try:
        def flow():
            task, event, key = _parked_with_result(adapter, url, seen, ctx, peer)
            assert "accepted" in _b_call(event, key, agent="peer2")  # from the result turn
            _lane_turn(lane)(adapter, event, key, ctx, 1, "C said 42; asked D")
            interim = bw._get_task(url, task["id"])
            _finish(peer2, "D SAYS 7")
            adapter._follower.tick()
            wait_until(lambda: len(ctx.calls) == 2, what="D's result injected")
            _lane_turn(lane)(adapter, event, key, ctx, 2, "42 and 7")
            return interim, bw._wait_terminal(url, task["id"])

        interim, done = bw._live(adapter, flow)
    finally:
        peer2.close()
    assert interim["status"]["state"] == protocol.STATE_WORKING
    assert bw._status_text(interim) == chain.WAITING_PREFIX + "C said 42; asked D"
    assert done["status"]["state"] == protocol.STATE_COMPLETED and protocol.extract_text(done["artifacts"][0]) == "42 and 7"


def test_notice_turn_while_a_result_is_in_flight_does_not_end_it(monkeypatch, peer):
    """B's own background process ends and its notice turn runs before the result turn: its reply is
    progress (the result is still outstanding), and the result turn's reply completes T."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task = _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        proc = bw._background_process(monkeypatch, key)
        bw._turn(adapter, event, key, "asked C; running a job", reply_to=event.message_id, running=False)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected")
        bw.process_registry._running.pop(proc.id, None)  # the job ended; its notice turn runs first
        notice = MessageEvent(text="[process finished]", message_type=MessageType.TEXT, source=event.source,
                              internal=True, message_id="notice-1")
        bw._turn(adapter, notice, key, "the job is done", reply_to=notice.message_id, running=True)
        after_notice = bw._get_task(url, task["id"]), chain.outstanding(adapter, task["id"])
        _injected_turn(adapter, event, key, ctx, 1, "job done and C said 42")
        return after_notice, bw._wait_terminal(url, task["id"])

    (got, outstanding), done = bw._live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_WORKING and outstanding == 1
    assert done["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(done["artifacts"][0]) == "job done and C said 42"


@pytest.mark.parametrize("other", ["plugin", "session", "malformed"])
def test_reply_with_another_identity_does_not_end_the_result_turn(monkeypatch, peer, other):
    """A reply whose event id names another plugin, another session, or is no producer identity is not
    the result turn's: the result stays outstanding and T stays WORKING."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task, event, key = _parked_with_result(adapter, url, seen, ctx, peer)
        turn = _authority_event(event, ctx, 1, **({"plugin_id": "platforms/other"} if other == "plugin" else
                                                  {"session_key": "another-session"} if other == "session" else {}))
        if other == "malformed":
            turn.message_id = json.dumps(["plugin", FakeCtx.plugin_id, key])
        from gateway.session_ingress import deliver_response
        assert bw._on_loop(adapter, deliver_response(adapter, turn, key, "not the result turn")) is True
        return bw._get_task(url, task["id"]), chain.outstanding(adapter, task["id"])

    got, outstanding = bw._live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_WORKING and outstanding == 1


def test_authority_result_turn_with_no_reply_is_failed_after_the_timeout_not_while_running(monkeypatch, peer):
    """Under a session authority a result turn that ends with no reply is seen by nothing: its mark lapses
    after RESULT_TURN_TIMEOUT and the settle rule fails T; never while the runner still runs its turn."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task, _event, key = _parked_with_result(adapter, url, seen, ctx, peer)
        fol, t0 = adapter._follower, 1_000_000.0
        fol._in_flight[task["id"]] -= follower.RESULT_TURN_TIMEOUT + 1
        adapter.gateway_runner.running.add(key)  # the result turn still runs, outside the adapter's guards
        assert adapter._settle_background_once(now=t0) == []
        assert adapter._settle_background_once(now=t0 + 6000) == []
        assert not chain.lapsed(adapter, task["id"]) and _state(url, task["id"]) == protocol.STATE_WORKING
        adapter.gateway_runner.running.discard(key)
        assert adapter._settle_background_once(now=t0 + 7000) == []
        assert adapter._settle_background_once(now=t0 + 7000 + 600) == [task["id"]]
        return bw._wait_terminal(url, task["id"])

    done = bw._live(adapter, flow)
    assert done["status"]["state"] == protocol.STATE_FAILED and bw._status_text(done) == chain.NO_REPLY_AFTER_RESULT


def test_result_waits_while_the_runner_runs_a_turn_of_the_session(monkeypatch, peer):
    """A turn the session authority runs holds no adapter guard: the runner's running-turn slot still
    keeps the result from being injected until it ends."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        adapter.gateway_runner.running.add(key)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()
        injected_while_running = len(ctx.calls)
        adapter.gateway_runner.running.discard(key)
        adapter._follower.tick()
        wait_until(lambda: ctx.calls, what="C's result injected after the turn")
        return injected_while_running

    assert bw._live(adapter, flow) == 0
    assert len(ctx.calls) == 1


def test_result_turn_failing_while_the_gateway_stops_leaves_the_task_to_disconnect(monkeypatch, peer):
    """A result turn ending with no reply while the gateway stops fails nothing: ``disconnect`` decides."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        task, event, _key = _parked_with_result(adapter, url, seen, ctx, peer)
        adapter.gateway_runner._draining = True
        try:
            bw._on_loop(adapter, adapter.on_processing_complete(_injected_event(event, ctx, 1),
                                                                ProcessingOutcome.FAILURE))
            return bw._get_task(url, task["id"])
        finally:
            adapter.gateway_runner._draining = False

    got = bw._live(adapter, flow)
    assert got["status"]["state"] == protocol.STATE_WORKING


def test_record_without_inbound_peer_is_authorized_for_the_tasks_peer(monkeypatch, peer):
    """A record written before ``inbound.peer`` existed: the delivery asks the gateway about the peer of
    the task in the adapter's store, not about user ''."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert "accepted" in _b_call(event, key)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        fol = adapter._follower
        for rec in list(fol._records.values()):
            del rec["inbound"]["peer"]
            fol._write(rec)
        _finish(peer, "C SAYS 42")
        fol.tick()
        wait_until(lambda: ctx.calls, what="C's result injected")
        return event.source.user_id

    user = bw._live(adapter, flow)
    assert user and adapter.gateway_runner.sources[-1].user_id == user


def test_result_held_by_a_running_turn_is_injected_soon_after_it_ends_without_a_tick(monkeypatch, peer):
    """C answers while B's turn runs: once the turn ends the result is injected by the prompt retry,
    not left to the next tick (30 s away in production)."""
    adapter, url, seen, ctx, _ = _harness(monkeypatch, {"peer": peer})

    def flow():
        _send(url)
        event, key = _dispatched(adapter, seen)
        assert adapter._follower.running and adapter._follower.poll_interval >= 10  # no tick comes to the rescue
        assert "accepted" in _b_call(event, key)
        adapter.gateway_runner.running.add(key)
        _finish(peer, "C SAYS 42")
        adapter._follower.tick()  # the result is seen and kept: the session runs a turn
        held = len(ctx.calls)
        bw._turn(adapter, event, key, "asked C", reply_to=event.message_id, running=False)
        adapter.gateway_runner.running.discard(key)
        wait_until(lambda: ctx.calls, timeout=5, what="C's result injected without another tick")
        return held

    assert bw._live(adapter, flow) == 0
    assert len(ctx.calls) == 1
    assert "C SAYS 42" in ctx.calls[0]["content"]
