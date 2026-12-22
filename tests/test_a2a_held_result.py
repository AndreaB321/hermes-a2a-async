"""A result the gateway refuses to inject, because the caller's chat was closed meanwhile: it is held
instead of given up, delivered when the chat is opened again (``on_session_open``) or on a later try,
returned by ``a2a_task_get``, and set aside only after ``HELD_KEPT``."""

from __future__ import annotations

import threading
import time

import pytest

from plugins.platforms.a2a import follower, protocol, tools
from tests.plugins.test_a2a_async_client import SESSION_KEY, FakeCtx, _config, _pending, _start
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

TICK = 3600.0  # no tick loop: the tests tick
CHAT = "local-abc"


class ClosedChat(FakeCtx):
    """A gateway that refuses every injection until ``open`` is set, as for a chat it has closed."""

    open = False

    def inject_message(self, content, role="user", *, session_key=None, origin=None):
        self._results = [self.open]
        return super().inject_message(content, role, session_key=session_key, origin=origin)


def _rec(peer, **extra) -> dict:
    rec = follower.new_record(peer="peer", rpc_url=peer.url, task_id=peer.task_id, context_id=peer.context_id, tenant="",
                              caller={"session_key": SESSION_KEY, "origin": {"platform": "local", "chat_id": CHAT}})
    return {**rec, **extra}


def _refused(monkeypatch, peer, tries: int = 1, **extra):
    """(ctx, follower, record, clock) with the finished result of one call refused ``tries`` times."""
    _config(monkeypatch, peer.url)
    peer.state = protocol.STATE_COMPLETED
    ctx, rec, now = ClosedChat(), _rec(peer, **extra), [time.time()]
    fol = _start(ctx, poll_interval=30.0, max_attempts=3, clock=lambda: now[0])
    fol._tick_loop = lambda: None
    fol.add(rec)
    wait_until(lambda: len(ctx.calls) == 1 and not fol._followed, what="the first refused injection")
    for _ in range(tries - 1):
        fol.tick()
    assert len(ctx.calls) == tries
    return ctx, fol, rec, now


def test_a_refused_result_is_held_and_tried_less_and_less_often(monkeypatch, peer):
    ctx, fol, rec, now = _refused(monkeypatch, peer, tries=3)
    assert _pending(rec).exists() and not _pending(rec, suffix=".json.failed").exists()
    fol.tick()
    assert len(ctx.calls) == 3  # held: the next tick does not try it
    now[0] += 30
    fol.tick()
    assert len(ctx.calls) == 4
    now[0] += 30
    fol.tick()
    assert len(ctx.calls) == 4  # the wait has doubled
    now[0] += follower.HELD_RETRY_MAX
    ctx.open = True
    fol.tick()
    assert len(ctx.calls) == 5 and not _pending(rec).exists() and _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists()


def test_the_wait_between_tries_is_capped(monkeypatch, peer):
    ctx, fol, _held, now = _refused(monkeypatch, peer, tries=3)
    for tries in range(4, 40):
        now[0] += follower.HELD_RETRY_MAX
        fol.tick()
        assert len(ctx.calls) == tries


def test_opening_the_chat_delivers_its_held_result_at_once(monkeypatch, peer):
    ctx, fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    ctx.open = True
    follower.on_session_open(session_id="local-other", platform="desktop", reason="resume")
    follower.on_session_open(session_id=CHAT, platform="desktop", reason="resume")
    wait_until(lambda: _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists(), what="the held result delivered")
    fol.tick()
    assert len(ctx.calls) == 4 and "FULL REPLY TEXT" in ctx.calls[-1]["content"]


def test_opening_another_chat_does_not_try_the_result(monkeypatch, peer):
    ctx, fol, _held, _now = _refused(monkeypatch, peer, tries=3)
    spawned = []
    monkeypatch.setattr(fol, "_run_thread", lambda target, name: spawned.append(name))
    follower.on_session_open(session_id="local-other")
    assert not spawned and len(ctx.calls) == 3


def test_an_open_the_gateway_does_not_take_yet_is_followed_by_a_try_on_every_tick(monkeypatch, peer):
    ctx, fol, _held, _now = _refused(monkeypatch, peer, tries=3)
    follower.on_session_open(session_id=CHAT)
    wait_until(lambda: len(ctx.calls) == 4, what="the try on open")
    fol.tick()
    assert len(ctx.calls) == 5


def test_a_result_refused_for_the_whole_keep_time_is_set_aside(monkeypatch, peer):
    ctx, fol, rec, now = _refused(monkeypatch, peer, tries=3)
    now[0] += follower.HELD_KEPT
    fol.tick()
    assert not _pending(rec).exists() and _pending(rec, suffix=".json.failed").exists()
    fol.tick()
    assert len(ctx.calls) == 4


def test_a_held_result_survives_a_restart(monkeypatch, peer):
    ctx, fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    follower.stop_follower(fol)
    peer.not_found = True  # the peer has restarted too: only the kept text is left
    ctx.open = True
    restarted = _start(ctx, poll_interval=TICK)
    restarted.scan()
    restarted.tick()
    assert "FULL REPLY TEXT" in ctx.calls[-1]["content"] and not _pending(rec).exists()


def test_a_chained_result_is_not_held(monkeypatch, peer):
    """The inbound task that made the call must end soon, not wait days for a session nobody opens."""
    from plugins.platforms.a2a import chain
    monkeypatch.setattr(chain, "authorize_delivery", lambda fol, rec: True)
    monkeypatch.setattr(chain, "delivery_gate", lambda fol, rec, allowed: chain.OPEN)
    _ctx, fol, rec, _now = _refused(monkeypatch, peer, tries=3, inbound={"task_id": "task-in"})
    assert _pending(rec, suffix=".json.failed").exists() and not fol.serving("task-in")


def test_task_get_from_the_calling_chat_takes_the_held_result(monkeypatch, peer):
    ctx, fol, rec, now = _refused(monkeypatch, peer, tries=3)
    peer.not_found = True  # the kept text answers, not the peer
    asked = len(peer.methods)
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    assert "not delivered yet: its chat was closed" in tools.a2a_task_list()
    out = tools.a2a_task_get({"task_id": peer.task_id, "agent": "peer"})
    assert "FULL REPLY TEXT" in out and "no '[A2A result]' message follows" in out
    assert len(peer.methods) == asked
    now[0] += follower.HELD_RETRY_MAX
    ctx.open = True
    fol.tick()
    assert len(ctx.calls) == 3 and _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists()


def test_task_get_from_another_chat_leaves_the_result_to_be_delivered(monkeypatch, peer):
    _ctx, _fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": "agent:main:local:dm:other", "origin": None})
    out = tools.a2a_task_get({"task_id": peer.task_id})
    assert "FULL REPLY TEXT" in out and "still delivers it" in out
    assert _pending(rec).exists()


def test_held_results_do_not_use_up_the_pending_limit(monkeypatch, peer):
    _ctx, fol, _held, _now = _refused(monkeypatch, peer, tries=3)
    assert not fol.at_capacity(follower.MAX_PENDING) and fol.at_capacity(follower.MAX_PENDING + 1)


def test_task_get_from_a_delegated_child_leaves_the_result_to_its_parent(monkeypatch, peer):
    """A child of ``delegate_task`` has its parent's session key; the parent must still get the result."""
    _ctx, _fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    monkeypatch.setattr("agent.delegation_context.is_delegated_child_context", lambda: True)
    assert "still delivers it" in tools.a2a_task_get({"task_id": peer.task_id})
    assert _pending(rec).exists()


def test_a_question_handed_over_says_how_to_answer_it(monkeypatch, peer):
    _ctx, fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    fol.update(rec, result={"state": protocol.STATE_INPUT_REQUIRED, "text": "which one?"})
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    out = tools.a2a_task_get({"task_id": peer.task_id})
    assert "which one?" in out and f"context_id '{peer.context_id}'" in out


def test_task_get_that_loses_the_race_to_a_delivery_says_so(monkeypatch, peer):
    ctx, fol, _held, now = _refused(monkeypatch, peer, tries=3)
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    real = tools._refused_result

    def delivered_meanwhile(target):
        ctx.open = True
        now[0] += follower.HELD_RETRY_MAX
        fol.tick()
        return real(target)

    monkeypatch.setattr(tools, "_refused_result", delivered_meanwhile)
    out = tools.a2a_task_get({"task_id": peer.task_id})
    assert len(ctx.calls) == 4 and "Delivered to this session" in out and "still delivers" not in out


def test_one_delivery_when_tick_open_and_task_get_meet(monkeypatch, peer):
    ctx, fol, rec, now = _refused(monkeypatch, peer, tries=3)
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    ctx.open = True
    now[0] += follower.HELD_RETRY_MAX
    start, outs = threading.Barrier(4), []

    def run(call):
        start.wait()
        outs.append(call())

    calls = [fol.tick, lambda: follower.on_session_open(session_id=CHAT)] + [lambda: tools.a2a_task_get({"task_id": peer.task_id, "agent": "peer"})] * 2
    threads = [threading.Thread(target=run, args=(call,)) for call in calls]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    wait_until(lambda: _pending(rec, suffix=follower.DELIVERED_SUFFIX).exists(), what="the delivery")
    fol.tick()
    handed_over = sum("This is its delivery" in str(out) for out in outs)
    assert len(outs) == 4 and len(ctx.calls) - 3 + handed_over == 1


def test_a_question_cancelled_while_it_is_held_is_not_injected(monkeypatch, peer):
    ctx, fol, rec, _now = _refused(monkeypatch, peer, tries=3)
    fol.update(rec, result={"state": protocol.STATE_INPUT_REQUIRED, "text": "which one?"})
    monkeypatch.setattr(tools, "_task_rpc", lambda *_a, **_kw: {"result": {"status": {"state": protocol.STATE_CANCELED}}})
    assert "No '[A2A result]' message will follow" in tools.a2a_task_cancel({"task_id": peer.task_id})
    ctx.open = True
    follower.on_session_open(session_id=CHAT)
    wait_until(lambda: not _pending(rec).exists(), what="the cancelled call retired")
    assert len(ctx.calls) == 3


@pytest.mark.parametrize("mode", ["first", "all"])
def test_opening_the_chat_retries_a_held_group_and_delivers_it_once(monkeypatch, peer, mode):
    _config(monkeypatch, peer.url)
    ctx, now = ClosedChat(), [time.time()]
    fol = _start(ctx, poll_interval=30.0, max_attempts=3, clock=lambda: now[0])
    monkeypatch.setattr(fol, "_follow", lambda rec: None)
    monkeypatch.setattr(fol, "_poll", lambda rec, timeout=30: None)
    recs = [_rec(peer), _rec(peer, task_id="task-2")]
    group = {"id": "g1", "mode": mode, "capability": "x",
             "members": [{k: r[k] for k in ("peer", "rpc_url", "task_id")} for r in recs]}
    for r in recs:
        r["group"] = group
    fol.add_group(recs)
    for r in recs[:1 if mode == "first" else 2]:
        fol._deliver(fol._records[follower._key(r)], protocol.STATE_COMPLETED, "REPLY A")
    for _ in range(3 - len(ctx.calls)):
        fol.tick()
    assert len(ctx.calls) == 3
    follower.on_session_open(session_id=CHAT)
    wait_until(lambda: len(ctx.calls) == 4, what="the try on open")
    fol.tick()
    assert len(ctx.calls) == 5  # tried on every tick again
    monkeypatch.setattr(follower, "capture_caller", lambda: {"session_key": SESSION_KEY, "origin": None})
    assert "the combined result of its fan-out group" in tools.a2a_task_get({"task_id": recs[0]["task_id"]})
    ctx.open = True
    fol.tick()
    fol.tick()
    assert len(ctx.calls) == 6 and "REPLY A" in ctx.calls[-1]["content"]
    assert not any(_pending(r).exists() for r in recs)


def test_the_plugin_registers_the_session_open_hook():
    from unittest.mock import MagicMock

    from plugins.platforms.a2a import register
    ctx = MagicMock()
    register(ctx)
    assert ("on_session_open", follower.on_session_open) in [c.args for c in ctx.register_hook.call_args_list]
