"""A2A side question (D8, Hermes extension ``hermes/askTask`` + the ``a2a_ask`` tool) and the full
``/stop``-equivalent cancel (D7 follow-up), against a live peer adapter with a fake gateway runner.
The side question is answered from the task session's snapshot while the task keeps running; the
anti-loop counter never moves; a finished task or a runner without the /btw helpers gets a clear error."""

from __future__ import annotations

import asyncio
import inspect
import threading
import time

import pytest

from gateway.run import GatewayRunner, _INTERRUPT_REASON_STOP, _is_control_interrupt_message
from plugins.platforms.a2a import ask, protocol, security, tools
from tests.plugins.test_a2a_async import _adapter, _get_task, _live, _no_tokens, _rpc, _send
from tests.plugins.test_a2a_async_cancel import _final

LIVE_HISTORY = [{"role": "user", "content": "long job"}, {"role": "assistant", "content": "step 3 of 5"}]


class FakeAgent:
    session_id = "sess-1"
    _session_messages = LIVE_HISTORY


class FakeRunner:
    """The GatewayRunner surface the plugin reaches (names checked against the real class below)."""

    def __init__(self):
        self.calls: list = []

    def _resolve_session_agent_runtime(self, *, source=None, record_notice=True, **_):
        self.calls.append(("runtime", source.chat_id, record_notice))
        return "model-x", {"api_key": "k", "provider": "prov", "base_url": "http://llm", "api_mode": "chat"}

    def _profile_name_for_source(self, source, **_):
        return None

    def _cached_agent_for(self, session_key, **_):
        self.calls.append(("agent", session_key))
        return FakeAgent()

    async def _interrupt_and_clear_session(self, session_key, source, *, interrupt_reason, invalidation_reason, **_):
        self.calls.append(("interrupt", session_key, source.chat_id, interrupt_reason))


@pytest.fixture
def side_answers(monkeypatch):
    """Mocked ``answer_side_question``: records its inputs, answers with ``answer``. With ``hold`` set it
    answers only once the fixture's teardown releases it (a side question that outlasts any timeout)."""
    seen: list = []
    cfg = {"answer": "Halfway: 3 of 5 done. Mail ops@example.com", "hold": False}
    release = threading.Event()

    def fake(question, history, *, parent_agent=None, main_runtime=None, timeout=None, **_):
        seen.append({"question": question, "history": list(history), "parent": parent_agent,
                     "runtime": main_runtime, "timeout": timeout})
        if cfg["hold"]:
            release.wait(timeout=10)
        return cfg["answer"]

    monkeypatch.setattr("agent.side_question.answer_side_question", fake)
    yield seen, cfg
    release.set()


def _peer(monkeypatch, runner=None, **kw):
    peer, url, _seen = _adapter(monkeypatch, **kw)
    peer.gateway_runner = runner
    monkeypatch.setattr(tools, "_load_config", lambda: {"a2a_agents": {"peer": {"url": url}}})
    return peer, url


def _ask(task_id: str, question: str = "How far are you?") -> str:
    return tools.a2a_ask({"task_id": task_id, "agent": "peer", "question": question})


def test_ask_answers_while_the_task_keeps_running(monkeypatch, side_answers):
    """G1: an answer from the side-question function, the task stays WORKING, its later final
    result is unchanged, and the anti-loop counter does not move."""
    seen, _cfg = side_answers
    runner = FakeRunner()
    peer, url = _peer(monkeypatch, runner, reply=None)

    def flow():
        task = _send(url, "long job")
        turns_before = peer._turns._turns.get(task["contextId"])
        t0 = time.monotonic()
        out = _ask(task["id"])
        elapsed = time.monotonic() - t0
        after_ask = _get_task(url, task["id"])
        turns_after = peer._turns._turns.get(task["contextId"])
        _final(peer, task["contextId"], "REAL ANSWER", reply_to=task["id"])
        deadline = time.monotonic() + 5
        while (got := _get_task(url, task["id"]))["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        return task, out, elapsed, after_ask, turns_before, turns_after, got

    task, out, elapsed, after_ask, turns_before, turns_after, got = _live(peer, flow)
    assert "side answer; the task keeps running" in out and "Halfway: 3 of 5 done." in out
    assert "ops@example.com" not in out and "[redacted-email]" in out  # answer redacted outbound
    assert elapsed < ask.ASK_TIMEOUT
    [call] = seen
    assert call["question"].endswith(security.wrap_inbound("ip:127.0.0.1", "How far are you?"))  # framed like inbound text
    assert "\n> long job\n" in call["question"]  # the peer's request, quoted apart from the adapter's facts
    assert call["history"] == LIVE_HISTORY and isinstance(call["parent"], FakeAgent)
    assert call["runtime"]["model"] == "model-x" and call["runtime"]["api_key"] == "k"
    assert call["runtime"]["session_id"] == "sess-1" and call["timeout"] == ask.ASK_TIMEOUT
    assert ("runtime", task["contextId"], False) in runner.calls  # read-only runtime lookup
    assert after_ask["status"]["state"] == protocol.STATE_WORKING
    assert turns_after == turns_before
    assert got["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(got["artifacts"][0]) == "REAL ANSWER"


def test_ask_carries_the_tasks_own_facts_when_the_snapshots_lack_the_turn(monkeypatch, side_answers):
    """First turn of a session: neither the live agent nor the transcript holds the in-flight turn. The
    text given to the side-question function still has the task's request, state and latest progress."""
    seen, _cfg = side_answers
    runner = FakeRunner()
    peer, url = _peer(monkeypatch, runner, reply=None)

    class EmptyAgent(FakeAgent):
        _session_messages = [{"role": "assistant", "content": "starting"}]

    runner._cached_agent_for = lambda session_key, **_: EmptyAgent()
    runner.session_store = type("S", (), {"peek_session_id": lambda self, k: "sess-1",
                                          "load_transcript": lambda self, sid: []})()

    def flow():
        task = _send(url, "run the backup check")
        peer.tasks.set_progress(task["id"], "step 2 of 3")
        out = _ask(task["id"], "what are you doing now?")
        _final(peer, task["contextId"], "done", reply_to=task["id"])
        return out

    out = _live(peer, flow)
    assert "side answer" in out
    [call] = seen
    assert "run the backup check" in call["question"] and "step 2 of 3" in call["question"]
    assert call["question"].endswith(security.wrap_inbound("ip:127.0.0.1", "what are you doing now?"))
    assert not any(m.get("role") == "user" for m in call["history"])


def test_snapshot_is_the_deduplicated_union_of_transcript_and_live_messages():
    stored = [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]
    live = [{"role": "assistant", "content": "b"}, {"role": "assistant", "content": "c"}]
    assert ask._union(stored, live) == stored + [{"role": "assistant", "content": "c"}]


def test_ask_on_a_finished_task_is_refused_with_its_state(monkeypatch, side_answers):
    """G2: a finished task -> "task not running" with its state; nothing is asked."""
    seen, _cfg = side_answers
    peer, url = _peer(monkeypatch, FakeRunner(), reply="DONE")

    def flow():
        task = _send(url, "quick job")
        deadline = time.monotonic() + 5
        while _get_task(url, task["id"])["status"]["state"] == protocol.STATE_WORKING:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        raw = _rpc(url, "hermes/askTask", {"taskId": task["id"], "question": "still there?"})
        return raw, _ask(task["id"])

    raw, out = _live(peer, flow)
    assert raw["error"]["code"] == protocol.ERR_TASK_NOT_RUNNING
    expected = f"task not running (state: {protocol.STATE_COMPLETED})"
    assert raw["error"]["message"] == expected
    assert out.startswith("Error:") and expected in out
    assert seen == []


@pytest.mark.parametrize("runner", [None, object()], ids=["no-runner", "runner-without-btw-helpers"])
def test_ask_without_the_runner_helpers_is_a_clear_error(monkeypatch, side_answers, runner):
    """G2: no runner, or one lacking the /btw helpers -> a clear error, the task untouched."""
    seen, _cfg = side_answers
    peer, url = _peer(monkeypatch, runner, reply=None)

    def flow():
        task = _send(url, "long job")
        return _rpc(url, "hermes/askTask", {"taskId": task["id"], "question": "how far?"}), _get_task(url, task["id"])

    raw, after = _live(peer, flow)
    assert raw["error"]["code"] == protocol.ERR_ASK_UNAVAILABLE
    assert raw["error"]["message"].startswith("side questions are unavailable")
    if runner is not None:
        assert all(m in raw["error"]["message"] for m in ask.RUNNER_METHODS)
    assert after["status"]["state"] == protocol.STATE_WORKING and seen == []


def test_ask_gives_up_after_the_timeout(monkeypatch, side_answers):
    _seen, cfg = side_answers
    cfg["hold"] = True
    monkeypatch.setattr(ask, "ASK_TIMEOUT", 0.5)
    peer, url = _peer(monkeypatch, FakeRunner(), reply=None)

    def flow():
        task = _send(url, "long job")
        return _rpc(url, "hermes/askTask", {"taskId": task["id"], "question": "how far?"})

    raw = _live(peer, flow)
    assert raw["error"]["code"] == protocol.ERR_ASK_UNAVAILABLE and "no answer within 0.5 s" in raw["error"]["message"]


def test_real_runner_still_has_the_private_helpers_the_plugin_uses():
    """G2: fails loudly when core renames or reshapes what ``ask.py`` and ``_stop_session_turn`` call."""
    for name in (*ask.RUNNER_METHODS, "_interrupt_and_clear_session"):
        assert hasattr(GatewayRunner, name), f"GatewayRunner.{name} is gone; update plugins/platforms/a2a"
    assert {"source", "record_notice"} <= set(inspect.signature(GatewayRunner._resolve_session_agent_runtime).parameters)
    assert {"interrupt_reason", "invalidation_reason"} <= set(
        inspect.signature(GatewayRunner._interrupt_and_clear_session).parameters)
    assert _is_control_interrupt_message(_INTERRUPT_REASON_STOP)  # never injected as user text


def _cancel_flow(monkeypatch, *, waiter_wins_race: bool = False):
    runner = FakeRunner()
    peer, url = _peer(monkeypatch, runner, reply=None)
    order: list = []

    async def cancel_session_processing(session_key, **kwargs):
        order.append(("cancel", session_key))
        runner.calls.append(("cancel", session_key))

    peer.cancel_session_processing = cancel_session_processing  # type: ignore[method-assign]
    if waiter_wins_race:  # the waiter thread releases the async row the moment the Future resolves
        resolve = peer._resolve_task

        def resolve_then_release(task_id, state, text):
            out = resolve(task_id, state, text)
            peer._release_async(task_id)
            return out

        peer._resolve_task = resolve_then_release  # type: ignore[method-assign]

    def flow():
        task = _send(url, "long job")
        session_key = peer._async_tasks[task["id"]][1]
        cancelled = _rpc(url, "CancelTask", {"id": task["id"]})["result"]
        deadline = time.monotonic() + 5
        while not order:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        return task, session_key, cancelled

    task, session_key, cancelled = _live(peer, flow)
    return runner, order, task, session_key, cancelled


def test_cancel_interrupts_the_agent_thread_like_stop(monkeypatch):
    """D7: CancelTask runs the runner's /stop interrupt (agent thread hard-interrupted, run
    invalidated) for the task's session, then cancels the handler task."""
    runner, order, task, session_key, cancelled = _cancel_flow(monkeypatch)
    interrupts = [c for c in runner.calls if c[0] == "interrupt"]
    assert interrupts == [("interrupt", session_key, task["contextId"], _INTERRUPT_REASON_STOP)]
    assert order == [("cancel", session_key)]
    assert [c[0] for c in runner.calls if c[0] in ("interrupt", "cancel")] == ["interrupt", "cancel"]
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED


def test_cancel_stops_the_turn_even_when_the_waiter_releases_first(monkeypatch):
    """D7: the async row is read before the Future resolves, so the waiter thread releasing it at
    once cannot leave the turn running."""
    runner, order, _task, session_key, _cancelled = _cancel_flow(monkeypatch, waiter_wins_race=True)
    assert order == [("cancel", session_key)]
    assert [c[1] for c in runner.calls if c[0] == "interrupt"] == [session_key]


def test_ask_tool_is_declared_and_registered():
    from pathlib import Path
    manifest = (Path(tools.__file__).parent / "plugin.yaml").read_text()
    assert "\n  - a2a_ask\n" in manifest and "a2a_ask" in tools._TOOLS
    assert "without interrupting" in tools._TOOLS["a2a_ask"][1]
