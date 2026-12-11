"""A2A task progress (D5): the agent's own interim text during an A2A turn (the core
``on_interim_message`` hook) becomes the task's latest WORKING status message, returned by GetTask
and pushed to live SubscribeToTask streams as a non-terminal status update. Approval prompts and
plugin messages (plain ``send()`` calls) never do; the caller's follower ignores progress updates."""

from __future__ import annotations

import asyncio
import contextvars
import json
import threading
import time
import urllib.request
from unittest.mock import MagicMock

import pytest

from plugins.platforms.a2a import follower, protocol, register
from tests.plugins.test_a2a_async import _free_port, _get_task, _no_tokens, _send


def _until(pred, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


@pytest.fixture(autouse=True)
def _hook_registered(monkeypatch):
    """The plugin manager's callback list for each hook, as the plugin's ``register(ctx)`` leaves it."""
    import agent.plugin_stream_hooks as hooks
    ctx = MagicMock()
    register(ctx)
    registered = [c.args for c in ctx.register_hook.call_args_list]
    monkeypatch.setattr(hooks, "_registered_callbacks",
                        lambda name: tuple(cb for hook, cb, *_ in registered if hook == name))


def _interim(context_id: str, text: str, platform: str = "a2a") -> None:
    """Fire the hook as the core does from the agent thread of a gateway turn for this route."""
    from agent.plugin_stream_hooks import enqueue_plugin_stream_hook
    from gateway.session_context import clear_session_vars, set_session_vars

    def run():
        tokens = set_session_vars(platform=platform, chat_id=context_id, chat_type="dm",
                                  session_key=f"agent:main:{platform}:dm:{context_id}")
        try:
            enqueue_plugin_stream_hook("on_interim_message", text=text, already_streamed=False, turn_id="t",
                                       iteration=1, session_id="s1", model="m", provider="p", surface=platform)
        finally:
            clear_session_vars(tokens)
    contextvars.copy_context().run(run)


def _scripted_adapter(monkeypatch, script):
    """Live adapter whose mocked turn runs ``script(adapter, event)`` (a coroutine function)."""
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(port))
    adapter = A2AAdapter(PlatformConfig(enabled=True, extra={"port": port}))

    async def handle_message(event):
        await script(adapter, event)

    adapter.handle_message = handle_message  # type: ignore[method-assign]
    adapter._message_handler = object()
    return adapter, f"http://127.0.0.1:{port}/"


class _Subscriber:
    """A SubscribeToTask stream read event by event on its own thread."""

    def __init__(self, url: str, task_id: str):
        body = json.dumps({"jsonrpc": "2.0", "id": "s", "method": "SubscribeToTask", "params": {"id": task_id}}).encode()
        self._req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
        self.events: list[dict] = []
        self.closed = threading.Event()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        try:
            with urllib.request.urlopen(self._req, timeout=30) as resp:
                for raw in resp:
                    line = raw.decode().strip()
                    if line.startswith("data:"):
                        self.events.append(json.loads(line[5:].strip())["result"])
        finally:
            self.closed.set()

    def statuses(self) -> list[tuple[str, str]]:
        return [(e["statusUpdate"]["status"]["state"], protocol.extract_text(e["statusUpdate"]["status"].get("message") or {}))
                for e in self.events if "statusUpdate" in e]


def _live(adapter, fn):
    async def run():
        assert await adapter.connect() is True
        try:
            return await asyncio.to_thread(fn)
        finally:
            await adapter.disconnect()
    return asyncio.run(run())


def test_interim_message_reaches_get_task_and_live_subscriber_but_approval_prompt_does_not(monkeypatch):
    """G1: approval prompt and plugin message leave the task without a status message; the agent's
    interim text becomes it (GetTask) and reaches an open subscriber, whose stream stays open
    until the final reply."""
    gates = {name: threading.Event() for name in ("sent_prompts", "progress", "progressed", "finish")}

    async def script(adapter, event):
        chat = event.source.chat_id
        await adapter.send(chat, "Approve `rm -rf build`? Reply /approve or /deny", metadata={"_interim_send": True})
        await adapter.send(chat, "[plugin] reminder: you have 3 unread notes")
        gates["sent_prompts"].set()
        await asyncio.to_thread(gates["progress"].wait, 10)
        _interim(chat, "Halfway there: 3 of 6 files checked.")
        await asyncio.to_thread(gates["finish"].wait, 10)
        await adapter.send(chat, "ALL DONE", reply_to=event.message_id, metadata={"notify": True})

    adapter, url = _scripted_adapter(monkeypatch, script)

    def flow():
        task = _send(url, "check the files")
        assert gates["sent_prompts"].wait(10)
        before = _get_task(url, task["id"])
        sub = _Subscriber(url, task["id"])
        assert _until(lambda: task["id"] in adapter.tasks._listeners)
        gates["progress"].set()
        assert _until(lambda: sub.statuses())
        during = _get_task(url, task["id"])
        open_after_progress = not sub.closed.is_set()
        gates["finish"].set()
        assert sub.closed.wait(15)
        return before, during, open_after_progress, sub.statuses(), _get_task(url, task["id"])

    before, during, open_after_progress, statuses, after = _live(adapter, flow)
    assert before["status"]["state"] == protocol.STATE_WORKING and "message" not in before["status"], before
    assert during["status"]["state"] == protocol.STATE_WORKING
    assert protocol.extract_text(during["status"]["message"]) == "Halfway there: 3 of 6 files checked."
    assert open_after_progress
    assert statuses[0] == (protocol.STATE_WORKING, "Halfway there: 3 of 6 files checked.")
    assert statuses[-1][0] == protocol.STATE_COMPLETED
    assert not any("Approve" in text or "[plugin]" in text for _state, text in statuses)
    assert after["status"]["state"] == protocol.STATE_COMPLETED
    assert protocol.extract_text(after["artifacts"][0]) == "ALL DONE"


def test_progress_is_redacted_capped_and_scoped_to_a2a_turns(monkeypatch):
    """Redacted with ``security.redact_outbound``, capped at 2000 chars; an interim message of a
    non-A2A route (same chat id) changes nothing."""
    finish = threading.Event()

    async def script(adapter, event):
        await asyncio.to_thread(finish.wait, 10)
        await adapter.send(event.source.chat_id, "ok", reply_to=event.message_id, metadata={"notify": True})

    adapter, url = _scripted_adapter(monkeypatch, script)
    secret = "sk-ant-api03-" + "x" * 40

    def flow():
        task = _send(url, "go")
        updates = adapter.tasks.listen(task["id"])  # every progress text the task gets from now on
        _interim(task["contextId"], "telegram text", platform="telegram")
        untouched = _get_task(url, task["id"])
        # One hook worker runs the queued interims in order: once the A2A one is progress, the
        # telegram one before it has run too, and it would sit ahead of it in ``updates``.
        _interim(task["contextId"], f"using {secret} " + "y" * 5000)
        progress = [updates.get(timeout=10)]
        while not updates.empty():
            progress.append(updates.get_nowait())
        adapter.tasks.unlisten(task["id"], updates)
        got = _get_task(url, task["id"])
        finish.set()
        return untouched, progress, got

    untouched, progress, got = _live(adapter, flow)
    assert "message" not in untouched["status"]
    text = protocol.extract_text(got["status"]["message"])
    assert progress == [text]  # the telegram interim never became the task's progress
    assert secret not in text and text.startswith("using sk-ant") and len(text) == 2000


def test_follower_ignores_progress_updates_and_delivers_the_final_result_once(monkeypatch):
    """G2: the caller's follower, subscribed to a peer task that streams two progress updates,
    keeps waiting and injects only the final result, once."""
    from tests.plugins.test_a2a_async_client import FakeCtx, _call, _config
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    subscribed = threading.Event()
    streamed = {text: threading.Event() for text in ("PROGRESS ONE", "PROGRESS TWO")}  # the follower read it

    async def script(adapter, event):
        chat = event.source.chat_id
        await asyncio.to_thread(lambda: _until(lambda: event.message_id in adapter.tasks._listeners) and subscribed.set())
        for text, read in streamed.items():
            _interim(chat, text)
            await asyncio.to_thread(read.wait, 10)
        await adapter.send(chat, "FINAL ANSWER", reply_to=event.message_id, metadata={"notify": True})

    peer_adapter, peer_url = _scripted_adapter(monkeypatch, script)
    caller_port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(caller_port))
    caller = A2AAdapter(PlatformConfig(enabled=True, extra={"port": caller_port}))
    _config(monkeypatch, peer_url, is_async=True)
    ctx = FakeCtx()
    follower.register_context(ctx)
    seen: list = []
    real = follower.ResultFollower._stream_event

    def spy(self, event, artifacts):
        out = real(self, event, artifacts)
        seen.append((event, out))
        for text, read in streamed.items():
            if text in json.dumps(event):
                read.set()
        return out
    monkeypatch.setattr(follower.ResultFollower, "_stream_event", spy)

    def flow():
        assert "accepted" in _call({})
        assert subscribed.wait(15)
        assert _until(lambda: ctx.calls, timeout=20)
        [fol] = follower._followers.values()
        assert _until(lambda: not fol._followed)  # the subscription thread that delivered has ended
        fol.tick()  # a tick: a second delivery would land here

    async def run():
        assert await peer_adapter.connect() and await caller.connect()
        try:
            await asyncio.to_thread(flow)
        finally:
            await caller.disconnect()
            await peer_adapter.disconnect()

    try:
        asyncio.run(run())
    finally:
        for fol in list(follower._followers.values()):
            follower.stop_follower(fol)
        follower._contexts.clear()
    progress = [out for event, out in seen if "PROGRESS" in json.dumps(event)]
    assert len(progress) == 2 and progress == [None, None], seen
    assert len(ctx.calls) == 1
    assert "FINAL ANSWER" in ctx.calls[0]["content"] and "PROGRESS" not in ctx.calls[0]["content"]
