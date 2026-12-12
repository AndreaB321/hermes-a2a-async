"""A2A review fixes: cancel of a blocking task stops its turn; an async request is refused while a
blocking task runs on its context; remote callers exchange no files; progress goes only to the
adapter of the turn's own profile."""

from __future__ import annotations

import threading
import time

import pytest

from plugins.platforms.a2a import exchange, protocol
from tests.plugins.test_a2a_async import _adapter, _live, _no_tokens, _rpc, _send
from tests.plugins.test_a2a_files import _part
from tests.plugins.test_a2a_progress import _until


def _start_blocking(url: str, text: str, ctx: str = "") -> tuple[threading.Thread, list]:
    """A blocking SendMessage in its own thread (it waits for the agent); its result lands in the list."""
    out: list = []
    t = threading.Thread(target=lambda: out.append(_send(url, text, ctx=ctx, immediate=False)), daemon=True)
    t.start()
    return t, out


def _wait_pending(adapter) -> str:
    assert _until(lambda: adapter._pending_order, 5)
    ctx = next(iter(adapter._pending_order))
    return ctx


def test_cancel_of_a_blocking_task_stops_its_turn(monkeypatch):
    adapter, url, _ = _adapter(monkeypatch, reply=None)
    stopped: list = []

    async def cancel_session_processing(session_key, **kwargs):
        stopped.append(session_key)

    adapter.cancel_session_processing = cancel_session_processing  # type: ignore[method-assign]

    def flow():
        thread, _ = _start_blocking(url, "long job")
        ctx = _wait_pending(adapter)
        task_id = adapter._pending_order[ctx][0]
        # _dispatch records the turn's session a moment after the task becomes pending.
        assert _until(lambda: task_id in adapter._task_sessions, 5)
        key = adapter._task_sessions[task_id]
        cancelled = _rpc(url, "CancelTask", {"id": task_id})["result"]
        assert _until(lambda: stopped, 5)
        thread.join(5)
        return key, cancelled

    key, cancelled = _live(adapter, flow)
    assert key and stopped == [key]
    assert cancelled["status"]["state"] == protocol.STATE_CANCELED


def test_async_request_on_a_context_with_a_running_blocking_task_is_rejected_busy(monkeypatch):
    adapter, url, seen = _adapter(monkeypatch, reply=None)

    def flow():
        thread, _ = _start_blocking(url, "blocking job")
        ctx = _wait_pending(adapter)
        immediate = _send(url, "async follow-up", ctx=ctx)
        task_id = adapter._pending_order[ctx][0]
        adapter._resolve_task(task_id, protocol.STATE_COMPLETED, "done")
        thread.join(5)
        return immediate

    task = _live(adapter, flow)
    assert task["status"]["state"] == protocol.STATE_REJECTED
    assert protocol.extract_text(task["status"]["message"]).startswith("context busy:")
    assert len(seen) == 1


@pytest.mark.parametrize("ip, remote", [("127.0.0.1", False), ("127.3.4.5", False), ("::1", False),
                                        ("10.1.2.3", True), ("2001:db8::1", True), ("", True)])
def test_files_only_for_loopback_callers(monkeypatch, tmp_path, ip, remote):
    ctx = "ctx-remote-" + str(abs(hash(ip)))
    folder = exchange.context_dir(ctx)
    folder.mkdir(parents=True)
    good = folder / "good.txt"
    good.write_text("ok")
    adapter, _, seen = _adapter(monkeypatch)
    msg = protocol.text_message(protocol.ROLE_USER, "take these", context_id=ctx)
    msg["parts"] += [_part(good, name="good.txt"), {"raw": "aGVsbG8=", "filename": "inline.bin"}]

    _live(adapter, lambda: adapter._rpc_message_send(1, {"message": msg}, "peer", client_ip=ip))
    text = seen[0].text
    if remote:
        assert f"[file refused: good.txt: {exchange.REMOTE_REFUSED}]" in text
        assert "saved at:" not in text
        assert "inline.bin" in text and "base64-encoded" in text  # old behaviour: a text note only
    else:
        assert "'good.txt' from the peer, saved at: " in text
        assert "'inline.bin' from the peer, saved at: " in text
        assert exchange.REMOTE_REFUSED not in text


def test_progress_goes_only_to_the_adapter_of_the_turns_profile(monkeypatch):
    from gateway.config import PlatformConfig
    from gateway.session_context import clear_session_vars, set_session_vars
    from plugins.platforms.a2a import adapter as mod
    from plugins.platforms.a2a.adapter import A2AAdapter

    got: list = []
    adapters = []
    for profile in ("alpha", "beta"):
        a = A2AAdapter(PlatformConfig(enabled=True, extra={"port": 0}))
        a._active_profile = profile
        a.note_progress = lambda ctx, text, _p=profile: got.append((_p, ctx, text))  # type: ignore[method-assign]
        adapters.append(a)
    monkeypatch.setattr(mod, "_live_adapters", adapters)

    tokens = set_session_vars(platform="a2a", chat_id="ctx-1", profile="beta")
    try:
        mod.on_interim_message(text="working on it")
    finally:
        clear_session_vars(tokens)
    assert got == [("beta", "ctx-1", "working on it")]
