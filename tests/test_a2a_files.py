"""A2A same-host file transfer (D9): a2a_call ``files`` staged as file:// Parts in the shared exchange
folder, verified and linked into the receiver's own home; result files returned by ``[A2A_FILE]``
lines or turn attachments (sent after the final text); refusals; remote peers; clean-up."""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
import os
import re
import time
from pathlib import Path

import pytest

from gateway.platforms.event import ProcessingOutcome
from plugins.platforms.a2a import exchange, follower, protocol, tools
from tests.plugins.test_a2a_async import _adapter, _free_port, _live, _rpc
from tests.plugins.test_a2a_async_client import SESSION_KEY, FakeCtx, _call, _config, _home, _until


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for var in ("A2A_BEARER_TOKEN", "A2A_PEER_TOKENS", "A2A_HOST", "A2A_TRUSTED_PEERS"):
        monkeypatch.delenv(var, raising=False)
    yield
    for fol in list(follower._followers.values()):
        follower.stop_follower(fol)
    follower._contexts.clear()


def _sha(path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _file_agent(monkeypatch, out_size: int = 5 * 1024 * 1024, *, attach: bool = False, lines: tuple = ()):
    """Live adapter whose agent records the files it got, writes ``out_size`` bytes into the
    context folder named in the task and returns them by ``[A2A_FILE]`` line or (``attach``) as an
    attachment sent AFTER its final text, as the gateway does. ``lines``: extra reply lines."""
    adapter, url, seen = _adapter(monkeypatch, reply=None)
    got: dict = {"received": [], "out": []}

    async def handle_message(event):
        seen.append(event)
        got["text"] = event.text
        got["received"] += [(p, _sha(p)) for p in re.findall(r"saved at: (\S+)\]", event.text)]
        folder = Path(re.search(r"write it into (\S+)/ and", event.text).group(1))
        out = folder / "result.bin"
        out.write_bytes(os.urandom(out_size))
        got["out"].append(_sha(out))
        got["out_path"] = out
        chat, tid = event.source.chat_id, event.message_id
        key = adapter._task_sessions[tid]
        adapter._active_sessions[key] = asyncio.Event()  # the turn runs while it delivers
        try:
            body = "\n".join(["RESULT READY", *(() if attach else (f"[A2A_FILE] {out}",)), *lines])
            await adapter.send(chat, body, reply_to=tid, metadata={"notify": True})
            if attach:
                await adapter.send_document(chat, str(out), reply_to=tid)
        finally:
            adapter._active_sessions.pop(key, None)
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)

    adapter.handle_message = handle_message  # type: ignore[method-assign]
    return adapter, url, got


def _received(text: str) -> list[Path]:
    return [Path(p) for p in re.findall(r"\[file received: (\S+)\]", text)]


# ── G1: 20 MB there, 5 MB back, blocking and async ───────────────────────────

def test_blocking_round_trip_20mb_there_5mb_back(monkeypatch, tmp_path):
    src = tmp_path / "input.dat"
    src.write_bytes(os.urandom(20 * 1024 * 1024))
    peer, url, got = _file_agent(monkeypatch)
    _config(monkeypatch, url, is_async=False)
    out = _live(peer, lambda: _call({"files": [str(src)]}))
    [(path, sha)] = got["received"]
    assert sha == _sha(src) and Path(path).is_relative_to(_home() / "cache") and Path(path) != src
    [back] = _received(out)
    assert _sha(back) == got["out"][0] and back.is_relative_to(_home() / exchange.FILES_DIR)
    assert "RESULT READY" in out and "[A2A_FILE]" not in out


def test_async_round_trip_files_delivered_by_follower(monkeypatch, tmp_path):
    from gateway.config import PlatformConfig
    from plugins.platforms.a2a.adapter import A2AAdapter

    src = tmp_path / "input.dat"
    src.write_bytes(os.urandom(20 * 1024 * 1024))
    peer, url, got = _file_agent(monkeypatch)
    caller_port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(caller_port))
    caller = A2AAdapter(PlatformConfig(enabled=True, extra={"port": caller_port}))
    _config(monkeypatch, url, is_async=True)
    ctx = FakeCtx()
    follower.register_context(ctx)

    async def run():
        assert await peer.connect() and await caller.connect()
        try:
            out = await asyncio.to_thread(_call, {"files": [str(src)]})
            assert "accepted" in out, out
            assert await asyncio.to_thread(_until, lambda: ctx.calls, 30)
        finally:
            await caller.disconnect()
            await peer.disconnect()

    asyncio.run(run())
    assert got["received"][0][1] == _sha(src)
    [call] = ctx.calls
    assert call["session_key"] == SESSION_KEY
    [back] = _received(call["content"])
    assert _sha(back) == got["out"][0]


# ── every transfer is a copy: neither side can change the other's file ──────

def test_transferred_files_are_copies_in_both_directions(monkeypatch, tmp_path):
    src = tmp_path / "input.dat"
    data = os.urandom(4096)
    src.write_bytes(data)
    peer, url, got = _file_agent(monkeypatch, out_size=2048)
    _config(monkeypatch, url, is_async=False)
    out = _live(peer, lambda: _call({"files": [str(src)]}))
    # caller -> receiver: the receiver's copy is its own inode; writing it leaves the original alone
    received = Path(got["received"][0][0])
    assert os.stat(received).st_ino != os.stat(src).st_ino
    received.write_bytes(b"changed by the receiver")
    assert src.read_bytes() == data
    # receiver -> caller: the same for a result file
    [back] = _received(out)
    original = got["out_path"]
    returned = original.read_bytes()
    assert os.stat(back).st_ino != os.stat(original).st_ino
    back.write_bytes(b"changed by the caller")
    assert original.read_bytes() == returned


# ── G5: an attachment sent after the final text is part of the result ────────

def test_attachment_after_final_text_is_a_result_file(monkeypatch):
    peer, url, got = _file_agent(monkeypatch, out_size=1024, attach=True)
    _config(monkeypatch, url, is_async=False)
    out = _live(peer, lambda: _call({}))
    [back] = _received(out)
    assert _sha(back) == got["out"][0] and "RESULT READY" in out


# ── G2: inbound refusals ─────────────────────────────────────────────────────

def _part(path: Path, *, size=None, sha=None, name="f.txt") -> dict:
    data = path.read_bytes() if path.exists() else b""
    return exchange.file_part(path, name, len(data) if size is None else size,
                              hashlib.sha256(data).hexdigest() if sha is None else sha)


def test_inbound_refusals(monkeypatch, tmp_path):
    ctx = "ctx-refusals"
    folder = exchange.context_dir(ctx)
    folder.mkdir(parents=True)
    good = folder / "good.txt"
    good.write_text("ok")
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")
    other = exchange.context_dir("ctx-other")
    other.mkdir(parents=True)
    (other / "theirs.txt").write_text("theirs")
    (folder / "link.txt").symlink_to(outside)
    (folder / "linkdir").symlink_to(tmp_path)
    parts = [_part(good, name="good.txt"), _part(outside, name="outside.txt"),
             _part(other / "theirs.txt", name="theirs.txt"),
             {**_part(outside, name="link.txt"), "url": exchange.file_url(folder / "link.txt")},
             {**_part(outside, name="parent.txt"), "url": exchange.file_url(folder / "linkdir" / "outside.txt")},
             _part(good, size=3, name="size.txt"), _part(good, sha="0" * 64, name="sha.txt")]
    adapter, url, seen = _adapter(monkeypatch)
    msg = protocol.text_message(protocol.ROLE_USER, "take these", context_id=ctx)
    msg["parts"] += parts
    _live(adapter, lambda: _rpc(url, "SendMessage", {"message": msg}))
    text = seen[0].text
    assert re.search(r"'good.txt' from the peer, saved at: ", text)
    for name in ("outside.txt", "theirs.txt", "link.txt", "parent.txt", "size.txt", "sha.txt"):
        assert f"[file refused: {name}: " in text, (name, text)
    assert text.count("saved at:") == 1


# ── G3: result-file refusals ─────────────────────────────────────────────────

def test_result_file_refusals(monkeypatch):
    env = _home() / ".env"
    env.write_text("API_KEY=x")
    other = exchange.context_dir("ctx-someone-else")
    other.mkdir(parents=True)
    (other / "theirs.bin").write_bytes(b"theirs")
    peer, url, _got = _file_agent(monkeypatch, out_size=16,
                                  lines=(f"[A2A_FILE] {env}", "[A2A_FILE] ~/.env", f"[A2A_FILE] {other / 'theirs.bin'}"))
    _config(monkeypatch, url, is_async=False)
    out = _live(peer, lambda: _call({}))
    assert len(_received(out)) == 1  # the agent's own result.bin
    assert out.count("[file refused: .env: only files inside") == 2
    assert "[file refused: theirs.bin: only files inside" in out


# ── G4: remote peers ─────────────────────────────────────────────────────────

def test_files_to_remote_peer_refused_nothing_sent(monkeypatch, tmp_path):
    src = tmp_path / "a.txt"
    src.write_text("x")
    _config(monkeypatch, "http://203.0.113.7:9900/", is_async=False)
    sent = []
    monkeypatch.setattr(tools, "_http_json", lambda *a, **k: sent.append(a) or {})
    out = _call({"files": [str(src)]})
    assert exchange.REMOTE_REFUSED in out and "nothing was sent" in out and not sent
    assert not (exchange.exchange_root()).exists() or not any(exchange.exchange_root().iterdir())


def test_files_refused_when_card_points_rpc_off_host(monkeypatch, tmp_path):
    src = tmp_path / "a.txt"
    src.write_text("x")
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=False)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://203.0.113.7:9900/rpc", ""))
    posted = []
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: posted.append(a) or {})
    out = _call({"files": [str(src)]})
    assert exchange.REMOTE_REFUSED in out and not posted


# ── G6: clean-up ─────────────────────────────────────────────────────────────

def test_cleanup_removes_only_entries_older_than_7_days():
    later = time.time() + 8 * 86400
    old_ex = exchange.context_dir("ctx-old") / "old.bin"
    young_ex = exchange.context_dir("ctx-young") / "young.bin"
    old_in = _home() / exchange.FILES_DIR / "ctx-old" / "old.bin"
    young_in = _home() / exchange.FILES_DIR / "ctx-young" / "young.bin"
    for p in (old_ex, young_ex, old_in, young_in):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")
    for p in (young_ex, young_in):  # touched one hour before "now"
        os.utime(p, (later - 3600, later - 3600))
    assert contextvars.copy_context().run(exchange.cleanup, None, exchange.MAX_AGE_SECONDS, later) == 2
    assert young_ex.exists() and young_in.exists()
    assert not old_ex.exists() and not old_in.exists() and not old_ex.parent.exists()


def test_a_file_path_the_sandbox_does_not_mount_is_named_by_its_host_path(monkeypatch):
    from plugins.platforms.a2a.adapter import _agent_path
    monkeypatch.setattr("terminal_backends.credential_files.to_agent_visible_cache_path", lambda _path: None)
    assert _agent_path(Path("/srv/cache/report.txt")) == "/srv/cache/report.txt"
