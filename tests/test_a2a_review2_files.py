"""A2A same-host file transfer (D9), path safety: a symlink sent as a file, an unsafe context id
on a send with files, and a context folder that is a symlink are refused, and nothing is written
outside the exchange root."""

from __future__ import annotations

import hashlib
import os
import re
import time
import urllib.error
from pathlib import Path

import pytest

from plugins.platforms.a2a import exchange, protocol, tools
from tests.plugins.test_a2a_async_client import _call, _config, _home


def _tree(top: Path) -> set[str]:
    """Every entry below ``top`` (symlinks not followed)."""
    found = set()
    for dirpath, dirnames, filenames in os.walk(top):
        found.update(os.path.join(dirpath, n) for n in dirnames + filenames)
    return found


def _part(path: Path, name: str) -> dict:
    data = path.read_bytes()
    return exchange.file_part(path, name, len(data), hashlib.sha256(data).hexdigest())


# ── G1: a symlink is never sent as a file ────────────────────────────────────

def test_check_outbound_refuses_a_symlink_and_accepts_a_plain_file(tmp_path):
    plain = tmp_path / "notes.txt"
    plain.write_text("hello")
    secret = tmp_path / "secret.txt"
    secret.write_text("API_KEY=x")
    link = tmp_path / "harmless.txt"
    link.symlink_to(secret)
    with pytest.raises(ValueError, match=re.escape(f"symlink not allowed: {link}")):
        exchange.check_outbound([str(link)])
    assert [(o.path, o.size) for o in exchange.check_outbound([str(plain)])] == [(os.path.realpath(plain), 5)]


def test_staging_refuses_a_file_swapped_after_the_check(tmp_path):
    src = tmp_path / "notes.txt"
    src.write_text("hello")
    secret = tmp_path / "secret.txt"
    secret.write_text("API_KEY=x")
    [checked] = exchange.check_outbound([str(src)])
    src.unlink()
    src.symlink_to(secret)  # swapped for a link between the check and the copy
    with pytest.raises(ValueError, match="symlink not allowed"):
        exchange.stage_outbound([checked], "ctx-swap-link", "rpc1")
    src.unlink()
    src.write_text("hello, but longer")  # swapped for another regular file
    with pytest.raises(ValueError, match="that was checked"):
        exchange.stage_outbound([checked], "ctx-swap-size", "rpc2")
    staged = [p for p in _tree(exchange.exchange_root()) if os.path.isfile(p)]
    assert staged == []


# ── G2: a send with files refuses an unsafe context id before writing anything ──

@pytest.mark.parametrize("bad", ["../../x", "/abs/x"])
def test_send_with_unsafe_context_id_writes_nothing(monkeypatch, tmp_path, bad):
    context_id = str(tmp_path / "abs" / "x") if bad.startswith("/") else bad
    src = tmp_path / "a.txt"
    src.write_text("x")
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=False)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://127.0.0.1:9/", ""))
    posted = []
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: posted.append(a) or {"result": {}})
    before = _tree(tmp_path)
    out = _call({"files": [str(src)], "context_id": context_id})
    assert "unsafe context id for file transfer" in out and "nothing was sent" in out, out
    assert not posted
    assert _tree(tmp_path) == before


@pytest.mark.parametrize("bad", ["../escaped", "/abs/x", "a/b", ""])
def test_context_dir_refuses_an_unsafe_id(bad):
    with pytest.raises(ValueError, match="unsafe context id"):
        exchange.context_dir(bad)


def test_caller_side_import_refuses_an_unsafe_context_id(tmp_path):
    bad = "../../escaped"
    outside = Path(os.path.normpath(exchange.exchange_root() / bad))
    outside.mkdir(parents=True)
    (outside / "r.bin").write_bytes(b"result")
    before = _tree(tmp_path)
    task = {"artifacts": [{"parts": [_part(outside / "r.bin", "r.bin")]}]}
    lines = exchange.import_results(task, bad)
    assert "[file refused: r.bin: unsafe context id]" in lines and "[file received:" not in lines
    assert _tree(tmp_path) == before


# ── G3: a context folder that is a symlink is refused everywhere ─────────────

def test_symlinked_context_folder_refused_for_import_export_and_staging(tmp_path):
    ctx = "ctx-linked"
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "r.bin").write_bytes(b"not for the peer")
    exchange.exchange_root().mkdir(parents=True)
    folder = exchange.context_dir(ctx)
    folder.symlink_to(elsewhere, target_is_directory=True)
    before = _tree(tmp_path)

    # import: by the link's spelling and by the target's
    dest = _home() / "received"
    parts = [_part(elsewhere / "r.bin", "direct.bin"),
             {**_part(elsewhere / "r.bin", "via-link.bin"), "url": exchange.file_url(folder / "r.bin")}]
    paths, notes = exchange.import_parts(parts, ctx, dest)
    assert paths == [] and len(notes) == 2, notes
    # export: a result file named through the link or at the target
    out_parts, out_notes, protected = exchange.export_results([str(folder / "r.bin"), str(elsewhere / "r.bin")], ctx, "task1")
    assert out_parts == [] and len(out_notes) == 2 and protected == [], out_notes
    assert all("not a real directory" in n for n in out_notes)
    # staging: a send's files are not copied through the link
    src = tmp_path / "a.txt"
    src.write_text("x")
    checked = exchange.check_outbound([str(src)])
    before_src = _tree(tmp_path)
    with pytest.raises(ValueError, match="not a real directory"):
        exchange.stage_outbound(checked, ctx, "rpc1")

    assert _tree(tmp_path) == before_src == before | {str(src)}
    assert sorted(p.name for p in elsewhere.iterdir()) == ["r.bin"]


# ── a send that is refused takes its staged copies back ──────────────────────

def _send_with_files(monkeypatch, tmp_path, answer, *, is_async=False):
    """One a2a_call with two files to context ``ctx-sent``; ``answer`` is the peer's reply (a dict) or
    an exception to raise. -> (tool output, the staged files that remain)."""
    files = []
    for name in ("a.txt", "b.txt"):
        f = tmp_path / name
        f.write_text(name)
        files.append(str(f))
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=is_async)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://127.0.0.1:9/", ""))
    seen_at_post: list = []

    def post(*a, **k):
        seen_at_post.append(sorted(os.path.basename(p) for p in _tree(exchange.exchange_root()) if os.path.isfile(p)))
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setattr(tools, "_http_post_json", post)
    out = _call({"files": files, "context_id": "ctx-sent"})
    assert len(seen_at_post) == 1 and len([n for n in seen_at_post[0] if n.endswith(("a.txt", "b.txt"))]) == 2, out
    return out, [p for p in _tree(exchange.exchange_root()) if os.path.isfile(p)]


def _task(state: str) -> dict:
    return {"result": {"task": {"id": "t1", "contextId": "ctx-sent", "status": {"state": state}}}}


@pytest.mark.parametrize("answer", [
    urllib.error.URLError("connection refused"),
    urllib.error.HTTPError("http://127.0.0.1:9/", 500, "boom", {}, None),
    {"error": {"code": -32000, "message": "busy"}},
    _task(protocol.STATE_REJECTED),
], ids=["network", "http", "jsonrpc-error", "rejected"])
@pytest.mark.parametrize("is_async", [False, True])
def test_refused_send_removes_its_staged_files(monkeypatch, tmp_path, answer, is_async):
    kept = exchange.context_dir("ctx-sent") / "other-rpc-keep.txt"  # not staged by this call
    kept.parent.mkdir(parents=True)
    kept.write_text("keep")
    _out, left = _send_with_files(monkeypatch, tmp_path, answer, is_async=is_async)
    assert [p for p in left if p != str(kept)] == [] and kept.exists()
    kept.unlink()
    out, left = _send_with_files(monkeypatch, tmp_path, answer, is_async=is_async)
    assert left == [] and not exchange.context_dir("ctx-sent").exists(), out  # the empty folder goes too


def test_accepted_send_keeps_its_staged_files(monkeypatch, tmp_path):
    _out, left = _send_with_files(monkeypatch, tmp_path, _task(protocol.STATE_COMPLETED))
    assert len(left) == 2


def test_remove_staged_unlinks_only_regular_files_directly_in_the_folder(tmp_path):
    folder = exchange.context_dir("ctx-rm")
    folder.mkdir(parents=True)
    outside = tmp_path / "outside.txt"
    outside.write_text("mine")
    (folder / "link.txt").symlink_to(outside)
    (folder / "sub").mkdir()
    (folder / "sub" / "deep.txt").write_text("deep")
    (folder / "ok.txt").write_text("ok")
    parts = [_part(outside, "outside.txt"),
             {**_part(outside, "link.txt"), "url": exchange.file_url(folder / "link.txt")},
             {**_part(outside, "deep.txt"), "url": exchange.file_url(folder / "sub" / "deep.txt")},
             _part(folder / "ok.txt", "ok.txt")]
    exchange.remove_staged(parts, "ctx-rm")
    assert outside.exists() and (folder / "link.txt").is_symlink() and (folder / "sub" / "deep.txt").exists()
    assert not (folder / "ok.txt").exists() and folder.exists()


# ── limits that exist in exchange.py, each pinned ────────────────────────────

def test_check_outbound_refuses_more_than_max_files(tmp_path):
    paths = []
    for i in range(exchange.MAX_FILES + 1):
        f = tmp_path / f"f{i}.txt"
        f.write_text("x")
        paths.append(str(f))
    with pytest.raises(ValueError, match=f"at most {exchange.MAX_FILES} files per call"):
        exchange.check_outbound(paths)
    assert len(exchange.check_outbound(paths[:exchange.MAX_FILES])) == exchange.MAX_FILES


def test_inbound_import_refuses_files_beyond_max_files(tmp_path):
    folder = exchange.context_dir("ctx-many")
    folder.mkdir(parents=True)
    src = folder / "f.txt"
    src.write_text("x")
    parts = [_part(src, "f.txt")] * (exchange.MAX_FILES + 1)  # every one of them is valid
    paths, notes = exchange.import_parts(parts, "ctx-many", tmp_path / "dest")
    assert len(paths) == exchange.MAX_FILES
    assert notes == [f"[file refused: f.txt: more than {exchange.MAX_FILES} files]"]


def test_inbound_import_refuses_a_declared_size_over_the_limit(monkeypatch, tmp_path):
    monkeypatch.setattr(exchange, "MAX_FILE_BYTES", 4)
    folder = exchange.context_dir("ctx-big")
    folder.mkdir(parents=True)
    src = folder / "f.txt"
    src.write_text("ab")  # the file itself is small: only the declared size is over the limit
    part = exchange.file_part(src, "f.txt", 10, hashlib.sha256(b"ab").hexdigest())
    with pytest.raises(exchange.FileRefused, match="larger than the size limit"):
        exchange.import_part(part, "ctx-big", tmp_path / "dest")


@pytest.mark.parametrize("ranged", [True, False])
def test_copy_refuses_data_over_the_cap_whatever_the_declared_size(monkeypatch, tmp_path, ranged):
    monkeypatch.setattr(exchange, "MAX_FILE_BYTES", 4)
    if not ranged:
        monkeypatch.delattr(os, "copy_file_range", raising=False)
    src = tmp_path / "grown.bin"
    src.write_bytes(b"0123456789")  # declared small, grew past the cap
    dest = tmp_path / "copy.bin"
    fd = os.open(src, os.O_RDONLY)
    try:
        with pytest.raises(exchange.FileRefused, match="larger than the size limit"):
            exchange._copy(fd, dest)
    finally:
        os.close(fd)
    assert not dest.exists()


def test_cleanup_removes_an_old_symlink_itself_and_does_not_follow_it(tmp_path):
    target_dir = tmp_path / "precious-dir"
    target_dir.mkdir()
    (target_dir / "keep.txt").write_text("keep")
    target_file = tmp_path / "precious.txt"
    target_file.write_text("keep")
    folder = exchange.context_dir("ctx-links")
    folder.mkdir(parents=True)
    (folder / "dirlink").symlink_to(target_dir, target_is_directory=True)
    (folder / "filelink").symlink_to(target_file)
    exchange.cleanup(None, exchange.MAX_AGE_SECONDS, time.time() + 8 * 86400)
    assert not os.path.lexists(folder / "dirlink") and not os.path.lexists(folder / "filelink")
    assert (target_dir / "keep.txt").read_text() == "keep" and target_file.read_text() == "keep"
