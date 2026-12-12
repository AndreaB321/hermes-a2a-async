"""A2A file guard: ``a2a_call(files=[...])`` never sends a Hermes key file or a credential store to a
peer. Judged on the real path: credential stores and ``.env`` files, the media-delivery deny-list,
any file of a Hermes home outside its work areas, and hard links are refused; one refused file
refuses the whole call before anything is staged, and the refusal is audited."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway.platforms import base
from hermes_constants import get_default_hermes_root, get_hermes_home
from plugins.platforms.a2a import exchange, protocol, tools
from tests.plugins.test_a2a_async import _adapter
from tests.plugins.test_a2a_async_client import _call, _config

SECRET = "SECRET_TOKEN=hunter2-do-not-leak"


@pytest.fixture
def homes(monkeypatch, tmp_path):
    """A temporary Hermes root with profiles ``alpha`` (active) and ``beta``: (root, alpha, beta)."""
    root = tmp_path / "hroot"
    alpha, beta = root / "profiles" / "alpha", root / "profiles" / "beta"
    for home in (alpha, beta):
        (home / "workspace").mkdir(parents=True)
    (root / "config.yaml").write_text("model: x\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(alpha))
    # The media-delivery deny-list enumerates profiles under the root it froze at import.
    monkeypatch.setattr(base, "_HERMES_ROOT", root)
    assert Path(get_hermes_home()).resolve() == alpha.resolve()
    assert get_default_hermes_root().resolve() == root.resolve()
    return root.resolve(), alpha.resolve(), beta.resolve()


def _file(path: Path, text: str = SECRET) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _refused(path, category: str) -> exchange.ProtectedFile:
    with pytest.raises(exchange.ProtectedFile) as info:
        exchange.check_outbound([str(path)])
    assert info.value.category == category, info.value.category
    assert str(info.value) == (f"{path} is a protected Hermes or credential file ({category}) "
                               f"and cannot be sent to another agent")
    return info.value


# ── credential stores and Hermes key files ───────────────────────────────────

def test_env_in_the_root_home_is_refused(homes):
    root, _alpha, _beta = homes
    _refused(_file(root / ".env"), "credential store")


@pytest.mark.parametrize("name", ["auth.json", "config.yaml"])
def test_credential_files_of_a_sibling_profile_are_refused(homes, name):
    _root, _alpha, beta = homes
    _refused(_file(beta / name), "credential store")


@pytest.mark.parametrize("rel", ["SOUL.md", "memories/x.md", "config.yaml.bak-1", "a2a_pending/x.json"])
def test_key_files_of_the_active_profile_are_refused(homes, rel):
    _root, alpha, _beta = homes
    _refused(_file(alpha / rel), "Hermes home file")


def test_a_file_in_the_profile_workspace_is_accepted(homes):
    _root, alpha, _beta = homes
    src = _file(alpha / "workspace" / "report.txt", "quarterly numbers")
    [checked] = exchange.check_outbound([str(src)])
    assert (checked.path, checked.size) == (str(src), len("quarterly numbers"))


def test_an_ordinary_file_outside_any_hermes_home_is_accepted(homes, tmp_path):
    src = _file(tmp_path / "elsewhere" / "notes.txt", "hello")
    [checked] = exchange.check_outbound([str(src)])
    assert checked.path == os.path.realpath(src)


def test_env_inside_the_workspace_is_refused(homes):
    _root, alpha, _beta = homes
    _refused(_file(alpha / "workspace" / ".env"), "credential store")


def test_ssh_key_in_the_profile_subprocess_home_is_refused(homes):
    _root, alpha, _beta = homes
    _refused(_file(alpha / "home" / ".ssh" / "id_x"), "credential store")


@pytest.fixture
def user_home(monkeypatch, tmp_path) -> Path:
    home = tmp_path / "userhome"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home.resolve()


@pytest.mark.parametrize("name", [".netrc", ".git-credentials"])
def test_credential_files_in_the_user_home_are_refused(homes, user_home, name):
    _refused(_file(user_home / name), "credential store")


def test_pgpass_in_the_subprocess_home_of_a_sibling_profile_is_refused(homes):
    _root, _alpha, beta = homes
    _refused(_file(beta / "home" / ".pgpass"), "credential store")


def test_an_ordinary_file_in_the_user_home_is_accepted(homes, user_home):
    _file(user_home / ".netrc")
    src = _file(user_home / "notes.txt", "hello")
    [checked] = exchange.check_outbound([str(src)])
    assert checked.path == str(src)


@pytest.mark.parametrize("rel", [".ssh/id_ed25519", ".netrc", ".config/gh/hosts.yml"])
def test_credential_stores_of_the_account_home_are_refused_when_home_points_elsewhere(
        homes, user_home, tmp_path, monkeypatch, rel):
    """Core takes ``$HOME`` as the user home; the account's passwd home is covered as well."""
    pwd = pytest.importorskip("pwd")
    account = tmp_path / "account"
    account.mkdir()
    monkeypatch.delenv("HERMES_REAL_HOME", raising=False)
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(account)))
    _refused(_file(account.resolve() / rel), "credential store")
    src = _file(account / "notes.txt", "hello")
    [checked] = exchange.check_outbound([str(src)])
    assert checked.path == str(src.resolve())


@pytest.mark.parametrize("rel", [".config/x/settings.ini", ".gcloud/token"])
def test_a_deny_listed_path_outside_any_hermes_home_is_refused(homes, user_home, rel):
    """The media-delivery deny-list applies outside the Hermes homes too (these two names are on it
    and are not home credential stores)."""
    _refused(_file(user_home / rel), "system path")


@pytest.mark.skipif(not os.path.isfile("/etc/hostname") or os.path.islink("/etc/hostname"),
                    reason="needs a regular /etc/hostname")
def test_a_system_file_is_refused(homes):
    _refused("/etc/hostname", "system path")


# ── work areas: only files under them, never through a symlink ───────────────

def test_a_work_area_that_is_a_symlink_does_not_count(homes):
    _root, alpha, _beta = homes
    _file(alpha / "memories" / "x.md")
    (alpha / "workspace").rmdir()
    (alpha / "workspace").symlink_to(alpha / "memories", target_is_directory=True)
    err = _refused(alpha / "workspace" / "x.md", "Hermes home file")
    assert err.real == str(alpha / "memories" / "x.md")


@pytest.mark.parametrize("where", ["profile", "root"])
def test_a_file_named_like_a_work_area_directly_in_a_home_is_refused(homes, where):
    root, _alpha, beta = homes
    path = beta / "image_cache" if where == "profile" else root / "cache"
    _refused(_file(path), "Hermes home file")


# ── disguises: a symlinked directory, a ``..`` spelling, a hard link ─────────

def test_auth_json_reached_through_a_symlinked_directory_is_refused(homes, tmp_path):
    _root, _alpha, beta = homes
    _file(beta / "auth.json")
    innocent = tmp_path / "innocent"
    innocent.symlink_to(beta, target_is_directory=True)
    err = _refused(innocent / "auth.json", "credential store")
    assert err.real == str(beta / "auth.json")


def test_auth_json_spelled_with_dotdot_from_the_workspace_is_refused(homes):
    _root, alpha, _beta = homes
    _file(alpha / "auth.json")
    _refused(f"{alpha}/workspace/../auth.json", "credential store")


def test_a_hard_link_to_auth_json_in_the_workspace_is_refused(homes):
    _root, alpha, _beta = homes
    secret = _file(alpha / "auth.json")
    link = alpha / "workspace" / "notes.txt"
    os.link(secret, link)
    _refused(link, "hard link")


@pytest.mark.parametrize("name", ["SOUL.md", "config.yaml.bak-1"])
def test_a_home_file_reached_through_a_symlinked_directory_is_refused(homes, tmp_path, name):
    """Judged on the real path: core's own guard does not know these names, the plugin must."""
    _root, _alpha, beta = homes
    _file(beta / name)
    innocent = tmp_path / "innocent"
    innocent.symlink_to(beta, target_is_directory=True)
    err = _refused(innocent / name, "Hermes home file")
    assert err.real == str(beta / name)


def test_a_home_listed_under_an_alias_spelling_still_contains_its_files(homes, tmp_path, monkeypatch):
    """Containment is decided by directory identity, not by path prefix: a home spelled another way
    (here a symlink alias; a bind mount or a differently-cased name alike) still holds its files."""
    _root, alpha, _beta = homes
    alias = tmp_path / "alias"
    alias.symlink_to(alpha, target_is_directory=True)
    monkeypatch.setattr(exchange, "hermes_credential_homes", lambda: [alias])
    _refused(_file(alpha / "SOUL.md"), "Hermes home file")
    src = _file(alpha / "workspace" / "ok.txt", "fine")
    [checked] = exchange.check_outbound([str(src)])
    assert checked.path == str(src)


def _swap_on_realpath(monkeypatch, attacked: Path, folder: Path, target: Path) -> None:
    """Right after the guard's own ``os.path.realpath(attacked)`` resolves, swap ``folder`` (a parent
    of ``attacked``) for a symlink to ``target``: the race of a parent directory between two walks.
    Only a call made from the exchange module counts (the test suite's I/O guard resolves too)."""
    original = os.path.realpath

    def realpath(p, *a, **k):
        out = original(p, *a, **k)
        caller = sys._getframe(1).f_globals.get("__name__")
        if caller == exchange.__name__ and os.fspath(p) == str(attacked) and not folder.is_symlink():
            folder.rename(folder.with_name(folder.name + "-old"))
            folder.symlink_to(target, target_is_directory=True)
        return out
    monkeypatch.setattr(os.path, "realpath", realpath)


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc/self/fd")
def test_the_recorded_identity_is_the_file_that_was_judged(homes, tmp_path, monkeypatch):
    """A parent swapped right after the file was opened cannot make the guard judge one path and
    record another file: the judged path and the recorded identity are both the opened file's."""
    _root, alpha, _beta = homes
    _file(alpha / "SOUL.md")
    folder = tmp_path / "d"
    decoy = _file(folder / "SOUL.md", "harmless")
    decoy_st = decoy.stat()
    original = os.open
    swapped = []

    def open_then_swap(p, *a, **k):
        fd = original(p, *a, **k)
        caller = sys._getframe(1).f_globals.get("__name__")
        if caller == exchange.__name__ and os.fspath(p) == str(decoy) and not swapped:
            folder.rename(folder.with_name("d-old"))
            folder.symlink_to(alpha, target_is_directory=True)
            swapped.append(True)
        return fd
    monkeypatch.setattr(os, "open", open_then_swap)
    [checked] = exchange.check_outbound([str(decoy)])
    assert swapped
    opened = tmp_path / "d-old" / "SOUL.md"
    assert (checked.path, checked.dev, checked.ino) == (str(opened), decoy_st.st_dev, decoy_st.st_ino)


def test_without_proc_a_path_that_is_no_longer_the_opened_file_is_refused(homes, tmp_path, monkeypatch):
    """Where the descriptor's path cannot be read, the resolved path must still be the opened file."""
    _root, alpha, _beta = homes
    _file(alpha / "SOUL.md")
    folder = tmp_path / "d"
    decoy = _file(folder / "SOUL.md", "harmless")
    original = os.readlink

    def readlink(p, *a, **k):
        if os.fspath(p).startswith("/proc/self/fd/"):
            raise FileNotFoundError(p)
        return original(p, *a, **k)
    monkeypatch.setattr(os, "readlink", readlink)
    _swap_on_realpath(monkeypatch, decoy, folder, alpha)
    err = _refused(decoy, "could not be checked")
    assert err.real == str(decoy)


@pytest.mark.parametrize("seen", ["{} (deleted)", "relative/notes.txt"])
def test_a_descriptor_path_that_is_not_a_live_absolute_path_is_refused(homes, tmp_path, monkeypatch, seen):
    """``/proc/self/fd`` names a deleted file with a `` (deleted)`` suffix: not the path of a file."""
    src = _file(tmp_path / "elsewhere" / "notes.txt", "hello")
    original = os.readlink

    def readlink(p, *a, **k):
        if os.fspath(p).startswith("/proc/self/fd/"):
            return seen.format(src)
        return original(p, *a, **k)
    monkeypatch.setattr(os, "readlink", readlink)
    err = _refused(src, "could not be checked")
    assert err.real == str(src)


def test_the_accepted_path_is_the_real_path(homes, tmp_path):
    _root, alpha, _beta = homes
    src = _file(alpha / "workspace" / "report.txt", "data")
    alias = tmp_path / "ws"
    alias.symlink_to(alpha / "workspace", target_is_directory=True)
    [checked] = exchange.check_outbound([str(alias / "report.txt")])
    assert checked.path == str(src)


def test_staging_refuses_another_file_behind_a_swapped_parent_directory(homes, tmp_path):
    """The copy reads the file that was checked: a parent directory swapped for a symlink after
    the check, to a folder holding a same-named file of the same size, is refused at staging."""
    checked_dir = tmp_path / "share"
    _file(checked_dir / "f.txt", "hello")
    [checked] = exchange.check_outbound([str(checked_dir / "f.txt")])
    other = tmp_path / "other"
    _file(other / "f.txt", "HELLO")
    checked_dir.rename(tmp_path / "share-moved")
    checked_dir.symlink_to(other, target_is_directory=True)
    with pytest.raises(ValueError, match="that was checked"):
        exchange.stage_outbound([checked], "ctx-swap-dir", "rpc1")
    folder = exchange.context_dir("ctx-swap-dir")
    assert not folder.exists() or list(folder.iterdir()) == []


# ── fail closed ──────────────────────────────────────────────────────────────

def test_a_guard_that_raises_refuses_the_file_and_logs_the_traceback(homes, tmp_path, monkeypatch, caplog):
    def broken():
        raise RuntimeError("home lookup broke")
    monkeypatch.setattr(exchange, "hermes_credential_homes", broken)
    src = _file(tmp_path / "plain.txt", "hello")
    with caplog.at_level(logging.ERROR, logger=exchange.logger.name):
        _refused(src, "could not be checked")
    [record] = [r for r in caplog.records if r.name == exchange.logger.name]
    assert record.exc_info and record.exc_info[0] is RuntimeError


def test_core_internals_the_guard_uses_still_exist():
    """The guard imports a private core function (no public form exists); fail loudly on a rename."""
    from agent import file_safety
    assert callable(getattr(base, "_path_under_denied_prefix", None))
    assert callable(getattr(file_safety, "hermes_credential_homes", None))
    assert callable(getattr(file_safety, "resolved_home_credential_stores", None))
    assert ".netrc" in file_safety.HOME_CREDENTIAL_FILES and ".ssh" in file_safety.HOME_CREDENTIAL_DIRS


# ── the tool: one bad file refuses the whole call, nothing staged, audited ───

def test_one_protected_file_among_good_ones_refuses_the_call(homes, tmp_path, monkeypatch):
    root, alpha, _beta = homes
    good1 = _file(alpha / "workspace" / "a.txt", "one")
    good2 = _file(tmp_path / "b.txt", "two")
    secret = _file(root / ".env")
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=False)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://127.0.0.1:9/", ""))
    posted = []
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: posted.append(a) or {"result": {}})
    out = _call({"files": [str(good1), str(secret), str(good2)]})
    assert out == (f"Error: {secret} is a protected Hermes or credential file (credential store) and cannot "
                   f"be sent to another agent; nothing was sent.")
    assert SECRET not in out and "hunter2" not in out
    assert not posted
    staged = [p for p in exchange.exchange_root().rglob("*") if p.is_file()] if exchange.exchange_root().exists() else []
    assert staged == []
    audit = [json.loads(line) for line in (alpha / "a2a_audit.jsonl").read_text(encoding="utf-8-sig").splitlines()]
    assert [(r["direction"], r["peer"], r["summary"]) for r in audit] == [
        ("outbound", "peer", f"file refused (credential store): {secret}")]


def _send(monkeypatch, files: list) -> tuple[str, list]:
    _config(monkeypatch, "http://127.0.0.1:9/", is_async=False)
    monkeypatch.setattr(tools, "_peer_endpoint", lambda *a: ("http://127.0.0.1:9/", ""))
    posted = []
    monkeypatch.setattr(tools, "_http_post_json", lambda *a, **k: posted.append(a) or {"result": {}})
    return _call({"files": [str(f) for f in files]}), posted


def _audited(home: Path) -> list[str]:
    lines = (home / "a2a_audit.jsonl").read_text(encoding="utf-8-sig").splitlines()
    return [json.loads(line)["summary"] for line in lines]


def _nothing_staged() -> bool:
    root = exchange.exchange_root()
    return not root.exists() or not [p for p in root.rglob("*") if p.is_file()]


def _protected_error(raw, category: str) -> str:
    return (f"Error: {raw} is a protected Hermes or credential file ({category}) and cannot be sent to "
            f"another agent; nothing was sent.")


@pytest.mark.parametrize("first", ["missing", "directory"])
def test_a_protected_file_is_audited_when_an_earlier_file_fails(homes, tmp_path, monkeypatch, first):
    root, alpha, _beta = homes
    secret = _file(root / ".env")
    other = tmp_path / "nope" if first == "missing" else tmp_path
    out, posted = _send(monkeypatch, [other, secret])
    assert out == _protected_error(secret, "credential store")
    assert _audited(alpha) == [f"file refused (credential store): {secret}"]
    assert not posted and _nothing_staged()


def test_a_protected_file_over_the_size_limit_is_audited(homes, monkeypatch):
    _root, alpha, _beta = homes
    big = alpha / "SOUL.md"
    with open(big, "wb") as fh:
        fh.truncate(exchange.MAX_FILE_BYTES + 1)
    out, posted = _send(monkeypatch, [big])
    assert out == _protected_error(big, "Hermes home file")
    assert _audited(alpha) == [f"file refused (Hermes home file): {big}"]
    assert not posted and _nothing_staged()


def test_every_protected_file_of_the_call_is_audited(homes, tmp_path, monkeypatch):
    root, alpha, _beta = homes
    secret, good, soul = _file(root / ".env"), _file(tmp_path / "ok.txt", "ok"), _file(alpha / "SOUL.md")
    out, posted = _send(monkeypatch, [secret, good, soul])
    assert out == _protected_error(secret, "credential store")
    assert _audited(alpha) == [f"file refused (credential store): {secret}",
                               f"file refused (Hermes home file): {soul}"]
    assert not posted and _nothing_staged()


@pytest.mark.parametrize("rest", ["blank", "too many"])
def test_a_protected_file_is_audited_when_the_list_itself_is_refused(homes, tmp_path, monkeypatch, rest):
    root, alpha, _beta = homes
    secret = _file(root / ".env")
    others = [" "] if rest == "blank" else [_file(tmp_path / f"f{i}.txt", "x") for i in range(exchange.MAX_FILES)]
    out, posted = _send(monkeypatch, [secret, *others])
    assert out == _protected_error(secret, "credential store")
    assert _audited(alpha) == [f"file refused (credential store): {secret}"]
    assert not posted and _nothing_staged()


def test_entries_beyond_the_judged_ones_are_not_opened(homes, tmp_path):
    root, _alpha, _beta = homes
    good = str(_file(tmp_path / "ok.txt", "ok"))
    secret = str(_file(root / ".env"))
    with pytest.raises(exchange.ProtectedFile):
        exchange.check_outbound([good] * (exchange._JUDGED_ENTRIES - 1) + [secret])
    with pytest.raises(ValueError, match=f"at most {exchange.MAX_FILES} files per call") as info:
        exchange.check_outbound([good] * exchange._JUDGED_ENTRIES + [secret])
    assert not isinstance(info.value, exchange.ProtectedFile)


@pytest.mark.parametrize("files", ["notes.txt", ["ok", 3], ["ok", ""]])
def test_a_malformed_files_argument_is_refused(homes, files):
    with pytest.raises(ValueError, match="'files' must be a list of file paths"):
        exchange.check_outbound(files)


def test_the_category_survives_a_long_path_in_the_audit_line(homes, monkeypatch):
    """The audit keeps 500 characters of a summary: the category comes before the path."""
    _root, alpha, _beta = homes
    secret = _file(alpha / "workspace" / Path(*["d" * 100] * 5) / ".env")
    assert len(str(secret)) > 500
    out, posted = _send(monkeypatch, [secret])
    assert out == _protected_error(secret, "credential store")
    [line] = _audited(alpha)
    assert line.startswith("file refused (credential store): ")
    assert not posted and _nothing_staged()


# ── returned files: an [A2A_FILE] line passes the same guard ────────────────

RET_CTX = "ctx-returns"


def _ctx_folder() -> Path:
    folder = exchange.context_dir(RET_CTX)
    folder.mkdir(parents=True)
    return folder


def _returned(paths: list) -> tuple[list[dict], list[str], list[tuple[str, str]]]:
    return exchange.export_results([str(p) for p in paths], RET_CTX, "task-ret")


def _part_path(part: dict) -> Path:
    return Path(urllib.request.url2pathname(urllib.parse.urlsplit(part["url"]).path))


def test_a_hard_link_to_a_credential_file_returned_from_the_context_folder_is_refused_and_audited(homes, monkeypatch):
    """A peer agent with a shell links a sibling profile's ``.env`` into the context folder and names
    it in its reply: the link is refused, nothing is copied out, and the refusal is audited."""
    _root, alpha, beta = homes
    folder = _ctx_folder()
    link = folder / "a"
    os.link(_file(beta / ".env"), link)
    adapter, _url, _seen = _adapter(monkeypatch)
    _state, reply, files = adapter._record_outcome("task-ret", RET_CTX, "peer", protocol.STATE_COMPLETED,
                                                   f"done\n[A2A_FILE] {link}")
    assert files == []
    assert reply == "done\n\n[file refused: a: protected Hermes or credential file (hard link)]"
    out = folder / exchange.OUT_DIR
    assert not out.exists() or list(out.iterdir()) == []
    audit = [json.loads(line) for line in (alpha / "a2a_audit.jsonl").read_text(encoding="utf-8-sig").splitlines()]
    assert [(r["direction"], r["peer"], r["task_id"], r["summary"], r["state"], r["context_id"])
            for r in audit if r.get("event") == "refused"] == [
        ("outbound", "peer", "task-ret", f"file refused (hard link): {os.path.realpath(link)}", "refused", RET_CTX)]


def test_a_returned_file_behind_a_parent_swapped_for_a_symlink_is_refused(homes, monkeypatch):
    """A directory of the returned path swapped for a symlink to another folder (here the profile
    home) after it was resolved and before the file is opened: judged on the opened file, refused,
    and the note does not name where the symlink led."""
    _root, alpha, _beta = homes
    folder = _ctx_folder()
    sub = folder / "sub"
    _file(sub / "SOUL.md", "harmless")
    _file(alpha / "SOUL.md")
    attacked = os.path.realpath(sub / "SOUL.md")
    original = os.open

    def swap_then_open(p, *a, **k):
        caller = sys._getframe(1).f_globals.get("__name__")
        if caller == exchange.__name__ and os.fspath(p) == attacked and not sub.is_symlink():
            sub.rename(folder / "sub-old")
            sub.symlink_to(alpha, target_is_directory=True)
        return original(p, *a, **k)
    adapter, _url, _seen = _adapter(monkeypatch)
    monkeypatch.setattr(os, "open", swap_then_open)
    _state, reply, files = adapter._record_outcome("task-ret", RET_CTX, "peer", protocol.STATE_COMPLETED,
                                                   f"done\n[A2A_FILE] {sub / 'SOUL.md'}")
    assert sub.is_symlink()
    assert files == []
    assert reply == f"done\n\n[file refused: SOUL.md: only files inside {folder} can be returned]"
    assert str(alpha) not in reply


def test_a_file_written_into_the_context_folder_is_returned(homes):
    folder = _ctx_folder()
    data = os.urandom(4096)
    src = folder / "result.bin"
    src.write_bytes(data)
    assert src.stat().st_nlink == 1
    [part], notes, protected = _returned([src])
    assert (notes, protected) == ([], [])
    assert part["metadata"] == {"size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    copy = _part_path(part)
    assert copy.parent == folder / exchange.OUT_DIR and copy.read_bytes() == data


def test_a_refused_returned_file_does_not_stop_the_others(homes, user_home):
    """Unlike a2a_call, one refused return does not void the reply: the other files still go out."""
    _root, _alpha, beta = homes
    folder = _ctx_folder()
    first, last = _file(folder / "one.txt", "one"), _file(folder / "two.txt", "two")
    os.link(_file(beta / ".env"), folder / "env-link")
    os.link(_file(user_home / ".netrc"), folder / "netrc-link")
    parts, notes, protected = _returned([first, folder / "env-link", folder / "netrc-link", last])
    assert [_part_path(p).read_text(encoding="utf-8") for p in parts] == ["one", "two"]
    assert notes == ["[file refused: env-link: protected Hermes or credential file (hard link)]",
                     "[file refused: netrc-link: protected Hermes or credential file (credential store)]"]
    assert protected == [(os.path.realpath(folder / "env-link"), "hard link"),
                         (os.path.realpath(folder / "netrc-link"), "credential store")]
