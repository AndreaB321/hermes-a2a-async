"""Same-host file transfer for A2A (D9): the shared exchange area and every check on it.

All local agents run as one Unix user in one gateway process, each in its own profile home, so a
file moves as a copy (a reflink where the filesystem can) through ONE shared directory:
``<root>/a2a_exchange/<context_id>/``, where ``<root>`` is the Hermes ROOT home
(``hermes_constants.get_default_hermes_root(home=<this profile's home>)``: it strips a
``profiles/<name>`` suffix, so the default profile and every named profile name the same folder).

On the wire a file is an A2A v1.0 Part ``{"url": "file://...", "filename", "mediaType",
"metadata": {"size", "sha256"}}``. A receiver trusts nothing in it: the path must lie inside the
exchange folder of the message's own context, every component below the exchange root is opened
with ``O_NOFOLLOW`` (no symlink anywhere), the file must be regular, and size and sha256 must match.
Accepted files are copied into the receiver's own home; the sender's path is never handed on. No
hard link is ever made: a shared inode would let either side change the other's file.
A sender never sends a protected file (``outbound_refusal``): Hermes credential stores, the core
media-delivery deny-list, any file of a Hermes home outside its work areas, or a hard link.
Remote peers (non-loopback URL) are refused: the file:// URI only means something on this host."""

from __future__ import annotations

import errno
import hashlib
import ipaddress
import itertools
import logging
import mimetypes
import os
import re
import stat
import time
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any, NamedTuple, Optional

from agent.file_safety import get_read_block_error, hermes_credential_homes
from hermes_constants import get_default_hermes_root, get_hermes_home, mkdir_under_hermes_home

from . import protocol

logger = logging.getLogger(__name__)

EXCHANGE_DIR = "a2a_exchange"
FILES_DIR = "a2a_files"  # <caller home>/a2a_files/<context_id>/: result files a caller received
OUT_DIR = "out"  # <exchange>/<context_id>/out/: result files a receiving agent returned
MAX_FILE_BYTES = 100 * 1024 * 1024
MAX_FILES = 10
MAX_AGE_SECONDS = 7 * 86400
REMOTE_REFUSED = "file transfer to remote peers is not supported"
FILE_LINE = "[A2A_FILE]"
_FILE_LINE_RE = re.compile(r"^[ \t]*\[A2A_FILE\][ \t]*(\S.*?)[ \t]*$", re.MULTILINE)
_CHUNK = 1 << 20
# The work areas of a Hermes home (root or profile): the only places in a home a file may be sent
# from. Everything else there (SOUL.md, memories/, skills/, logs/, a2a_pending/, *.db, config
# backups, the source tree...) is refused.
SENDABLE_HOME_AREAS = ("workspace", "home", "cache", FILES_DIR, EXCHANGE_DIR, "image_cache", "audio_cache",
                       "video_cache", "document_cache", "browser_screenshots")


class FileRefused(Exception):
    """A file that may not cross: the message is the reason shown in ``[file refused: ...]``."""


def exchange_root() -> Path:
    return get_default_hermes_root(home=get_hermes_home()) / EXCHANGE_DIR


def _checked_context_id(context_id: str) -> str:
    """``context_id`` when it is one safe path component (ASCII letters, digits, ``-``, ``_``).
    Raises ValueError: any other id (``..``, ``/``, empty) could name a folder outside the root."""
    if not context_id or not protocol.is_file_safe_context_id(context_id):
        raise ValueError(f"unsafe context id for file transfer: {context_id!r}")
    return context_id


def context_dir(context_id: str) -> Path:
    """``<exchange root>/<context_id>``. Raises ValueError for an unsafe id."""
    return exchange_root() / _checked_context_id(context_id)


def _real_context_dir(context_id: str) -> str:
    """The context folder spelled under the REAL exchange root, its own name left unresolved, and
    refused (FileRefused) unless it is a real directory there: a symlink is never followed."""
    folder = context_dir(context_id)
    real = os.path.join(os.path.realpath(folder.parent), folder.name)
    try:
        st = os.lstat(real)
    except OSError:
        raise FileRefused("exchange folder missing") from None
    if not stat.S_ISDIR(st.st_mode):
        raise FileRefused("exchange folder of this context is not a real directory")
    return real


def refused_note(name: str, reason: str) -> str:
    return f"[file refused: {name + ': ' if name else ''}{reason}]"


def is_loopback_url(url: str) -> bool:
    host = (urllib.parse.urlsplit(url or "").hostname or "").lower().rstrip(".")
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _safe_name(name: str) -> str:
    base = os.path.basename(str(name or "").replace("\\", "/"))
    safe = re.sub(r"[^\w.\-]", "_", base).lstrip(".")[:120]
    return safe or "file"


def file_url(path: Path) -> str:
    return "file://" + urllib.request.pathname2url(str(path))


def file_part(path: Path, name: str, size: int, sha256: str) -> dict:
    return {"url": file_url(path), "filename": name,
            "mediaType": mimetypes.guess_type(name)[0] or "application/octet-stream",
            "metadata": {"size": size, "sha256": sha256}}


def file_parts(message: Any) -> list[dict]:
    """The ``file://`` parts of a Message / Artifact / params payload (v1.0 ``url`` member)."""
    msg = message.get("message", message) if isinstance(message, dict) else {}
    parts = msg.get("parts", []) if isinstance(msg, dict) else []
    return [p for p in parts if isinstance(p, dict) and str(p.get("url") or "").startswith("file:")]


def raw_parts(message: Any) -> list[dict]:
    msg = message.get("message", message) if isinstance(message, dict) else {}
    parts = msg.get("parts", []) if isinstance(msg, dict) else []
    return [p for p in parts if isinstance(p, dict) and isinstance(p.get("raw"), str)]


def task_file_parts(task: Any) -> list[dict]:
    """Every ``file://`` part of a Task's artifacts."""
    if not isinstance(task, dict):
        return []
    return [p for art in task.get("artifacts") or [] if isinstance(art, dict) for p in file_parts(art)]


# ── low-level: verified open, hash, copy ─────────────────────────────────────

def _open_below(base: Path, path: str) -> tuple[int, int, str]:
    """Open ``path`` inside ``base`` without following any symlink from ``base`` itself down
    (only ``base``'s parent is resolved): (file fd, parent dir fd, leaf name). Raises FileRefused."""
    if not path or not os.path.isabs(path) or os.path.normpath(path) != path:
        raise FileRefused("not a normalized absolute path")
    real_base = os.path.join(os.path.realpath(base.parent), base.name)
    rel = None
    for spelling in (str(base), real_base):
        candidate = os.path.relpath(path, spelling)
        if candidate != os.curdir and not candidate.startswith(os.pardir):
            rel = candidate
            break
    if rel is None:
        raise FileRefused("outside this context's exchange folder")
    parts = [base.name, *rel.split(os.sep)]
    try:
        dir_fd = os.open(os.path.dirname(real_base), os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        raise FileRefused("exchange folder missing") from None
    try:
        for comp in parts[:-1]:
            nxt = os.open(comp, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
            os.close(dir_fd)
            dir_fd = nxt
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except OSError as e:
        os.close(dir_fd)
        raise FileRefused("symlink in path" if e.errno in (errno.ELOOP, errno.ENOTDIR) else "not found") from None
    return fd, dir_fd, parts[-1]


def _sha256_fd(fd: int) -> str:
    h = hashlib.sha256()
    os.lseek(fd, 0, os.SEEK_SET)
    while chunk := os.read(fd, _CHUNK):
        h.update(chunk)
    return h.hexdigest()


def _copy(fd: int, dest: Path, expected_sha: str = "") -> str:
    """Copy the open file ``fd`` to the new file ``dest`` -> the sha256 of the copy. Never a hard
    link: sender and receiver each get their own inode, so neither can change the other's file.
    ``copy_file_range`` lets the kernel share extents copy-on-write where the filesystem can
    (a reflink); otherwise it is a plain copy. At most ``MAX_FILE_BYTES`` are copied (a file that
    grew past the limit is refused). ``expected_sha``: refuse (and remove) on mismatch."""
    out = os.open(dest, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        total, ranged = 0, hasattr(os, "copy_file_range")
        while total <= MAX_FILE_BYTES:
            want = MAX_FILE_BYTES + 1 - total
            if ranged:
                try:
                    n = os.copy_file_range(fd, out, want)
                except OSError as e:
                    if total or e.errno not in (errno.EXDEV, errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP,
                                                errno.EPERM, errno.EBADF):
                        raise
                    ranged = False
                    continue
            else:
                chunk = os.read(fd, min(_CHUNK, want))
                n = len(chunk)
                view = memoryview(chunk)
                while view:
                    view = view[os.write(out, view):]
            if not n:
                break
            total += n
        if total > MAX_FILE_BYTES:
            raise FileRefused("larger than the size limit")
        sha = _sha256_fd(out)
    except BaseException:
        os.close(out)
        dest.unlink(missing_ok=True)
        raise
    os.close(out)
    if expected_sha and sha != expected_sha.lower():
        dest.unlink(missing_ok=True)
        raise FileRefused("sha256 mismatch")
    return sha


def _unique(dest_dir: Path, name: str) -> Path:
    dest = dest_dir / name
    return dest if not os.path.lexists(dest) else dest_dir / f"{uuid.uuid4().hex[:8]}-{name}"


# ── sender: stage files into the exchange folder ─────────────────────────────

class Outbound(NamedTuple):
    """A file ``check_outbound`` accepted: its real path, and the size and identity it had then."""
    path: str
    size: int
    dev: int
    ino: int


class ProtectedFile(ValueError):
    """``check_outbound`` refused a protected file. The message names the file as the caller wrote
    it; ``real`` (its resolved path) and ``category`` are for the audit log, and ``files`` lists
    ``(real, category)`` of EVERY protected file of the call (this one first), each to be audited."""

    def __init__(self, raw: str, real: str, category: str):
        super().__init__(f"{raw} is a protected Hermes or credential file ({category}) and cannot be sent "
                         f"to another agent")
        self.real, self.category = real, category
        self.files = [(real, category)]


def _ids(paths: Any, follow: bool = True) -> set[tuple[int, int]]:
    """(st_dev, st_ino) of each of ``paths`` that exists (``follow``: through a symlink)."""
    ids = set()
    for p in paths:
        try:
            st = os.stat(p) if follow else os.lstat(p)
        except (FileNotFoundError, NotADirectoryError):
            continue
        ids.add((st.st_dev, st.st_ino))
    return ids


def _ancestor_ids(real: str) -> list[tuple[int, int]]:
    """(st_dev, st_ino) of each directory of the resolved path ``real``, its parent first, up to ``/``
    (never through a symlink: a resolved path has none)."""
    chain, cur = [], real
    while (parent := os.path.dirname(cur)) != cur:
        st = os.lstat(parent)
        chain.append((st.st_dev, st.st_ino))
        cur = parent
    return chain


def _account_home() -> Optional[str]:
    """The passwd home of the running account (core uses it only when ``$HOME`` is unset), or None
    where there is no passwd database or no entry for this uid."""
    try:
        import pwd
        return pwd.getpwuid(os.getuid()).pw_dir or None  # windows-footgun: ok — POSIX-only, after import pwd
    except (ImportError, KeyError):
        return None


def _credential_store_ids() -> tuple[set[tuple[int, int]], set[tuple[int, int]]]:
    """(files, dirs): identities of the home credential stores (``~/.netrc``, ``~/.ssh``...) of the
    user's homes, of the account's passwd home (also when ``$HOME`` points elsewhere) and of
    ``<h>/home`` (the HOME of tool subprocesses) of every Hermes home ``h``."""
    # Private core: the store names and the user-home list have no published form.
    from agent.file_safety import HOME_CREDENTIAL_DIRS, HOME_CREDENTIAL_FILES, resolved_home_credential_stores
    files, dirs = resolved_home_credential_stores()
    homes = [os.path.join(h, "home") for h in hermes_credential_homes()]
    if account := _account_home():
        homes.append(account)
    for sub in homes:
        files.update(os.path.join(sub, name) for name in HOME_CREDENTIAL_FILES)
        dirs.extend(os.path.join(sub, *d.split("/")) for d in HOME_CREDENTIAL_DIRS)
    return _ids(files), _ids(dirs)


def _home_entry(chain: list[tuple[int, int]]) -> Optional[tuple[str, tuple[int, int]]]:
    """For ``chain`` (the file's identity, then its directories upward): the DEEPEST Hermes home
    containing the file and the identity of the entry directly below that home, or None. Decided by
    identity, not spelling: a bind-mount or differently-cased spelling of a home is still that home."""
    homes = {}
    for h in map(str, hermes_credential_homes()):
        homes.update((i, h) for i in _ids([h]))
    for below, here in itertools.pairwise(chain):
        if here in homes:
            return homes[here], below
    return None


def outbound_refusal(real: str, st: os.stat_result) -> Optional[str]:
    """Why the regular file at resolved path ``real`` (``st`` is the stat of the opened file) may
    not be sent to a peer: a short category, or None. Inside a Hermes home only its work areas
    (files UNDER one of ``SENDABLE_HOME_AREAS``, never through a symlink) are sendable, judged against the DEEPEST home
    containing the file (a profile, not the root it lies in). Home containment and the home
    credential stores are matched by (device, inode). Fails closed: a check that raises refuses."""
    try:
        # Private core: the media-delivery deny-list has no public form without the media
        # allow-list and strict mode. tests/plugins/test_a2a_file_guard.py pins that it exists.
        from gateway.platforms.base import _path_under_denied_prefix
        chain = [(st.st_dev, st.st_ino), *_ancestor_ids(real)]
        cred_files, cred_dirs = _credential_store_ids()
        if get_read_block_error(real) or chain[0] in cred_files or not cred_dirs.isdisjoint(chain[1:]):
            return "credential store"
        entry = _home_entry(chain)
        if _path_under_denied_prefix(Path(real)):
            return "credential store" if entry else "system path"
        if entry and (entry[1] == chain[0]
                      or entry[1] not in _ids((os.path.join(entry[0], a) for a in SENDABLE_HOME_AREAS), follow=False)):
            return "Hermes home file"
        return "hard link" if st.st_nlink > 1 else None
    except Exception:
        logger.exception("A2A: protected-file check failed for %s; refusing it", real)
        return "could not be checked"


def _opened_path(fd: int, path: str, st: os.stat_result) -> Optional[str]:
    """The real path of the file open on ``fd`` (``st`` is its fstat), or None when it cannot be
    known. Linux: from ``/proc/self/fd``. Elsewhere: ``realpath(path)``, only if that path is still
    the opened file (same device and inode)."""
    try:
        real = os.readlink(f"/proc/self/fd/{fd}")
    except OSError:
        try:
            real = os.path.realpath(path)
            now = os.stat(real)
        except OSError:
            return None
        return real if (now.st_dev, now.st_ino) == (st.st_dev, st.st_ino) else None
    return real if os.path.isabs(real) and not real.endswith(" (deleted)") else None


def _check_one(raw: str) -> Outbound:
    """Judge one listed file -> its Outbound. Opens it first and judges what was opened, so the
    decision and the recorded identity are the same file. Raises ProtectedFile or ValueError."""
    path = os.path.abspath(os.path.expanduser(raw.strip()))
    try:
        if stat.S_ISLNK(os.lstat(path).st_mode):
            raise ValueError(f"symlink not allowed: {raw}")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        raise ValueError(f"symlink not allowed: {raw}" if os.path.islink(path) else f"file not found: {raw}") from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"not a regular file: {raw}")
        real = _opened_path(fd, path, st)
        if real is None:
            raise ProtectedFile(raw, path, "could not be checked")
        if category := outbound_refusal(real, st):
            raise ProtectedFile(raw, real, category)
        if st.st_size > MAX_FILE_BYTES:
            raise ValueError(f"file larger than {MAX_FILE_BYTES // (1024 * 1024)} MB: {raw}")
        return Outbound(real, st.st_size, st.st_dev, st.st_ino)
    finally:
        os.close(fd)


# A longer list is refused, but its first entries are still judged so a protected one is audited.
_JUDGED_ENTRIES = 50


def check_outbound(paths: Any) -> list[Outbound]:
    """Validate the ``files`` argument of a2a_call -> the accepted files, each by its real path. A
    symlink as the file itself is refused, and so is a protected file (``outbound_refusal``:
    raises ProtectedFile). Raises ValueError; one refused file refuses the whole call. Every file
    is judged, so each protected one is in the raised ProtectedFile's ``files`` (for the audit)
    even when another file, a malformed entry or the count refused the call; a protected file's
    error takes precedence. Only the first ``_JUDGED_ENTRIES`` entries are opened."""
    if not isinstance(paths, list):
        raise ValueError("'files' must be a list of file paths")
    out, protected, errors = [], [], []
    for raw in paths[:_JUDGED_ENTRIES]:
        if not (isinstance(raw, str) and raw.strip()):
            continue
        try:
            out.append(_check_one(raw))
        except ProtectedFile as e:
            protected.append(e)
        except ValueError as e:
            errors.append(e)
    if protected:
        protected[0].files = [f for e in protected for f in e.files]
        raise protected[0]
    if not all(isinstance(p, str) and p.strip() for p in paths):
        raise ValueError("'files' must be a list of file paths")
    if len(paths) > MAX_FILES:
        raise ValueError(f"at most {MAX_FILES} files per call")
    if errors:
        raise errors[0]
    return out


def stage_outbound(files: list[Outbound], context_id: str, scope: str) -> list[dict]:
    """Copy each file into ``<exchange>/<context_id>/<scope>-<name>`` -> its file parts. The
    context folder must be a real directory (never a symlink); each source is opened without
    following a symlink and must still be the regular file (same device and inode, same size)
    ``check_outbound`` judged: a path component swapped since then cannot make it copy another."""
    folder = context_dir(context_id)
    if not os.path.lexists(folder):
        mkdir_under_hermes_home(folder)
    try:
        _real_context_dir(context_id)
    except FileRefused as e:
        raise ValueError(f"{e}: {folder}") from None
    parts = []
    for path, size, dev, ino in files:
        name = os.path.basename(path)
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except OSError as e:
            if e.errno == errno.ELOOP:
                raise ValueError(f"symlink not allowed: {path}") from None
            raise
        try:
            st = os.fstat(fd)
            if (not stat.S_ISREG(st.st_mode) or (st.st_dev, st.st_ino) != (dev, ino) or st.st_size != size
                    or st.st_size > MAX_FILE_BYTES):
                raise ValueError(f"not the regular file of {size} bytes that was checked: {path}")
            dest = _unique(folder, f"{scope[:12]}-{_safe_name(name)}")
            sha = _copy(fd, dest)
            parts.append(file_part(dest, name, st.st_size, sha))
        finally:
            os.close(fd)
    return parts


def remove_staged(parts: list[dict], context_id: str) -> None:
    """Undo ``stage_outbound`` for a send that was refused: unlink the files named by ``parts``
    (what it returned), only regular files directly inside this context's folder, no symlink
    followed; then the folder if that left it empty. Best effort, never raises."""
    try:
        folder = context_dir(context_id)
        dir_fd = os.open(os.path.join(os.path.realpath(folder.parent), folder.name),
                         os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except (OSError, ValueError):
        return
    try:
        for part in parts:
            path = urllib.request.url2pathname(urllib.parse.urlsplit(str(part.get("url") or "")).path)
            name = os.path.basename(path)
            if not name or os.path.dirname(path) not in (str(folder), os.path.join(os.path.realpath(folder.parent), folder.name)):
                continue
            try:
                if stat.S_ISREG(os.stat(name, dir_fd=dir_fd, follow_symlinks=False).st_mode):
                    os.unlink(name, dir_fd=dir_fd)
            except OSError:
                continue
    finally:
        os.close(dir_fd)
    try:
        os.rmdir(folder)  # only succeeds when empty
    except OSError:
        pass


# ── receiver: verify a file:// part and copy it into the receiver's home ─────

def import_part(part: dict, context_id: str, dest_dir: Path, prefix: str = "") -> Path:
    """Verify one ``file://`` part against ``<exchange>/<context_id>/`` and copy it into
    ``dest_dir``. Returns the local path; raises FileRefused."""
    url = urllib.parse.urlsplit(str(part.get("url") or ""))
    if url.scheme != "file" or url.netloc not in ("", "localhost"):
        raise FileRefused("not a local file:// URI")
    meta = part.get("metadata")
    if not isinstance(meta, dict):
        meta = {}
    size, sha = meta.get("size"), str(meta.get("sha256") or "")
    if not isinstance(size, int) or isinstance(size, bool) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha):
        raise FileRefused("size or sha256 missing")
    if size > MAX_FILE_BYTES:
        raise FileRefused("larger than the size limit")
    fd, dir_fd, leaf = _open_below(context_dir(context_id), urllib.request.url2pathname(url.path))
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise FileRefused("not a regular file")
        if st.st_size != size:
            raise FileRefused("size mismatch")
        mkdir_under_hermes_home(dest_dir)
        dest = _unique(dest_dir, prefix + _safe_name(part.get("filename") or leaf))
        _copy(fd, dest, expected_sha=sha)
        return dest
    finally:
        os.close(fd)
        os.close(dir_fd)


def import_parts(parts: list[dict], context_id: str, dest_dir: Path, prefix: str = "") -> tuple[list[Path], list[str]]:
    """(accepted local paths, refusal notes) for the file parts of one message / task."""
    paths, notes = [], []
    for i, part in enumerate(parts):
        name = _safe_name(part.get("filename") or "") if part.get("filename") else ""
        if i >= MAX_FILES:
            notes.append(refused_note(name, f"more than {MAX_FILES} files"))
            continue
        try:
            paths.append(import_part(part, context_id, dest_dir, prefix))
        except FileRefused as e:
            notes.append(refused_note(name, str(e)))
        except OSError as e:
            notes.append(refused_note(name, f"unreadable ({e.strerror or e})"))
    return paths, notes


def save_raw(part: dict, dest_dir: Path, prefix: str = "") -> Path:
    """An inline ``raw`` (base64) part, already within the request body cap, saved to ``dest_dir``."""
    import base64
    data = base64.b64decode(part["raw"], validate=True)
    mkdir_under_hermes_home(dest_dir)
    dest = _unique(dest_dir, prefix + _safe_name(part.get("filename") or "file"))
    with open(dest, "xb") as out:
        out.write(data)
    return dest


# ── returning results: [A2A_FILE] lines and attachments ──────────────────────

def split_file_lines(text: str) -> tuple[str, list[str]]:
    """(text without its ``[A2A_FILE] <path>`` lines, the paths)."""
    paths = _FILE_LINE_RE.findall(text or "")
    return (re.sub(r"\n{3,}", "\n\n", _FILE_LINE_RE.sub("", text or "")).strip() if paths else text), paths


def export_results(paths: list[str], context_id: str, task_id: str) -> tuple[list[dict], list[str], list[tuple[str, str]]]:
    """Result files of a task -> (file parts under ``<exchange>/<context_id>/out/``, refusal notes,
    ``(real, category)`` of each protected file refused, for the caller's audit). A file is
    accepted ONLY when the file actually opened lies inside the task's own context folder (its path
    read from the descriptor, so a parent swapped for a symlink cannot hide another file), which
    keeps every other Hermes home path (``.env``, ``auth.json``, other contexts) out, and when the
    sender's guard passes it (``outbound_refusal``: a hard link or credential store placed in the
    folder is refused). A refused file never refuses the others."""
    folder = context_dir(context_id)
    try:
        real_folder = _real_context_dir(context_id)
    except FileRefused as e:
        return [], [refused_note(os.path.basename(raw.strip()), str(e)) for raw in paths], []
    outside = f"only files inside {folder} can be returned"
    parts, notes, protected, seen = [], [], [], set()
    for raw in paths:
        name = os.path.basename(raw.strip())
        real = os.path.realpath(os.path.expanduser(raw.strip()))
        if real in seen:
            continue
        seen.add(real)
        if len(parts) >= MAX_FILES:
            notes.append(refused_note(name, f"more than {MAX_FILES} files"))
            continue
        if not os.path.isabs(os.path.expanduser(raw.strip())) or os.path.commonpath([real, real_folder]) != real_folder:
            notes.append(refused_note(name, outside))
            continue
        try:
            fd = os.open(real, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        except OSError:
            notes.append(refused_note(name, "not found"))
            continue
        try:
            st = os.fstat(fd)
            opened = _opened_path(fd, real, st)
            if opened is not None and os.path.commonpath([opened, real_folder]) != real_folder:
                notes.append(refused_note(name, outside))
                continue
            if not stat.S_ISREG(st.st_mode):
                notes.append(refused_note(name, "not a regular file within the size limit"))
                continue
            if category := ("could not be checked" if opened is None else outbound_refusal(opened, st)):
                protected.append((opened or real, category))
                notes.append(refused_note(name, f"protected Hermes or credential file ({category})"))
                continue
            if st.st_size > MAX_FILE_BYTES:
                notes.append(refused_note(name, "not a regular file within the size limit"))
                continue
            out = folder / OUT_DIR
            mkdir_under_hermes_home(out)
            dest = _unique(out, f"{task_id[:12]}-{_safe_name(name)}")
            sha = _copy(fd, dest)
            parts.append(file_part(dest, name, st.st_size, sha))
        except (OSError, FileRefused) as e:
            notes.append(refused_note(name, str(e)))
        finally:
            os.close(fd)
    return parts, notes, protected


def import_results(task: Any, context_id: str) -> str:
    """Caller side: verify the file parts of a peer's Task and copy them into
    ``<this home>/a2a_files/<context_id>/``; the lines to append to the reply text."""
    parts = task_file_parts(task)
    if not parts or not context_id:
        return ""
    if not protocol.is_file_safe_context_id(context_id):
        return "\n".join(refused_note(_safe_name(p.get("filename") or ""), "unsafe context id") for p in parts)
    paths, notes = import_parts(parts, context_id, get_hermes_home() / FILES_DIR / context_id)
    lines = [f"[file received: {p}]" for p in paths] + notes
    return "\n".join(lines)


# ── clean-up ─────────────────────────────────────────────────────────────────

def _age_reference(st: os.stat_result) -> float:
    # The later of mtime and ctime: when the entry arrived here (also for one made by an older
    # version as a hard link, which kept the original's mtime).
    return max(st.st_mtime, st.st_ctime)


def cleanup(home: Optional[Path] = None, max_age: float = MAX_AGE_SECONDS, now: Optional[float] = None) -> int:
    """Delete files older than ``max_age`` under ``<root>/a2a_exchange/`` and
    ``<home>/a2a_files/``, then the directories left empty. Returns the files removed."""
    home = Path(home) if home is not None else get_hermes_home()
    cutoff = (now if now is not None else time.time()) - max_age
    removed, emptied = 0, set()
    for top in (get_default_hermes_root(home=home) / EXCHANGE_DIR, home / FILES_DIR):
        if not top.is_dir() or top.is_symlink():
            continue
        for dirpath, dirnames, filenames in os.walk(top, topdown=False):
            for name in filenames:
                path = os.path.join(dirpath, name)
                try:
                    if _age_reference(os.lstat(path)) < cutoff:
                        os.unlink(path)
                        removed += 1
                        emptied.add(dirpath)
                except OSError:
                    continue
            for name in dirnames:
                path = os.path.join(dirpath, name)
                try:
                    if os.path.islink(path):
                        if _age_reference(os.lstat(path)) < cutoff:
                            os.unlink(path)
                    elif not os.listdir(path) and (path in emptied or os.lstat(path).st_mtime < cutoff):
                        os.rmdir(path)
                        emptied.add(dirpath)
                except OSError:
                    continue
    return removed

