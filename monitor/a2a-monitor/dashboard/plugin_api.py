"""A2A monitor: dashboard API routes (mounted at /api/plugins/a2a-monitor/). Read-only.

The tasks come from ``a2a_tasks.py`` (the task view of this repository): installed, it sits next to this
file; in a checkout, it is ``scripts/a2a_tasks.py``. It is loaded from its source without writing a
bytecode cache, and the routes read the audit logs and async records of every profile under the Hermes
root. Nothing is written and no gateway is called. The joined tasks are kept until one of the files
read changes (its mtime or size), a file appears or one goes away. An audit log is then read on from
where the last read stopped (``_Tail``), and only its lines of the last ``KEEP_S`` seconds are kept and
joined, with those of the tasks still open."""

from __future__ import annotations

import bisect
import hashlib
import io
import json
import logging
import os
import statistics
import sys
import threading
import time
import types
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Optional

from fastapi import APIRouter

router = APIRouter()
log = logging.getLogger(__name__)

_HERE = Path(__file__).resolve().parent
_MODULE = "a2a_monitor_tasks"
DEFAULT_SINCE = "24h"
DEFAULT_LIMIT = 200
MAX_LIMIT = 5000


tasks: Optional[types.ModuleType] = None  # a2a_tasks, set by _load_tasks_module()


def _load_tasks_module() -> types.ModuleType:
    """``a2a_tasks.py`` from this directory, else from the checkout's ``scripts/``, executed from its
    source (no ``__pycache__`` is written). Loaded at the first request, so that a missing file is an
    error the page shows rather than a route that never mounts."""
    global tasks
    if _MODULE in sys.modules:
        tasks = sys.modules[_MODULE]
        return tasks
    for path in (_HERE / "a2a_tasks.py", _HERE.parents[2] / "scripts" / "a2a_tasks.py"):
        if path.is_file():
            break
    else:
        raise ImportError("a2a_tasks.py is missing next to plugin_api.py")
    module = types.ModuleType(_MODULE)
    module.__file__ = str(path)
    sys.modules[_MODULE] = module  # dataclasses look their module up while the class is built
    try:
        exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), module.__dict__)
    except BaseException:
        del sys.modules[_MODULE]
        raise
    tasks = module
    return module


def hermes_root() -> Path:
    """``$HERMES_ROOT``; else the root of ``$HERMES_HOME`` (``<root>/profiles/<name>`` -> ``<root>``, any other
    home is a root itself); else ``~/.hermes``."""
    explicit = os.environ.get("HERMES_ROOT", "").strip()
    if explicit:
        return Path(explicit).expanduser()
    home = os.environ.get("HERMES_HOME", "").strip()
    if home:
        path = Path(home).expanduser()
        return path.parent.parent if path.parent.name == "profiles" else path
    return Path("~/.hermes").expanduser()


# ── cache ─────────────────────────────────────────────────────────────────────
def _stat(path: Path) -> Optional[tuple[int, int]]:
    try:
        st = path.stat()
    except OSError:
        return None
    return st.st_mtime_ns, st.st_size


def signature(root: Path) -> tuple:
    """What ``tasks.load`` reads: the profile list and, per home, the audit log and every record, each by
    name, mtime and size. Equal signatures mean the same input."""
    parts: list = [str(root), _stat(root / "profiles")]
    homes = [root]
    try:
        homes += sorted(Path(e.path) for e in os.scandir(root / "profiles") if e.is_dir())
    except OSError:
        pass
    for home in homes:
        parts.append((str(home), _stat(home / "a2a_audit.jsonl")))
        pending = home / tasks.PENDING_DIR
        try:
            entries = sorted(os.scandir(pending), key=lambda e: e.name)
        except OSError:
            parts.append((str(pending), None))
            continue
        for entry in entries:
            try:
                st = entry.stat()
            except OSError:
                parts.append((entry.path, None))
                continue
            parts.append((entry.path, st.st_mtime_ns, st.st_size))
    return tuple(parts)


class _Snapshot:
    """The joined tasks of one signature: the data, every task's parts by key and the rows."""

    def __init__(self, data) -> None:
        self.data = data
        tasks.join(self.data)
        found = tasks.parts(self.data)
        self.by_key = {key: (req, s, rec) for key, req, s, rec in found}
        self.rows = tasks.build_rows(self.data, found)


# The page's largest window is 7 days; one more day keeps every line of a task started inside it (its
# lines follow its start) and the 30 s around it that the joins of older lines look at.
KEEP_S = 8 * 86400
CHUNK = 8 << 20  # bytes read at a time: a long log is parsed and pruned piece by piece


def _keeper(data, horizon: float):
    """Whether a parsed line is kept: written after ``horizon``, or part of a task still open (a pending
    record names its peer task id and its context id; a line of an older version, which has neither,
    is kept when it lies within the 30 s windows the joins use around the record)."""
    pending = [r for r in data.records if r.kind == "pending"]
    tids = {r.task_id for r in pending}
    contexts = {r.context_id for r in pending if r.context_id}
    created = sorted(r.created_at for r in pending)
    window = tasks.RECORD_WINDOW + tasks.TEXT_WINDOW

    def keep(ln) -> bool:
        if ln.ts >= horizon or ln.tid in tids or (ln.context_id and ln.context_id in contexts):
            return True
        if ln.new or not created:
            return False
        i = bisect.bisect_left(created, ln.ts - tasks.TEXT_WINDOW)
        return i < len(created) and created[i] <= ln.ts + window
    return keep


class _Tail:
    """One audit log read incrementally. The bytes up to ``offset`` (whole lines only: a last line
    without its newline waits for the next read) are parsed into ``lines``, of which only those
    ``keep`` accepts stay; ``skipped`` counts the unusable lines among all of them. A file with another
    inode or shorter than ``offset`` was replaced or truncated: it is read again from the start."""

    def __init__(self) -> None:
        self.ino: Optional[int] = None
        self.offset = 0
        self.lines: list = []
        self.skipped: Counter = Counter()
        self.refused = 0  # refused lines met so far: they number the refused rows of the file

    def read(self, path: Path, keep) -> bool:
        """Read what was appended since the last read; False when the file is unreadable."""
        try:
            with open(path, "rb") as fh:
                st = os.fstat(fh.fileno())
                if st.st_ino != self.ino or st.st_size < self.offset:
                    self.__init__()
                    self.ino = st.st_ino
                self.lines = [ln for ln in self.lines if keep(ln)]
                fh.seek(self.offset)
                rest = b""
                while chunk := fh.read(CHUNK):
                    chunk = rest + chunk
                    end = chunk.rfind(b"\n") + 1
                    rest = chunk[end:]
                    if end:
                        start = len(self.lines)
                        self.refused = tasks.parse_lines(
                            io.StringIO(chunk[:end].decode("utf-8", errors="replace"), newline=None),
                            self.skipped, self.lines, self.refused)
                        self.lines[start:] = [ln for ln in self.lines[start:] if keep(ln)]
                        self.offset += end
        except FileNotFoundError:
            self.__init__()
        except OSError:
            self.__init__()
            return False
        return True


_lock = threading.Lock()
_cache: dict = {"signature": None, "snapshot": None}
_tails: dict[str, _Tail] = {}


def _read_tails(root: Path, now: float):
    """``tasks.load(root)`` with every audit log read through its ``_Tail``; tails of logs no longer
    under the root are dropped."""
    seen: set = set()
    keeper: list = []

    def audit(home: str, path: Path, data) -> None:
        if not keeper:  # the records of every home are loaded before the first audit log
            keeper.append(_keeper(data, now - KEEP_S))
        tail = _tails.setdefault(str(path), _Tail())
        seen.add(str(path))
        if not tail.read(path, keeper[0]):
            data.skipped["unreadable file"] += 1
            return
        data.skipped.update(tail.skipped)
        tasks.add_lines(home, tail.lines, data)

    data = tasks.load(root, audit)
    for path in set(_tails) - seen:
        del _tails[path]
    return data


def snapshot(root: Path) -> _Snapshot:
    with _lock:
        sig = signature(root)
        if _cache["signature"] != sig or _cache["snapshot"] is None:
            _cache["snapshot"] = _Snapshot(_read_tails(root, time.time()))
            _cache["signature"] = sig
        return _cache["snapshot"]


# ── payload ───────────────────────────────────────────────────────────────────
class _Args:
    """The filters ``tasks.select`` and ``tasks.summarize`` read (the CLI's argparse namespace)."""

    def __init__(self, since: Optional[float], problems: bool) -> None:
        self.since, self.problems = since, problems
        self.caller = self.peer = self.state = None


def _flag(value: str) -> bool:
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def _limit(value: str) -> int:
    n = int(str(value).strip())
    if n < 0:
        raise ValueError("limit must be 0 or more")
    return min(n, MAX_LIMIT) if n else MAX_LIMIT


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="seconds")


def _edges(matching: list[dict], open_now: list[dict]) -> list[dict]:
    edges: dict = defaultdict(lambda: {"total": 0, "open": 0, "problems": 0, "unknown": 0, "last_state": None,
                                       "last_problem": False, "last_start": None, "last_start_ts": None})
    for row in matching:  # newest first: the first row of a pair is its last task
        edge = edges[(row["caller"], row["peer"])]
        edge["total"] += 1
        edge["problems"] += row["problem"]
        edge["unknown"] += row["state"] in tasks.UNKNOWN_STATES
        if edge["last_start_ts"] is None:
            edge.update(last_state=row["state"], last_problem=row["problem"], last_start=row["start"], last_start_ts=row["start_ts"])
    for item in open_now:
        edges[(item["caller"], item["peer"])]["open"] += 1
    return [dict(caller=c, peer=p, **v) for (c, p), v in sorted(edges.items())]


def _agent_stats(names: list[str], matching: list[dict], open_now: list[dict]) -> list[dict]:
    """Per agent: the calls it made and received, the problems and the usual duration of those received,
    and the calls open at it now."""
    out = []
    for name in names:
        received = [r for r in matching if r["peer"] == name]
        durations = [r["duration_s"] for r in received if r["duration_s"] is not None]
        out.append({"name": name, "made": sum(r["caller"] == name for r in matching), "received": len(received),
                    "problems": sum(r["problem"] for r in received),
                    "questions": sum(r["question"] == "open" for r in received),
                    "open": sum(o["peer"] == name for o in open_now),
                    "median_duration_s": round(statistics.median(durations), 3) if durations else None})
    return out


def _version(payload: dict) -> str:
    """A hash of what the page shows: equal for two answers that differ only in when they were made."""
    summary = payload["summary"]
    doc = {**payload, "generated_at": None, "generated_ts": None,
           "summary": {**summary, "open": [{**o, "age_s": None} for o in summary["open"]]}}
    return hashlib.sha256(json.dumps(doc, sort_keys=True).encode()).hexdigest()[:16]


def tasks_payload(root: Path, since: str, limit: str, problems: str, now: float) -> dict:
    snap = snapshot(root)
    args = _Args(tasks.parse_since(since) if since.strip() else None, _flag(problems))
    matching = tasks.select(snap.rows, args)
    shown = matching[:_limit(limit)]
    summary = tasks.summarize(matching, len(shown), snap.data, args, now)
    if not args.problems:  # an open task stays in view whenever it started
        keys = {r["key"] for r in shown}
        shown = shown + [r for r in snap.rows if r["state"] == "open" and r["key"] not in keys]
    agents = sorted({name for r in matching + shown for name in (r["caller"], r["peer"])}
                    | {name for o in summary["open"] for name in (o["caller"], o["peer"])})
    payload = {
        "ok": True,
        "generated_at": _iso(now),
        "generated_ts": round(now, 3),
        "root": tasks.clean(str(root)),
        "rows": shown,
        "summary": summary,
        "agents": agents,
        "agent_stats": _agent_stats(agents, matching, summary["open"]),
        "edges": _edges(matching, summary["open"]),
        "refused_files": sum(1 for r in matching if r["key"].startswith("refused|")),
    }
    payload["version"] = _version(payload)
    return payload


# What needs a person: shown as a desktop notification, once per call.
QUESTION_AFTER = 300.0  # seconds a question may wait: the calling agent answers most of them itself
UNDELIVERED_AFTER = 120.0  # seconds a result may be refused: the next try often succeeds
ATTENTION_SPAN = 86400.0  # nothing older is reported


def attention_payload(root: Path, now: float) -> dict:
    """The questions no call has answered and the results the gateway keeps refusing."""
    snap = snapshot(root)
    items = []
    for row in snap.rows:
        since = row["start_ts"] + (row["duration_s"] or 0)
        rec = snap.by_key[row["key"]][2]
        if row["question"] == "open":
            kind, after = "question", QUESTION_AFTER
        elif row["state"] == "undelivered":
            kind, after = "undelivered", UNDELIVERED_AFTER
            since = (rec.refused_since if rec else None) or since
        else:
            continue
        if after <= now - since <= ATTENTION_SPAN:
            items.append({"key": row["key"], "kind": kind, "caller": row["caller"], "peer": row["peer"],
                          "text": tasks.clean(row["error"], 160), "session": row["session"],
                          "session_profile": row["session_profile"], "chat_delivers": row["chat_delivers"]})
    return {"ok": True, "items": items}


def task_payload(root: Path, key: str) -> dict:
    snap = snapshot(root)
    found = snap.by_key.get(key)
    if found is None:
        return {"ok": False, "error": "NotFound"}
    req, s, rec = found
    row = tasks._row(key, req, s, rec, snap.data, full=True)
    row["question"] = next((r["question"] for r in snap.rows if r["key"] == key), row["question"])
    return {"ok": True, "row": row,
            "events": tasks.task_events(req, s, rec, snap.data)}


# ── routes (plain ``def``: FastAPI runs them in a worker thread, off the event loop) ──
@router.get("/tasks")
def get_tasks(since: str = DEFAULT_SINCE, limit: str = str(DEFAULT_LIMIT), problems: str = "0", known: str = "") -> dict:
    """Rows, summary, agents and caller->peer edges of the tasks started in the window. ``known``: the
    ``version`` the page already has; when nothing it shows has changed, the answer says only that."""
    try:
        _load_tasks_module()
        payload = tasks_payload(hermes_root(), since, limit, problems, time.time())
        if known and known == payload["version"]:
            return {"ok": True, "unchanged": True,
                    **{k: payload[k] for k in ("version", "generated_at", "generated_ts")}}
        return payload
    except Exception as exc:  # the dashboard shows the error; a handler never raises to the client
        log.exception("a2a-monitor: GET /tasks failed")  # the traceback, never a request text
        return {"ok": False, "error": type(exc).__name__}


@router.get("/attention")
def get_attention() -> dict:
    """The calls that need a person (the page polls this while the app runs, also when it is not shown)."""
    try:
        _load_tasks_module()
        return attention_payload(hermes_root(), time.time())
    except Exception as exc:
        log.exception("a2a-monitor: GET /attention failed")
        return {"ok": False, "error": type(exc).__name__}


@router.get("/task")
def get_task(key: str = "") -> dict:
    """One task (its row with the full error and notes) and its lines and records, oldest first."""
    try:
        _load_tasks_module()
        return task_payload(hermes_root(), key)
    except Exception as exc:
        log.exception("a2a-monitor: GET /task failed")
        return {"ok": False, "error": type(exc).__name__}
