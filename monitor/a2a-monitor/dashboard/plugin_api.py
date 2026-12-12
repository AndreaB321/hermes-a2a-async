"""A2A monitor: dashboard API routes (mounted at /api/plugins/a2a-monitor/). Read-only.

The tasks come from ``a2a_tasks.py`` (the task view of this repository): installed, it sits next to this
file; in a checkout, it is ``scripts/a2a_tasks.py``. It is loaded from its source without writing a
bytecode cache, and the routes read the audit logs and async records of every profile under the Hermes
root. Nothing is written and no gateway is called. The joined tasks are kept until one of the files
read changes (its mtime or size), a file appears or one goes away."""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
import types
from collections import defaultdict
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

    def __init__(self, root: Path) -> None:
        self.data = tasks.load(root)
        tasks.join(self.data)
        found = tasks.parts(self.data)
        self.by_key = {key: (req, s, rec) for key, req, s, rec in found}
        self.rows = tasks.build_rows(self.data, found)


_lock = threading.Lock()
_cache: dict = {"signature": None, "snapshot": None}


def snapshot(root: Path) -> _Snapshot:
    with _lock:
        sig = signature(root)
        if _cache["signature"] != sig or _cache["snapshot"] is None:
            _cache["snapshot"] = _Snapshot(root)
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
                                       "last_start": None, "last_start_ts": None})
    for row in matching:  # newest first: the first row of a pair is its last task
        edge = edges[(row["caller"], row["peer"])]
        edge["total"] += 1
        edge["problems"] += row["state"] not in tasks.OK_STATES
        edge["unknown"] += row["state"] in tasks.UNKNOWN_STATES
        if edge["last_start_ts"] is None:
            edge.update(last_state=row["state"], last_start=row["start"], last_start_ts=row["start_ts"])
    for item in open_now:
        edges[(item["caller"], item["peer"])]["open"] += 1
    return [dict(caller=c, peer=p, **v) for (c, p), v in sorted(edges.items())]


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
    return {
        "ok": True,
        "generated_at": _iso(now),
        "generated_ts": round(now, 3),
        "root": tasks.clean(str(root)),
        "rows": shown,
        "summary": summary,
        "agents": agents,
        "edges": _edges(matching, summary["open"]),
        "refused_files": sum(1 for r in matching if r["key"].startswith("refused|")),
    }


def task_payload(root: Path, key: str) -> dict:
    snap = snapshot(root)
    found = snap.by_key.get(key)
    if found is None:
        return {"ok": False, "error": "NotFound"}
    req, s, rec = found
    return {"ok": True, "row": tasks._row(key, req, s, rec, snap.data, full=True),
            "events": tasks.task_events(req, s, rec, snap.data)}


# ── routes (plain ``def``: FastAPI runs them in a worker thread, off the event loop) ──
@router.get("/tasks")
def get_tasks(since: str = DEFAULT_SINCE, limit: str = str(DEFAULT_LIMIT), problems: str = "0") -> dict:
    """Rows, summary, agents and caller->peer edges of the tasks started in the window."""
    try:
        _load_tasks_module()
        return tasks_payload(hermes_root(), since, limit, problems, time.time())
    except Exception as exc:  # the dashboard shows the error; a handler never raises to the client
        log.exception("a2a-monitor: GET /tasks failed")  # the traceback, never a request text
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
