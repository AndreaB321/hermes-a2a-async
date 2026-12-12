"""Async inbound A2A tasks that a gateway restart interrupted are resumed once.

An admitted async (``returnImmediately``) task is recorded in ``<profile home>/a2a_inbound/<task id>.json``
until it ends: the ids, its scope (peer, owner, agent slug, tenant), the framed request exactly as the
agent read it (already wrapped by ``security.wrap_inbound``, file notes included), its chain hop, when it
was created and ``resumes``, and its push notification config when it has one (``push_url``, the callback
URL as the peer gave it, and ``push_config_id``; a config the peer creates or deletes later updates the
record): the restored task gets it back and pushes its outcome. When the gateway stops, such a task is not failed: its streams end and it
stays WORKING. At the next ``connect()``, ``restore`` brings each record back into the task store with
the same ids: in WORKING with one new turn (``NOTICE`` + the stored request) dispatched through the
adapter's own dispatch path, or, when it was already resumed once, is older than ``RESUME_WINDOW``, or
``plugins.entries.<plugin id>.resume_after_restart`` is false, FAILED with the adapter's interrupted
text, which the caller then receives once as before. A record that cannot be trusted is set aside as
``*.bad``. Blocking tasks are never recorded.

Only a gateway stop suspends a task (adapter.py ``disconnect``/``on_processing_complete``); the orphan
sweep leaves a suspended task alone, and one still suspended ``ABANDONED_AFTER`` after the runner stopped
draining (a restart-when-idle that was abandoned) is failed as interrupted. Every terminal transition of
a task removes its record (``TaskStore.on_terminal``); a record that cannot be removed is marked
``done``, or its id is kept in memory, so it is never resumed. When restore fails a task as interrupted
it also clears the gateway's resume-pending flag of its session, unless a turn runs there. A task whose session
already runs or queues a turn at the start, or that the gateway is not ready to take, is failed as
interrupted, never dispatched beside it. An ``a2a_inbound`` folder that is a symlink is not used, and
symlinked records are never read or removed."""

from __future__ import annotations

import contextlib
import functools
import json
import logging
import os
import stat
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Optional

from hermes_constants import get_hermes_home, mkdir_under_hermes_home

from . import follower, protocol, security
from .process_state import survive_reload

logger = logging.getLogger(__name__)
_PARKED = "_a2a_parked_at_startup"  # set on an event whose first, parked end was seen

INBOUND_DIR = "a2a_inbound"
_TURN_SUFFIX = ".resume"
SUSPENDED = "suspended"  # not an A2A state: resolves a task's Future when the stop leaves it to the next start
NOTICE = ("[A2A task resumed: the gateway restarted while you were working on the request below. Your "
          "conversation history is intact. Check what you already did before repeating any action, then "
          "finish the task.]")
RESUME_WINDOW = 24 * 3600.0  # an older interrupted task is failed, not resumed
MAX_AGE_SECONDS = 7 * 86400  # the clean-up removes older files (``*.bad`` included)
ABANDONED_AFTER = 120.0  # suspended this long while the runner no longer drains: failed, not resumed
_BUSY = "its session runs another turn"
_FIELDS = {"task_id": str, "context_id": str, "peer": str, "owner": str, "agent_slug": str, "tenant": str,
           "text": str, "hop": int, "created": (int, float), "resumes": int}
_PUSH_FIELDS = ("push_url", "push_config_id")  # optional: absent from a record without a push config


def _run(adapter: Any, fn, *args):
    """``fn(*args)`` in the adapter's profile scope (its home and config)."""
    return adapter._scope_ctx.copy().run(fn, *args)


def _folder(adapter: Any) -> Path:
    return Path(_run(adapter, get_hermes_home)) / INBOUND_DIR


# Shared with an earlier execution of this package (process_state.py).
_refused: set[str] = survive_reload("resume.refused", set)  # symlinked folders already logged
# Ended tasks whose record could neither be removed nor marked done.
_not_resumable: set[str] = survive_reload("resume.not_resumable", set)
# A push config update and the removal of an ended task's record: the update never brings it back.
_records_lock = survive_reload("resume.records_lock", threading.Lock)


def _usable(folder: Path) -> bool:
    """False (logged once per folder) when ``folder`` is a symlink: records are not kept there."""
    if not folder.is_symlink():
        return True
    if str(folder) not in _refused:
        _refused.add(str(folder))
        logger.warning("A2A: %s is a symlink: async inbound tasks are not recorded or resumed there", folder)
    return False


def _path(adapter: Any, task_id: str) -> Optional[Path]:
    folder = _folder(adapter)
    return folder / f"{task_id}.json" if protocol.is_file_safe_context_id(task_id) and _usable(folder) else None


def enabled(adapter: Any) -> bool:
    """``plugins.entries.<plugin id>.resume_after_restart`` (default true), read as the follower reads
    ``allow_gateway_injection``."""
    from . import tools
    home_key = _run(adapter, follower._home_key)
    with follower._registry_lock:
        ctx = follower._contexts.get(home_key)
    cfg = _run(adapter, tools._load_config)
    entry = ((cfg.get("plugins") or {}).get("entries") or {}).get(getattr(ctx, "plugin_id", "") or "platforms/a2a")
    return not (isinstance(entry, dict) and entry.get("resume_after_restart") is False)


def _write(adapter: Any, path: Path, record: dict) -> None:
    """Atomic: a temporary file (mode 0600) replaces ``path``; a failed write leaves nothing behind."""
    _run(adapter, mkdir_under_hermes_home, path.parent)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.stem}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(record, fh)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def save_new(adapter: Any, rec: dict, framed: str, hop: int) -> None:
    """Record a just-admitted async task (``rec``: its task-store record). Never raises: a task that
    could not be recorded only loses its resume."""
    path = _path(adapter, rec["task_id"])
    try:
        if path is None or not enabled(adapter):
            return
        stored = adapter.tasks.peek(rec["task_id"]) or {}  # its inline push config is registered by now
        push = {k: stored[k] for k in _PUSH_FIELDS} if stored.get("push_url") else {}
        _write(adapter, path, {"task_id": rec["task_id"], "context_id": rec["context_id"], "peer": rec["peer"],
                               "owner": rec.get("owner", ""), "agent_slug": rec.get("agent_slug", ""),
                               "tenant": rec.get("tenant", ""), "text": framed, "hop": int(hop),
                               "created": time.time(), "resumes": 0, **push})
    except Exception:
        logger.warning("A2A: async task %s not recorded; a restart will fail it", rec["task_id"], exc_info=True)


def save_push(adapter: Any, task_id: str, url: str, config_id: str) -> None:
    """The push config of a recorded running task was created (``url``) or deleted (""): its record
    follows. No record (a blocking task, resume disabled) or an ended task: nothing is written. Never raises."""
    if (path := _path(adapter, task_id)) is None:
        return
    with _records_lock:
        try:
            known = adapter.tasks.peek(task_id)
            if not path.is_file() or path.is_symlink() or not known or known["state"] in protocol.TERMINAL_STATES:
                return
            if (rec := _load(path)) is None:
                return
            for key in _PUSH_FIELDS:
                rec.pop(key, None)
            _write(adapter, path, {**rec, **({"push_url": url, "push_config_id": config_id} if url else {})})
        except Exception:
            logger.warning("A2A: push config of async task %s not recorded; a restart loses it", task_id,
                           exc_info=True)


def persisted(adapter: Any, task_id: str) -> bool:
    """Whether ``task_id`` is a recorded async task (the next start resumes or fails it)."""
    path = _path(adapter, task_id)
    return path is not None and path.is_file() and not path.is_symlink()


def _mark_done(path: Path, task_id: str) -> None:
    """Rewrite ``path`` in place (its folder may refuse a new file) as a record restore never resumes."""
    rec = {**(_load(path) or {}), "task_id": task_id, "done": True}
    fd = os.open(path, os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(rec, fh)


def discard(adapter: Any, task_id: str) -> None:
    """The task ended: its record goes, or is marked done, or (both failing) its id is remembered in
    memory: an ended task is never resumed."""
    if (path := _path(adapter, task_id)) is None:
        return
    try:
        with _records_lock:
            path.unlink(missing_ok=True)
        return
    except OSError:
        logger.warning("A2A: record of ended task %s not removed; marking it done", task_id, exc_info=True)
    try:
        _mark_done(path, task_id)
    except (OSError, ValueError):
        logger.warning("A2A: record of ended task %s not marked done; not resumed in this process", task_id,
                       exc_info=True)
        _not_resumable.add(task_id)


def _load(path: Path) -> Optional[dict]:
    """The record in ``path`` when it is well formed and its ids are safe (the file is named after its task)."""
    with contextlib.suppress(OSError, ValueError):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)  # a symlinked record is never read
        with os.fdopen(fd, encoding="utf-8-sig") as fh:
            rec = json.load(fh)
        if (isinstance(rec, dict) and all(isinstance(rec.get(k), t) and not isinstance(rec.get(k), bool)
                                          for k, t in _FIELDS.items())
                and all(isinstance(rec.get(k, ""), str) for k in _PUSH_FIELDS)
                and rec["text"] and protocol.is_file_safe_context_id(rec["task_id"])
                and protocol.is_file_safe_context_id(rec["context_id"]) and path.name == f"{rec['task_id']}.json"):
            return rec
    return None


def _set_aside(path: Path, why: str) -> None:
    logger.warning("A2A: inbound task record %s set aside as .bad: %s", path.name, why)
    with contextlib.suppress(OSError):
        path.replace(path.with_name(path.name + ".bad"))


def _fail(adapter: Any, rec: dict, path: Path, why: str, session_key: str) -> None:
    """End the restored task as interrupted (the caller receives that failure once) and drop its record.
    The gateway's own auto-resume of its session must not run the work again, unless a turn runs there."""
    from .adapter import _INTERRUPTED_TEXT
    if why != _BUSY:
        _clear_gateway_resume(adapter, session_key)
    _run(adapter, adapter._record_outcome, rec["task_id"], rec["context_id"], rec["peer"],
         protocol.STATE_FAILED, _INTERRUPTED_TEXT)
    security.audit("inbound", rec["peer"], rec["task_id"], f"not resumed ({why}): failed as interrupted",
                   event="resume", state=protocol.STATE_FAILED, context_id=rec["context_id"])
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _session_busy(adapter: Any, session_key: str) -> bool:
    """A turn runs or is queued in ``session_key``: this adapter's guards (as ``chain.delivery_gate``)
    or the gateway runner's (a turn an earlier adapter instance of a reconcile still runs)."""
    running = getattr(getattr(adapter, "gateway_runner", None), "_is_session_running", None)
    return bool(session_key) and (adapter._session_running(session_key)
                                  or (callable(running) and running(session_key) is True))


def turn_id(task_id: str, resumes: int) -> str:
    """Message id of a resumed turn. The gateway admits a message id once: the resumed turn (the notice
    and the request) under the task's own id would be refused as other content under an admitted id."""
    return f"{task_id}{_TURN_SUFFIX}{resumes}"


def task_of(message_id: Any) -> Any:
    """The task id a turn's message id stands for (``turn_id``); any other value unchanged."""
    if isinstance(message_id, str) and (cut := message_id.rfind(_TURN_SUFFIX)) > 0 \
            and message_id[cut + len(_TURN_SUFFIX):].isdigit():
        return message_id[:cut]
    return message_id


def parked_at_startup(adapter: Any, event: Any) -> bool:
    """The gateway parked ``event`` instead of running it: while its startup restore runs, an inbound
    message is queued and its processing ends at once with no reply; the gateway replays the same
    event later. That first end is not the end of the task's turn. True once per event."""
    queue = getattr(getattr(adapter, "gateway_runner", None), "_startup_restore_queue", None)
    queued = isinstance(queue, list) and any(e is event for e in queue)
    if not (queued or getattr(event, "_hermes_startup_restore_replay", False)) or getattr(event, _PARKED, False):
        return False
    try:
        setattr(event, _PARKED, True)
    except AttributeError:
        return False
    return True


def _clear_gateway_resume(adapter: Any, session_key: str) -> None:
    """The gateway's own restart auto-resume (an empty turn in each interrupted session, queued after
    the adapters connect) must not run the task's session a second time: this turn resumes it."""
    store = getattr(getattr(adapter, "gateway_runner", None), "session_store", None)
    clear = getattr(store, "clear_resume_pending", None)
    if session_key and callable(clear):
        try:
            clear(session_key)
        except Exception:
            logger.warning("A2A: resume-pending flag of session %s not cleared", session_key, exc_info=True)


def _why_not(adapter: Any, rec: dict, allowed: bool, session_key: str) -> str:
    """Why the restored task is failed rather than resumed, "" to resume it."""
    return ("resume disabled" if not allowed else "already resumed once" if rec["resumes"] >= 1
            else "older than 24 h" if time.time() - rec["created"] > RESUME_WINDOW
            else "gateway not ready" if adapter._loop is None or adapter._message_handler is None
            else _BUSY if _session_busy(adapter, session_key) else "")


def _restore_one(adapter: Any, path: Path, allowed: bool) -> str:
    """Restore the task recorded in ``path`` -> its id when it was resumed, else ""."""
    rec = _load(path)
    if rec is None:
        _set_aside(path, "malformed, or an unsafe task/context id")
        return ""
    task_id, context_id = rec["task_id"], rec["context_id"]
    known = adapter.tasks.peek(task_id)
    if rec.get("done") is True or task_id in _not_resumable or (known and known["state"] in protocol.TERMINAL_STATES):
        logger.info("A2A: record of ended task %s dropped, not resumed", task_id)  # it already had its outcome
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)
        return ""
    if adapter._context_busy(context_id, True, reserve=task_id):
        _set_aside(path, f"context {context_id} has another live task")
        return ""
    try:
        restored = adapter.tasks.create(task_id, context_id, rec["peer"], rec["agent_slug"], rec["tenant"],
                                        owner=rec["owner"])
        if rec.get("push_url"):  # its outcome, resumed or failed, is pushed as it would have been
            adapter.tasks.set_push_config(task_id, rec["push_url"], rec["agent_slug"], rec["tenant"], rec["owner"],
                                          config_id=rec.get("push_config_id", ""))
        _, session_key = adapter._task_event(task_id, context_id, rec["peer"], "")
        why = _why_not(adapter, rec, allowed, session_key)
        if not why:
            try:  # before the turn: a crash during the resumed turn must not resume it again
                _write(adapter, path, {**rec, "resumes": rec["resumes"] + 1})
            except (OSError, ValueError):
                logger.warning("A2A: record of async task %s not updated", task_id, exc_info=True)
                why = "record not writable"
        if why:
            _fail(adapter, rec, path, why, session_key)
            return ""
        security.audit("inbound", rec["peer"], task_id, "resumed after a gateway restart", event="resume",
                       state=protocol.STATE_WORKING, context_id=context_id)
        logger.info("A2A: async task %s of context %s resumed after a gateway restart", task_id, context_id)
        _clear_gateway_resume(adapter, session_key)
        # The stored request is already the framed peer text (wrap_inbound): the notice stands outside it.
        _, pending = adapter._dispatch(restored, NOTICE + "\n\n" + rec["text"], True, rec["hop"], persist=False,
                                       message_id=turn_id(task_id, rec["resumes"] + 1))
        if pending is None:
            path.unlink(missing_ok=True)
        return task_id if pending is not None else ""
    finally:
        adapter._unreserve(context_id, task_id)


def suspend(adapter: Any, context_id: str, task_id: str) -> bool:
    """The stop suspended ``task_id`` (its Future resolved ``SUSPENDED``): remembered until ``disconnect()``
    unless it already ended (a CancelTask in between) -> whether it was. Under the lock ``ended`` clears it with."""
    with adapter._pending_lock:
        if (rec := adapter.tasks.peek(task_id)) is None or rec["state"] in protocol.TERMINAL_STATES:
            return False
        adapter._suspended[context_id] = task_id
        adapter._suspended_at[task_id] = time.time()
    return True


def ended(adapter: Any, task_id: str) -> None:
    """``TaskStore.on_terminal``: an ended task is never resumed; one the stop suspended (no waiter thread
    is left to do it) also ends its chained calls, once, on a thread of its own (not the caller's)."""
    discard(adapter, task_id)
    with adapter._pending_lock:
        context_id = next((ctx for ctx, tid in adapter._suspended.items() if tid == task_id), None)
        if context_id is not None:
            del adapter._suspended[context_id]
            adapter._suspended_at.pop(task_id, None)
    if context_id is not None:
        from . import chain
        from .adapter import _daemon_thread
        scope = adapter._scope_ctx.copy()
        _daemon_thread(lambda: scope.run(chain.task_ended, adapter, task_id), f"a2a-ended-{task_id[:8]}")


def fail_abandoned(adapter: Any) -> list[str]:
    """Watchdog tick: the runner no longer drains (a restart-when-idle was abandoned) and a task it
    suspended more than ``ABANDONED_AFTER`` ago is still waiting: no restart will resume it, so it is
    failed as interrupted (its record goes with it) -> the ids failed."""
    if adapter._gateway_draining():
        return []
    from .adapter import _INTERRUPTED_TEXT
    now, failed = time.time(), []
    with adapter._pending_lock:
        stale = [(ctx, tid) for ctx, tid in adapter._suspended.items()
                 if now - adapter._suspended_at.get(tid, now) > ABANDONED_AFTER]
    for context_id, task_id in stale:
        if (rec := adapter.tasks.peek(task_id)) is None or rec["state"] in protocol.TERMINAL_STATES:
            continue
        logger.warning("A2A: async task %s suspended by a gateway stop that did not happen: failed", task_id)
        _run(adapter, adapter._record_outcome, task_id, context_id, rec["peer"], protocol.STATE_FAILED,
             _INTERRUPTED_TEXT)
        _run(adapter, functools.partial(security.audit, event="resume", state=protocol.STATE_FAILED,
                                        context_id=context_id),
             "inbound", rec["peer"], task_id, "not resumed (the gateway did not stop): failed as interrupted")
        failed.append(task_id)
    return failed


def restore(adapter: Any) -> list[str]:
    """At ``connect()``, before the chained calls are judged (``chain.retire_orphaned_outbound``):
    every recorded async task is resumed or failed (module doc) -> the ids resumed. Never raises."""
    folder = _folder(adapter)
    try:
        paths = sorted(p for p in folder.glob("*.json") if not p.is_symlink()) if _usable(folder) else []
    except OSError:
        logger.warning("A2A: inbound task records not listed", exc_info=True)
        return []
    if not paths:
        return []
    allowed = enabled(adapter)
    resumed: list[str] = []
    for path in paths:
        try:
            if task_id := _restore_one(adapter, path, allowed):
                resumed.append(task_id)
        except Exception:
            logger.exception("A2A: restoring inbound task record %s failed", path.name)
            _set_aside(path, "restore failed")
    return resumed


def cleanup(home: Path, now: Optional[float] = None) -> int:
    """Remove records (``*.bad`` included) older than ``MAX_AGE_SECONDS`` -> how many. Never raises."""
    cutoff = (now if now is not None else time.time()) - MAX_AGE_SECONDS
    removed, folder = 0, home / INBOUND_DIR
    with contextlib.suppress(OSError):
        for path in folder.iterdir() if _usable(folder) else ():
            with contextlib.suppress(OSError):
                if stat.S_ISREG((st := path.lstat()).st_mode) and st.st_mtime < cutoff:
                    path.unlink()
                    removed += 1
    return removed
