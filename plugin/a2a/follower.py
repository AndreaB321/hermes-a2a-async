"""Async ``a2a_call`` results: pending records and the per-profile follower that delivers them.

An async call leaves ``<profile home>/a2a_pending/<key>.json`` (peer name, rpc url, task and context
ids, the caller's session key / origin — never a token). The key hashes (peer name, rpc url, task id):
task ids are chosen by the peer, so two peers may return the same one. Records and tombstones written
before that key existed are named ``<task>.json`` and are still followed and delivered where they lie. The follower of that profile, started by the
A2A adapter's ``connect()`` in the adapter's profile scope, holds a ``SubscribeToTask`` stream per
record, polls ``GetTask`` every tick as a safety net (concurrently, and only for a record whose stream
is silent or gone), and on a terminal state persists the reply to the
conversation log and injects it into the caller's session with the profile's own ``PluginContext``.
Once the injection is accepted the record becomes the tombstone ``<key>.delivered.json`` (result text
and delivery time kept: "accepted" only means the turn was scheduled, so ``a2a_task_get`` can still
hand the result back); an in-memory delivered set, checked and updated under one lock with that
rename, and a scan that never loads a tombstone make stream + poll + reload deliver at most once. A new
call that gets back the id of a delivered task (same peer and url) clears that tombstone: it is a new task.
A record whose peer left the config or now points at another endpoint, or whose GetTask failed for
``UNREACHABLE_LIMIT``, is delivered once as lost.

An async ``a2a_orchestrate`` fan-out is a group: each member record carries ``group`` (its id, mode,
capability and every member: peer, rpc url and task id, or the inline result of a peer that failed at
send time or answered at once). A member's terminal result is kept in its own record file, and the
group's ONE combined message is injected once the member files say it is complete (mode ``first``: at
the first completed member; the others then get a best-effort CancelTask). Completeness is computed
from those files under the delivery lock, a member tombstone of the group means it was already
injected, and on acceptance every member becomes a tombstone: no state lives only in memory.

Registries are keyed by profile home (``hermes_home_key``): ``register(ctx)`` runs under the
plugin manager's home scope, the adapter under its profile's runtime scope, and a tool call under
its session's profile scope, so each finds its own profile's entries. They outlive a force reload of the
plugin (``process_state.py``): the running follower stays this profile's, with the newly registered context."""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import json
import logging
import os
import queue
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Optional

from hermes_constants import get_hermes_home, hermes_home_key, mkdir_under_hermes_home

from . import exchange, protocol, security
from .process_state import survive_reload

logger = logging.getLogger(__name__)

PENDING_DIR = "a2a_pending"
POLL_INTERVAL = 30.0  # seconds between GetTask safety-net polls / directory rescans / inject retries
MAX_BACKOFF = 30.0  # cap of the resubscribe backoff
_FIRST_BACKOFF = 1.0  # the resubscribe backoff after a stream that stayed open
MAX_ATTEMPTS = 20  # refused injections, one per tick, before a result is held (retried less and less often)
HELD_RETRY_MAX = 600.0  # cap of the wait between two tries of a held result; opening its chat tries it at once
HELD_KEPT = 7 * 86400.0  # a result refused for this long is set aside as .failed
MAX_PENDING = 50  # undelivered records a follower tracks; a2a_call runs blocking beyond that
_PROGRESS_EVERY = 2.0  # seconds between two writes of a task's progress to its record
_PROGRESS_KEPT = 500  # chars of it
_STREAM_READ_TIMEOUT = 90.0  # a Hermes peer sends a keepalive every 5 s
_TICK_POLL_TIMEOUT = 10  # seconds of a tick's GetTask (the follow thread's own fallback poll allows 30)
_BUSY_RETRY = 0.25  # first prompt retry of a result held back by a running turn; doubles up to the tick interval
_TICK_WORKERS = 8  # GetTask polls one tick runs at once
_LOST = "lost"
_STATE_AUTH_REQUIRED = "TASK_STATE_AUTH_REQUIRED"  # v1.0; v0.3 spells it ``auth-required``
_CLIENT_TERMINAL = protocol.TERMINAL_STATES | {protocol.STATE_INPUT_REQUIRED}
_KNOWN_STATES = _CLIENT_TERMINAL | {protocol.STATE_SUBMITTED, protocol.STATE_WORKING, _STATE_AUTH_REQUIRED}
_UNKNOWN = "unknown"  # a peer state outside _KNOWN_STATES, as shown and stored
CLEANUP_INTERVAL = 6 * 3600.0  # seconds between exchange / received-files clean-ups (D9)
DELIVERED_SUFFIX = ".delivered.json"  # tombstone of a delivered record
DELIVERED_LISTED = 24 * 3600.0  # a2a_task_list shows tombstones this recent
DELIVERED_KEPT = 7 * 86400.0  # the clean-up removes older tombstones
RESULT_TURN_TIMEOUT = 600.0  # a result turn whose end is not seen this long after its injection counts as ended
UNREACHABLE_LIMIT = 24 * 3600.0  # GetTask failing this long (never "not found") gives the result up
ASYNC_MAX_AGE = 86400.0  # seconds a call waits for its result, unless a2a_agents.<peer>.async_max_age is set
_PEER_REMOVED = ("lost: peer '{peer}' is no longer configured (a2a_agents), so the result of this task "
                 "cannot be fetched. Send the request again if it is still needed.")
_PEER_MOVED = ("lost: the endpoint of peer '{peer}' changed in the config (a2a_agents), so the result of this "
               "task cannot be fetched from the old endpoint. Send the request again if it is still needed.")
_MEMBER_GONE = ("lost: the pending record of this task is gone (set aside or removed), so its result cannot "
                "be part of this combined result.")
_INLINE_GONE = ("lost: its text was stored with a record that is gone (set aside or removed), so it cannot be part "
                "of this combined result.")
_NOT_SENT = "not-sent"  # the frame label of a send-time error (no task id exists)
REUSED_TASK_ID = "peer returned a task id that is still pending"  # a call or fan-out member refused by add / add_group
GROUP_TEXT_CAP = 64 * 1024  # characters of one member's text in a combined fan-out message
_EXPIRED = ("lost: no result after waiting {waited} (the limit for this peer is {limit}, set by "
            "a2a_agents.<peer>.async_max_age), so the follower stopped waiting and asked the peer to cancel the task. "
            "Send the request again if it is still needed.")
_PEER_UNREACHABLE = ("lost: peer unreachable. GetTask has failed for {hours:g} h, so the result of this "
                     "task is given up. Send the request again if it is still needed.")


AUDIT_MAX_BYTES = 10 * 1024 * 1024  # the clean-up rotates a larger a2a_audit.jsonl to a2a_audit.jsonl.1
CONVERSATION_KEPT = 30 * 86400.0  # a conversation log idle this long keeps only its owner line
FAILED_KEPT = 7 * 86400.0  # the clean-up removes older set-aside records (*.failed)
TMP_KEPT = 86400.0  # ... and older leftovers of interrupted atomic writes (*.tmp)


def _contexts_in_use() -> set[str]:
    """Context ids of this profile's undelivered async calls (a2a_pending), recorded inbound async
    tasks (a2a_inbound) and tasks not yet ended on its live adapters: their logs are never pruned."""
    from . import resume
    from .adapter import _live_adapters

    home = get_hermes_home()
    used: set[str] = set()
    for folder, pattern in ((home / PENDING_DIR, "*.json"), (home / resume.INBOUND_DIR, "*.json")):
        with contextlib.suppress(OSError):
            for path in folder.glob(pattern):
                if not path.name.endswith(DELIVERED_SUFFIX) and (rec := _read(path)):
                    used.add(str(rec.get("context_id") or ""))
    for adapter in list(_live_adapters):
        if adapter._scope_ctx.copy().run(_home_key) == _home_key(home):
            with adapter.tasks._lock:
                used.update(r["context_id"] for r in adapter.tasks._tasks.values()
                            if r["state"] not in protocol.TERMINAL_STATES)
    return used


def _remove_older(folder: Path, suffix: str, cutoff: float) -> int:
    """Remove the regular files in ``folder`` (not a symlink) named ``*<suffix>`` whose mtime is
    before ``cutoff`` -> how many."""
    import stat

    removed = 0
    with contextlib.suppress(OSError):
        for path in [] if folder.is_symlink() else folder.iterdir():
            with contextlib.suppress(OSError):
                if (path.name.endswith(suffix) and stat.S_ISREG((st := path.lstat()).st_mode)
                        and st.st_mtime < cutoff):
                    path.unlink()
                    removed += 1
    return removed


def cleanup_files(now: Optional[float] = None) -> int:
    """``_cleanup_files``, one run at a time per profile: the connect-time run and a tick's run together
    could rotate the audit log twice and replace a full ``.1`` with a nearly empty one."""
    with _cleanup_lock:
        return _cleanup_files(now)


def _cleanup_files(now: Optional[float] = None) -> int:
    """This profile's clean-up (its scope) -> how many files it removed, cut or rotated. Deletes
    exchange and received files, delivered-record tombstones, inbound task records (resume.py) and
    set-aside records (``*.failed``) older than 7 days, and ``*.tmp`` leftovers in a2a_pending and
    a2a_inbound older than a day; rotates an audit log over ``AUDIT_MAX_BYTES``; cuts a conversation
    log idle for ``CONVERSATION_KEPT`` to its owner line (removed when it has none) unless its
    context has a pending or running task. Never raises."""
    from . import resume
    now = now if now is not None else time.time()
    home = get_hermes_home()
    done: dict[str, int] = {}  # what -> how many, for the return value and the log line
    try:
        done["exchange and received files"] = exchange.cleanup(now=now)
    except Exception:
        logger.warning("A2A: file clean-up failed", exc_info=True)
    done["inbound task records"] = resume.cleanup(home, now)
    tombstones, cutoff = 0, now - DELIVERED_KEPT
    with contextlib.suppress(OSError):
        for path in (home / PENDING_DIR).glob("*" + DELIVERED_SUFFIX):
            rec = _read(path) or {}
            with contextlib.suppress(OSError, TypeError, ValueError):
                if float(rec.get("delivered_at") or path.stat().st_mtime) < cutoff:
                    path.unlink()
                    tombstones += 1
    done["delivered tombstones"] = tombstones
    done["set-aside records"] = _remove_older(home / PENDING_DIR, ".failed", now - FAILED_KEPT)
    done["temporary files"] = sum(_remove_older(home / folder, ".tmp", now - TMP_KEPT)
                                  for folder in (PENDING_DIR, resume.INBOUND_DIR))
    try:
        done["audit logs rotated"] = int(security.rotate_audit(AUDIT_MAX_BYTES))
    except OSError:
        logger.warning("A2A: audit log rotation failed", exc_info=True)
    try:
        done["conversation logs removed"], done["conversation logs cut to their owner line"] = (
            protocol.prune_conversations(now - CONVERSATION_KEPT, _contexts_in_use()))
    except Exception:
        logger.warning("A2A: conversation log clean-up failed", exc_info=True)
    if any(done.values()):
        logger.info("A2A: clean-up: %s", ", ".join(f"{count} {what}" for what, count in done.items() if count))
    return sum(done.values())

# Shared with the adapter and follower of an earlier execution of this package (process_state.py).
_registry_lock = survive_reload("follower.registry_lock", threading.Lock)
_cleanup_lock = survive_reload("follower.cleanup_lock", threading.Lock)
_contexts: dict[str, Any] = survive_reload("follower.contexts", dict)  # profile home key -> PluginContext
_followers: dict[str, ResultFollower] = survive_reload("follower.followers", dict)  # profile home key -> running follower


def _home_key(home: Path | str | None = None) -> str:
    return hermes_home_key(home if home is not None else get_hermes_home())


def register_context(ctx: Any) -> None:
    """Remember the PluginContext of the profile whose plugin manager is calling ``register``. After a
    force reload the follower the adapter started keeps running (process_state.py) and delivers with
    this new context, the one the plugin manager now holds for the plugin."""
    key = _home_key()
    with _registry_lock:
        _contexts[key] = ctx
        if (running := _followers.get(key)) is not None:
            running.ctx = ctx
    plugin_id = getattr(ctx, "plugin_id", "?")
    logger.info("A2A: plugin id %s; async a2a_call results need plugins.entries.%s.allow_gateway_injection: true",
                plugin_id, plugin_id)


def current_follower() -> Optional[ResultFollower]:
    """The running follower of the calling thread's profile, or None."""
    with _registry_lock:
        follower = _followers.get(_home_key())
    return follower if follower is not None and follower.running else None


def start_follower(scope: contextvars.Context, **kwargs: Any) -> Optional[ResultFollower]:
    """Start the follower of the profile ``scope`` belongs to (adapter ``connect``). None when this
    profile's plugin context never registered (async calls then run blocking)."""
    home = Path(scope.copy().run(get_hermes_home))
    key = _home_key(home)
    with _registry_lock:
        ctx = _contexts.get(key)
    if ctx is None:
        logger.warning("A2A: no plugin context for profile home %s; async a2a_call will run blocking", home)
        return None
    follower = ResultFollower(home, scope, ctx, **kwargs)
    with _registry_lock:
        if (old := _followers.get(key)) is not None:
            old.stop()
        _followers[key] = follower
    follower.start()
    return follower


def stop_follower(follower: Optional[ResultFollower]) -> None:
    if follower is None:
        return
    with _registry_lock:
        if _followers.get(follower.key) is follower:
            _followers.pop(follower.key, None)
    follower.stop()


def _duration(seconds: float) -> str:
    """``seconds`` as a note shows it: whole minutes below an hour, else hours (one decimal at most)."""
    if seconds < 3600:
        return f"{max(1, round(seconds / 60))} min"
    return f"{round(seconds / 3600, 1):g} h"


def short_state(state: str) -> str:
    return state.replace("TASK_STATE_", "").replace("_", "-").lower()


def _norm_state(state: Any) -> str:
    """v1.0 ``TASK_STATE_*``; a v0.3 lowercase state (``input-required``) is mapped onto it. The peer
    chooses this string and it is shown to the model and stored: any other value is ``unknown``."""
    state = str(state or "")
    if not state:
        return ""
    state = state if state.startswith("TASK_STATE_") else "TASK_STATE_" + state.upper().replace("-", "_")
    return state if state in _KNOWN_STATES else _UNKNOWN


def is_client_terminal(state: str) -> bool:
    """Terminal for the caller: the A2A terminal states plus input-required (the turn is the caller's)."""
    return _norm_state(state) in _CLIENT_TERMINAL


def _key(rec: dict) -> str:
    """A pending call's identity and file stem: a hash of (peer name, rpc url, task id)."""
    raw = json.dumps([rec.get("peer") or "", rec.get("rpc_url") or "", rec["task_id"]])
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:40]


def _legacy_name(task_id: str) -> str:
    """The file name a record had before the key: the task id when plain ASCII, else its hash."""
    if protocol.is_file_safe_context_id(task_id) and 0 < len(task_id) <= 128:
        return f"{task_id}.json"
    return f"{hashlib.sha256(task_id.encode('utf-8', 'surrogatepass')).hexdigest()[:40]}.json"


def _record_path(pending_dir: Path, rec: dict) -> Path:
    """The record file of ``rec``: ``<key>.json``, or its ``<task>.json`` while that legacy file still
    holds this same call (peer, url and task id read back, so another peer's legacy file never matches)."""
    path = pending_dir / f"{_key(rec)}.json"
    if not path.exists():
        legacy = pending_dir / _legacy_name(rec["task_id"])
        if (old := _read(legacy)) is not None and _key(old) == _key(rec):
            return legacy
    return path


def _tombstone(path: Path) -> Path:
    return path.with_name(path.name[:-len(".json")] + DELIVERED_SUFFIX)


def _write_json(path: Path, rec: dict) -> None:
    """Replace ``path`` with ``rec`` through a temp file that never stays behind. ASCII-escaped: a lone
    surrogate in a peer's id or text cannot fail the write."""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        tmp.write_text(json.dumps(rec), encoding="utf-8")
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def capture_caller() -> Optional[dict[str, Any]]:
    """The calling session as an injection target: ``{"session_key", "origin"}`` (either may be
    empty), or None when neither can be captured. Same reads as kanban's notify target."""
    from gateway.session_context import get_session_env as env
    session_key = env("HERMES_SESSION_KEY", "") or os.environ.get("HERMES_SESSION_KEY", "")
    origin: Optional[dict[str, Any]] = None
    platform, chat_id = env("HERMES_SESSION_PLATFORM", ""), env("HERMES_SESSION_CHAT_ID", "")
    if platform and chat_id:
        origin = {"platform": platform, "chat_id": chat_id, "chat_name": env("HERMES_SESSION_CHAT_NAME", "") or None,
                  "chat_type": env("HERMES_SESSION_CHAT_TYPE", "") or "dm",
                  "user_id": env("HERMES_SESSION_USER_ID", "") or None,
                  "user_name": env("HERMES_SESSION_USER_NAME", "") or None,
                  "thread_id": env("HERMES_SESSION_THREAD_ID", "") or None, "chat_topic": None}
        for key, var in (("user_id_alt", "HERMES_SESSION_USER_ID_ALT"), ("scope_id", "HERMES_SESSION_SCOPE_ID"),
                         ("parent_chat_id", "HERMES_SESSION_PARENT_CHAT_ID"),
                         ("message_id", "HERMES_SESSION_MESSAGE_ID"), ("profile", "HERMES_SESSION_PROFILE")):
            if value := env(var, ""):
                origin[key] = value
    if not session_key and origin is None:
        return None
    return {"session_key": session_key, "origin": origin}


def format_result(rec: dict) -> str:
    """The message injected into the caller's session for a finished record. The peer's text is
    framed (``security.frame_peer_reply``); the plugin's own notes (lost, cancelled) are not."""
    state = rec["result"]["state"]
    head = (f"[A2A result] peer={rec['peer']} task={security.safe_label(rec['task_id'])} "
            f"context={security.safe_label(rec['context_id'])} state={short_state(state)}")
    return f"{head}\n\n{_result_body(rec)}"


def _result_body(rec: dict) -> str:
    """The body of a finished record (or fan-out member): framed peer text, or the plugin's note."""
    result = rec["result"]
    state, text = result["state"], result.get("text") or ""
    context_id = security.safe_label(rec.get("context_id"))
    if result.get("not_sent"):  # the send failed: the error may quote the peer
        return security.frame_peer_reply(rec["peer"], _NOT_SENT, text)
    if state == _LOST:  # the text, if any, is the follower's own
        body = text or "The peer no longer knows this task (it may have restarted), so its result is lost. Send the request again if it is still needed."
    elif not text:
        body = ("The task was cancelled before it finished; no result will follow."
                if _norm_state(state) == protocol.STATE_CANCELED else "(no text reply)")
    else:
        body = security.frame_peer_reply(rec["peer"], rec["task_id"], text)
    if _norm_state(state) == protocol.STATE_INPUT_REQUIRED:
        body += (f"\n\n(The peer needs more input. Answer it by calling a2a_call with agent '{rec['peer']}' "
                 f"and context_id '{context_id}'.)")
    return body


def _group_id(rec: Any) -> Optional[str]:
    group = rec.get("group") if isinstance(rec, dict) else None
    return str(group["id"]) if isinstance(group, dict) and group.get("id") else None


def group_outcome(mode: Any, members: list[dict]) -> tuple[bool, Optional[dict]]:
    """(complete, chosen member) of a fan-out group. ``first``: complete at its earliest completed
    member; ``all`` / ``best``: once every member has a result; ``best`` then chooses the longest
    completed reply (the blocking rule). No member completed: complete when all are done, none chosen."""
    done = [m for m in members if isinstance(m.get("result"), dict)]
    ok = [m for m in done if _norm_state(m["result"].get("state")) == protocol.STATE_COMPLETED]
    if mode == "first" and ok:
        return True, min(ok, key=lambda m: float(m["result"].get("at") or 0))
    if len(done) < len(members):
        return False, None
    if mode == "best" and ok:
        return True, max(ok, key=lambda m: len(m["result"].get("text") or ""))
    return True, None


def _member_head(rec: dict) -> str:
    result = rec.get("result")
    if not isinstance(result, dict):
        return (f"--- peer={rec['peer']} task={security.safe_label(rec.get('task_id'))} state=not awaited "
                f"(cancelled: mode first stops at the first success) ---")
    if result.get("not_sent"):
        return f"--- peer={rec['peer']} state=failed (not sent) ---"
    return (f"--- peer={rec['peer']} task={security.safe_label(rec.get('task_id'))} "
            f"context={security.safe_label(rec.get('context_id'))} state={short_state(result['state'])} ---")


def _member_section(rec: dict) -> str:
    """One member's section of a combined message; its text is cut at ``GROUP_TEXT_CAP`` characters."""
    text = str(rec["result"].get("text") or "")
    if len(text) <= GROUP_TEXT_CAP:
        return f"{_member_head(rec)}\n{_result_body(rec)}"
    body = _result_body({**rec, "result": {**rec["result"], "text": text[:GROUP_TEXT_CAP]}})
    where = (f"a2a_task_get with agent '{rec['peer']}' and task_id '{security.safe_label(rec['task_id'])}' returns "
             f"the full reply" if rec.get("task_id") and not rec.get("inline") else "no tool returns the rest")
    return f"{_member_head(rec)}\n{body}\n[truncated: {len(text) - GROUP_TEXT_CAP} more characters; {where}]"


def format_group(group: dict, members: list[dict]) -> str:
    """The ONE message of a complete fan-out group: one framed section per member (``all``), or the
    chosen member's section and one state line per other member (``first`` / ``best``)."""
    mode = group.get("mode") if group.get("mode") in ("all", "first", "best") else "all"
    _complete, chosen = group_outcome(mode, members)
    head = (f"[A2A result] group={security.safe_label(group.get('id'))} mode={mode} "
            f"capability={security.safe_label(group.get('capability'))} peers={len(members)}")
    if mode == "all" or chosen is None:
        intro = ("Combined result of an a2a_orchestrate fan-out, one section per peer:" if mode == "all"
                 else "All peers failed; no peer completed successfully. Each peer's outcome:")
        sections = [_member_section(m) for m in members]
    else:
        rule = ("the first peer to complete successfully (mode first); the others were cancelled or had failed"
                if mode == "first" else "the longest completed reply (mode best)")
        intro = f"Selected reply of peer {chosen['peer']}: {rule}."
        sections = [_member_section(chosen), "Other peers:\n" + "\n".join(
            _member_head(m) for m in members if m is not chosen)]
    return "\n\n".join([head, intro, *sections])


class ResultFollower:
    """Delivers the async a2a_call results of ONE profile home (see the module docstring)."""

    def __init__(self, home: Path, scope: contextvars.Context, ctx: Any, *, poll_interval: float = POLL_INTERVAL,
                 max_backoff: float = MAX_BACKOFF, max_attempts: int = MAX_ATTEMPTS, clock=time.time) -> None:
        self.home, self.key, self.ctx, self.clock = Path(home), _home_key(home), ctx, clock
        self._scope = scope
        self.poll_interval, self.max_backoff, self.max_attempts = poll_interval, max_backoff, max_attempts
        self._lock = threading.RLock()
        self._records: dict[str, dict] = {}  # _key -> pending record (the dict also written to disk)
        self._followed: set[str] = set()  # keys with a live subscription thread
        self._activity: dict[str, float] = {}  # key -> when its stream last received bytes (``clock``)
        self._delivered: set[str] = set()  # keys whose injection was accepted (or set aside)
        self._in_flight: dict[str, float] = {}  # inbound task id -> injection time of its result turn not ended yet
        self._lapsed: set[str] = set()  # inbound task ids whose result turn's end was never seen (RESULT_TURN_TIMEOUT)
        self._busy_retry: set[str] = set()  # keys with a live prompt-retry thread (``_retry_busy``)
        self._busy_hit: set[str] = set()  # keys whose last delivery was held back by a running turn
        self._progress: dict[str, str] = {}  # key -> the latest progress text its stream carried
        self._retry_at: dict[str, float] = {}  # key of a held result -> when the tick tries it again (``clock``)
        self._stop = threading.Event()
        self.running = False
        self._last_cleanup = time.time()  # the adapter's connect() ran one

    @property
    def pending_dir(self) -> Path:
        return self.home / PENDING_DIR

    # ── lifecycle ────────────────────────────────────────────────────────────
    def start(self) -> None:
        self._stop.clear()
        self.running = True
        self._run_thread(self._tick_loop, "a2a-follower")
        self._run_thread(self.scan, "a2a-follower-load")
        logger.info("A2A: async result follower started for %s (plugin %s)", self.home,
                    getattr(self.ctx, "plugin_id", "?"))

    def stop(self) -> None:
        with self._lock:  # a delivery in progress finishes first; none starts after this
            self.running = False
            self._stop.set()

    def _run_thread(self, target, name: str) -> threading.Thread:
        """A daemon thread in this profile's scope (HTTP/daemon threads lose it otherwise)."""
        scope = self._scope.copy()
        # health: allow HX012 -- the thread runs in the follower's stored profile scope, not in the spawner's context
        thread = threading.Thread(target=scope.run, args=(target,), name=name, daemon=True)
        thread.start()
        return thread

    # ── records ──────────────────────────────────────────────────────────────
    def _write(self, rec: dict) -> None:
        mkdir_under_hermes_home(self.pending_dir)
        _write_json(_record_path(self.pending_dir, rec), rec)

    def add(self, rec: dict) -> bool:
        """A new async call (tool thread): write its record, then follow it at once; False, nothing
        written, when its call is still pending here (the peer returned a task id in use: it belongs to
        the older call). The peer just answered this SendMessage, so a delivered task of the same key is
        an old one: its tombstones and delivered mark go, or the new result would never be delivered."""
        fresh: dict[str, Any] = {**rec, "attempts": 0}
        with self._lock:  # check, write and track at once: a concurrent call cannot take the key between
            if self._pending_here(fresh):
                return False
            self._forget_delivered(fresh)
            self._write(fresh)
            self._track(fresh)
        return True

    def add_group(self, recs: list[dict]) -> None:
        """The pending members of one fan-out (tool thread), all sharing one ``group`` dict. Under the
        delivery lock, a member whose task is still pending here (the peer returned a task id in use)
        becomes a not-sent failure in ``group["members"]`` and gets no record; its task is left alone,
        the id belongs to the older call. Every other record is written before any is followed, so no
        member's delivery finds a sibling's record still missing (a missing one counts as lost). Only
        the first record keeps the inline members' texts (``_holder_group``). A failed write removes
        the records already written and raises: nothing of the group is followed."""
        if not recs:
            return
        group = recs[0]["group"]
        with self._lock:  # check, write and track at once: a concurrent call cannot take a key between
            kept = self.drop_reused(group, recs)
            light = {**group, "members": [m if m.get("task_id") else {
                **m, "result": {k: v for k, v in m["result"].items() if k != "text"}} for m in group["members"]]}
            fresh: list[dict[str, Any]] = [{**rec, "attempts": 0, "group": group if not i else light}
                                           for i, rec in enumerate(kept)]
            written = 0
            try:
                for rec in fresh:
                    self._forget_delivered(rec)
                    self._write(rec)
                    written += 1
            except (OSError, ValueError):
                for rec in fresh:  # a scan that read a written file before its removal must not follow it
                    self._delivered.add(_key(rec))
                for rec in fresh[:written]:
                    self._unwrite(rec)
                raise
            for rec in fresh:
                self._track(rec)

    def drop_reused(self, group: dict, recs: list[dict]) -> list[dict]:
        """Under the lock: ``recs`` less those whose call is still pending here (the peer returned a task
        id in use); each of those becomes a not-sent failure in ``group["members"]``. Its task is left
        alone: the id belongs to the older call."""
        live = {_key(rec) for rec in recs if self._pending_here(rec)}
        group["members"] = [{"peer": m["peer"], "result": {"state": protocol.STATE_FAILED, "text": REUSED_TASK_ID,
                                                           "not_sent": True}}
                            if m.get("task_id") and _key(m) in live else m for m in group["members"]]
        return [rec for rec in recs if _key(rec) not in live]

    def _pending_here(self, rec: dict) -> bool:
        """Under the lock: the call of ``rec``'s key is still pending in this profile: followed, or its
        record file is on disk (written before this follower's scan loaded it), not delivered."""
        key = _key(rec)
        if key in self._records:
            return True
        if key in self._delivered:
            return False
        path = _record_path(self.pending_dir, rec)
        return (old := _read(path)) is not None and _key(old) == key and not _tombstone(path).exists()

    def _unwrite(self, rec: dict) -> None:
        """Under the lock: remove the record file of a fan-out that was not started. One that cannot be
        removed is set aside as ``.failed``, so a later scan (after a restart) never follows it."""
        path = _record_path(self.pending_dir, rec)
        try:
            path.unlink()
        except FileNotFoundError:
            return
        except OSError:
            logger.warning("A2A: could not remove the record %s of a fan-out not started; set aside as .failed",
                           path, exc_info=True)
            try:
                os.replace(path, path.with_name(path.name + ".failed"))
            except OSError:
                logger.error("A2A: could not set aside the record %s of a fan-out not started; remove it by hand",
                             path, exc_info=True)

    def _forget_delivered(self, rec: dict) -> None:
        """Under the lock: the peer just answered a SendMessage with this task id, so a delivered task of
        the same key is an old one: its tombstones and delivered mark go."""
        key = _key(rec)
        self._delivered.discard(key)
        for name in (f"{key}.json", _legacy_name(rec["task_id"])):
            tomb = _tombstone(self.pending_dir / name)
            if (old := _read(tomb)) is not None and _key(old) == key:
                with contextlib.suppress(FileNotFoundError):
                    tomb.unlink()

    def _track(self, rec: dict) -> None:
        key = _key(rec)
        with self._lock:
            if not self.running or key in self._delivered:
                return
            rec = self._records.setdefault(key, rec)
            if "result" in rec or key in self._followed:
                return
            self._followed.add(key)
        self._run_thread(lambda: self._follow(rec), f"a2a-follow-{rec['task_id'][:8]}")

    def scan(self) -> None:
        """Load records written to this profile's pending dir that are not followed yet."""
        with contextlib.suppress(FileNotFoundError):
            for path in sorted(self.pending_dir.glob("*.json")):
                if path.name.startswith(".") or path.name.endswith(DELIVERED_SUFFIX):
                    continue
                if _tombstone(path).exists():
                    # already delivered (a tool rewrote the record after the rename): never again
                    with contextlib.suppress(OSError):
                        path.unlink()
                    continue
                try:
                    rec = json.loads(path.read_text(encoding="utf-8-sig"))
                    if not isinstance(rec, dict) or not rec.get("task_id") or not rec.get("rpc_url"):
                        raise ValueError("not a pending record")
                except FileNotFoundError:
                    continue
                except (OSError, ValueError) as e:
                    logger.error("A2A: unreadable pending record %s (%s); set aside as .failed", path, e)
                    with contextlib.suppress(OSError):
                        os.replace(path, path.with_name(path.name + ".failed"))
                    continue
                rec.setdefault("attempts", 0)
                self._track(rec)

    def update(self, target: dict, **fields: Any) -> Optional[dict]:
        """Change fields of the followed (or on-disk) record of ``target`` (its peer, rpc url and task
        id) under the delivery lock; None when that call is not pending here any more."""
        with self._lock:
            if _key(target) in self._delivered:
                return None
            rec = self._records.get(_key(target)) or _read(_record_path(self.pending_dir, target))
            if rec is None:
                return None
            rec.update(fields)
            self._write(rec)
            return dict(rec)

    # ── peer I/O ─────────────────────────────────────────────────────────────
    @staticmethod
    def _not_found(error: Any) -> bool:
        if not isinstance(error, dict):
            return False
        return error.get("code") == protocol.ERR_TASK_NOT_FOUND or "task not found" in str(error.get("message", "")).lower()

    def _poll(self, rec: dict, timeout: float = 30) -> Optional[tuple[str, str]]:
        """GetTask -> (state, text) when terminal or lost, else None (still running / unreachable).
        Lost also when the peer left the config (``_config_lost``), or GetTask has failed for
        ``UNREACHABLE_LIMIT``."""
        from . import tools
        if (lost := self._config_lost(rec)) is not None:
            return lost
        headers, params = task_request(rec)
        body = {"jsonrpc": "2.0", "id": protocol.new_task_id(), "method": "GetTask", "params": params}
        try:
            resp = tools._http_post_json(rec["rpc_url"], body, headers, int(timeout))
        except Exception as e:  # a poll must never kill the follower thread
            logger.debug("A2A: GetTask %s at %s failed: %s", rec["task_id"], rec["rpc_url"], e, exc_info=True)
            return self._unreachable(rec)
        if not isinstance(resp, dict):  # JSON null, a list...: not a JSON-RPC answer
            logger.debug("A2A: GetTask %s at %s answered %s", rec["task_id"], rec["rpc_url"], type(resp).__name__)
            return self._unreachable(rec)
        if "error" in resp:
            return (_LOST, "") if self._not_found(resp["error"]) else self._unreachable(rec)
        self._mark_unreachable(rec, None)
        task = resp.get("result")
        if not isinstance(task, dict) or not isinstance(task.get("status") or {}, dict):
            return self._unreachable(rec)  # not a Task: counts as a failed GetTask
        state = _norm_state((task.get("status") or {}).get("state"))
        return (state, self._result_text(rec, task)) if is_client_terminal(state) else None

    @staticmethod
    def _config_lost(rec: dict) -> Optional[tuple[str, str]]:
        """The lost outcome of ``rec`` when its peer is no longer configured or its endpoint moved in the
        config, else None. Reads the config only: no network."""
        from . import tools
        if not rec.get("peer"):
            return None
        peer = tools._resolve_peer(rec["peer"])
        if peer is None:
            return _LOST, _PEER_REMOVED.format(peer=rec["peer"])
        if _endpoint_moved(rec, peer):
            return _LOST, _PEER_MOVED.format(peer=rec["peer"])
        return None

    def _mark_unreachable(self, rec: dict, since: Optional[float]) -> None:
        """Set (``since``) or clear (None) the start of a GetTask failure run, on disk too."""
        with self._lock:
            if self._stale(rec) or rec.get("unreachable_since") == since:
                return
            if since is None:
                rec.pop("unreachable_since", None)
            else:
                rec["unreachable_since"] = since
            self._write(rec)

    def _unreachable(self, rec: dict) -> Optional[tuple[str, str]]:
        """A failed GetTask: lost once the failures have lasted ``UNREACHABLE_LIMIT``, else None."""
        now = self.clock()
        if rec.get("unreachable_since") is None:
            self._mark_unreachable(rec, now)
        if now - float(rec.get("unreachable_since") or now) >= UNREACHABLE_LIMIT:
            return _LOST, _PEER_UNREACHABLE.format(hours=UNREACHABLE_LIMIT / 3600)
        return None

    def _result_text(self, rec: dict, task: Any) -> str:
        """Reply text of a finished Task with its result files received into this profile (D9)."""
        from . import tools
        return self._scope.copy().run(tools._with_result_files, tools._reply_text_from_result(task), task, rec["context_id"])

    def _subscribe(self, rec: dict) -> Optional[tuple[str, str]]:
        """One SubscribeToTask stream -> (state, text) on a terminal event or "task not found", else
        None when the stream ends (or fails) first. Each line received (event or keepalive) is noted in
        ``_activity``: the tick does not GetTask a task whose stream is alive."""
        from hermes_cli.urllib_security import open_credentialed_url

        from . import tools
        if rec.get("peer") and _endpoint_moved(rec, tools._resolve_peer(rec["peer"])):
            return None  # the poll reports it lost
        headers, params = task_request(rec)
        body = {"jsonrpc": "2.0", "id": protocol.new_task_id(), "method": "SubscribeToTask", "params": params}
        req = urllib.request.Request(rec["rpc_url"], data=json.dumps(body).encode("utf-8"), method="POST", headers={
            "Content-Type": "application/json", "Accept": "text/event-stream",
            "A2A-Version": protocol.PROTOCOL_VERSION, **headers})
        artifacts: list = []  # artifact texts, plus the dicts carrying result files (D9)
        try:
            with open_credentialed_url(req, timeout=_STREAM_READ_TIMEOUT) as resp:
                if "text/event-stream" not in (resp.headers.get("Content-Type") or ""):
                    payload = json.loads(resp.read().decode("utf-8") or "{}")
                    return (_LOST, "") if self._not_found(payload.get("error")) else None
                for raw in resp:
                    if self._stop.is_set() or "result" in rec:
                        return None
                    self._activity[_key(rec)] = self.clock()
                    line = raw.decode("utf-8", "replace").strip()
                    if not line.startswith("data:"):
                        self._note_progress(rec, "")  # a keepalive: write what the last write was too early for
                        continue
                    event = json.loads(line[5:].strip() or "{}")
                    self._note_progress(rec, _progress_text(event))
                    if (outcome := self._stream_event(event, artifacts)) is not None:
                        return self._with_files(rec, outcome, artifacts)
        except Exception as e:  # a stream ends however it breaks; the poll takes over
            logger.debug("A2A: SubscribeToTask %s at %s ended: %s", rec["task_id"], rec["rpc_url"], e, exc_info=True)
        return None

    def _note_progress(self, rec: dict, text: str) -> None:
        """Keep the peer's latest progress ``text`` in the record of a running task, for the live view (it
        reads the record files), at most one write every ``_PROGRESS_EVERY``. An empty ``text`` writes one
        held back by that limit."""
        with self._lock:
            key, now = _key(rec), self.clock()
            if text:
                self._progress[key] = text[:_PROGRESS_KEPT]
            latest = self._progress.get(key)
            if not latest or latest == rec.get("progress") or now - float(rec.get("progress_at") or 0) < _PROGRESS_EVERY \
                    or "result" in rec or self._stale(rec):
                return
            # The tool may have marked the file from another process (``_deliver_locked``): its mark stays.
            if (kept := _read(_record_path(self.pending_dir, rec))) is None:
                return
            rec["progress"], rec["progress_at"] = latest, now
            try:
                self._write({**rec, **{k: kept[k] for k in ("caller_cancelled",) if k in kept}})
            except OSError as e:  # only the live view reads it: the stream goes on
                logger.debug("A2A: writing the progress of task %s failed: %s", rec["task_id"], e)

    def _with_files(self, rec: dict, outcome: tuple[str, str], artifacts: list) -> tuple[str, str]:
        """A streamed outcome plus the result files its artifacts / final Task carried (D9)."""
        found = [a for src in artifacts if isinstance(src, dict) for a in (src.get("artifacts") or [src])]
        if not found:
            return outcome
        from . import tools
        return outcome[0], self._scope.copy().run(tools._with_result_files, outcome[1], {"artifacts": found}, rec["context_id"])

    def _stream_event(self, event: Any, artifacts: list) -> Optional[tuple[str, str]]:
        """One SSE payload (JSON-RPC envelope per §9.4, or a legacy bare StreamResponse). Artifact
        texts go to ``artifacts``, and so do the artifacts / final Task carrying result files."""
        from . import tools
        if not isinstance(event, dict):
            return None
        if "error" in event:
            return (_LOST, "") if self._not_found(event["error"]) else None
        event = event.get("result", event) if "jsonrpc" in event else event
        if not isinstance(event, dict):
            return None
        if isinstance(art := event.get("artifactUpdate"), dict):
            if text := protocol.extract_text(art.get("artifact") or {}):
                artifacts.append(text)
            if exchange.file_parts(art.get("artifact") or {}):
                artifacts.append(art["artifact"])
            return None
        if isinstance(task := event.get("task"), dict):
            state = _norm_state((task.get("status") or {}).get("state"))
            if not is_client_terminal(state):
                return None
            artifacts.append(task)
            return state, tools._reply_text_from_result(task)
        update = event.get("statusUpdate") if isinstance(event.get("statusUpdate"), dict) else event
        status = update.get("status") if isinstance(update.get("status"), dict) else {}
        state = _norm_state(status.get("state"))
        if not is_client_terminal(state):
            return None
        return state, "\n".join(a for a in artifacts if isinstance(a, str)) or protocol.extract_text(status.get("message") or {})

    # ── following ────────────────────────────────────────────────────────────
    def _follow(self, rec: dict) -> None:
        """Subscription thread: stream until terminal; a stream that ends early is checked with
        GetTask and resubscribed with backoff (capped). Only streams that fail one after another back
        off: one that stayed open (``_stayed_open``) starts the backoff again."""
        key, backoff = _key(rec), _FIRST_BACKOFF
        try:
            while not self._stop.is_set() and key not in self._delivered and "result" not in rec:
                opened = self.clock()
                outcome = self._subscribe(rec)
                if self._stayed_open(key, opened):
                    backoff = _FIRST_BACKOFF
                if "result" in rec:  # kept meanwhile (a tick's GetTask, or given up: ``_expire``), delivered there
                    return
                outcome = outcome or self._poll(rec)
                if outcome is not None:
                    self._deliver(rec, *outcome)
                    return
                if self._stop.wait(backoff):
                    return
                backoff = min(backoff * 2, self.max_backoff)
        except Exception:
            logger.warning("A2A: following task %s failed; the periodic GetTask poll takes it over", rec["task_id"],
                           exc_info=True)
        finally:
            with self._lock:
                self._followed.discard(key)
                self._activity.pop(key, None)
                self._progress.pop(key, None)

    def _stayed_open(self, key: str, opened: float) -> bool:
        """The stream opened at ``opened`` received bytes and lasted ``max_backoff``: a peer that answers
        and drops the stream at once still backs off to one resubscribe per ``max_backoff``."""
        with self._lock:
            last = self._activity.get(key)
        return last is not None and last >= opened and self.clock() - opened >= self.max_backoff

    def _tick_loop(self) -> None:
        while not self._stop.wait(self.poll_interval):
            try:
                self.tick()
            except Exception:
                logger.warning("A2A: async result follower tick failed", exc_info=True)

    def tick(self) -> None:
        """Rescan the pending dir, retry refused injections, GetTask the running tasks whose stream is
        silent or not followed (``_TICK_WORKERS`` at once), and check each fan-out group once; every
        CLEANUP_INTERVAL also clear old transferred files."""
        if time.time() - self._last_cleanup >= CLEANUP_INTERVAL:
            self._last_cleanup = time.time()
            self._scope.copy().run(cleanup_files)
        self.scan()
        with self._lock:
            records = list(self._records.values())
        checked: set[str] = set()  # fan-out groups already checked in this tick
        polls: list[tuple[dict, Optional[str]]] = []  # (record, its note when given up, else None: GetTask it)
        for rec in records:
            if self._stop.is_set():
                return
            try:
                self._tick_one(rec, checked, polls)
            except Exception:  # one bad record must not stop the others
                logger.warning("A2A: async result follower tick failed for task %s", rec.get("task_id"), exc_info=True)
        self._poll_all(polls, checked)
        for rec in records:  # the groups no kept result or outcome of this tick has checked
            if self._stop.is_set():
                return
            if (gid := _group_id(rec)) is None or gid in checked:
                continue
            with self._lock:
                if self._stale(rec) or self._waits(rec):
                    continue
            checked.add(gid)
            try:
                self._deliver_group(rec)
            except Exception:
                logger.warning("A2A: checking fan-out group %s failed", gid, exc_info=True)

    def _tick_one(self, rec: dict, checked: set[str], polls: list[tuple[dict, Optional[str]]]) -> None:
        """Deliver a kept result (a fan-out group's by its first member that has one in this tick, which
        checks the group), else queue the record's give-up once it is past its max age, or a GetTask
        unless the task's stream is alive. A record whose stream is alive is still queued when its peer
        left the config or moved (``_config_lost``): ``_poll`` then reports it lost without a GetTask."""
        with self._lock:
            if self._stale(rec):
                return
            streaming = self._streaming(rec)
        gid = _group_id(rec)
        if isinstance(result := rec.get("result"), dict):
            if self._waits(rec):
                return
            if gid is None or gid not in checked:
                if gid is not None:
                    checked.add(gid)
                self._deliver(rec, result["state"], result.get("text", ""))
        elif (note := self._expiry(rec)) is not None or not streaming or self._config_lost(rec) is not None:
            polls.append((rec, note))

    def _expiry(self, rec: dict) -> Optional[str]:
        """The lost note of ``rec`` once it has waited (since its ``created_at``) its peer's max age."""
        created = rec.get("created_at")
        if not isinstance(created, (int, float)) or isinstance(created, bool):
            return None
        limit, waited = self._max_age(rec), self.clock() - created
        return _EXPIRED.format(waited=_duration(waited), limit=_duration(limit)) if waited >= limit else None

    def _max_age(self, rec: dict) -> float:
        """``a2a_agents.<peer>.async_max_age`` (seconds) of ``rec``'s peer, else ``ASYNC_MAX_AGE``."""
        from . import tools
        entry = tools._configured_peers().get(rec.get("peer") or "")
        value = entry.get("async_max_age") if isinstance(entry, dict) else None
        if value is None:
            return ASYNC_MAX_AGE
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return float(value)
        logger.warning("A2A: a2a_agents.%s.async_max_age is %r, not a positive number of seconds; using %g",
                       rec.get("peer"), value, ASYNC_MAX_AGE)
        return ASYNC_MAX_AGE

    def _streaming(self, rec: dict) -> bool:
        """Under the lock: ``rec``'s follow thread is alive and its stream received bytes within the last
        two poll intervals (a Hermes peer sends a keepalive every 5 s)."""
        key = _key(rec)
        last = self._activity.get(key)
        return key in self._followed and last is not None and self.clock() - last < 2 * self.poll_interval

    def _poll_all(self, recs: list[tuple[dict, Optional[str]]], checked: set[str]) -> None:
        """Give up or GetTask each of ``recs`` on at most ``_TICK_WORKERS`` threads in this profile's scope
        and deliver the outcome; returns when every one has. A slow peer costs the tick one
        ``_TICK_POLL_TIMEOUT``."""
        work: queue.SimpleQueue = queue.SimpleQueue()
        for job in recs:
            work.put(job)

        def worker() -> None:
            while not self._stop.is_set():
                try:
                    rec, note = work.get_nowait()
                except queue.Empty:
                    return
                try:
                    self._tick_poll(rec, note, checked)
                except Exception:  # one bad record must not stop the others
                    logger.warning("A2A: async result follower tick failed for task %s", rec.get("task_id"),
                                   exc_info=True)

        threads = [self._run_thread(worker, "a2a-tick-poll") for _ in range(min(_TICK_WORKERS, len(recs)))]
        for thread in threads:
            thread.join()

    def _tick_poll(self, rec: dict, note: Optional[str], checked: set[str]) -> None:
        with self._lock:
            if self._stale(rec):
                return
        if note is not None:
            self._expire(rec, note, checked)
        elif (outcome := self._poll(rec, _TICK_POLL_TIMEOUT)) is not None:
            if (gid := _group_id(rec)) is not None:
                checked.add(gid)  # the member's delivery checks its group
            self._deliver(rec, *outcome)

    def _expire(self, rec: dict, note: str, checked: set[str]) -> None:
        """Give ``rec`` up: deliver ``note`` as its lost result, once, through ``_deliver`` (a fan-out
        member: its group then completes by its own rule), then send its task a best-effort CancelTask.
        The result is claimed under the lock, so a real result arriving meanwhile is delivered either
        instead (the record is stale here) or not at all (``_deliver`` keeps the claimed one)."""
        with self._lock:
            if self._stale(rec) or "result" in rec:
                return
            rec["result"] = {"state": _LOST, "text": note, "at": self.clock()}
        logger.warning("A2A: no result of task %s from %s after %s; delivered as lost, sending CancelTask",
                       rec["task_id"], rec["peer"], _duration(self.clock() - float(rec["created_at"])))
        if (gid := _group_id(rec)) is not None:
            checked.add(gid)  # the member's delivery checks its group
        self._deliver(rec, _LOST, note)
        self._cancel_member(dict(rec))

    # ── delivery ─────────────────────────────────────────────────────────────
    def _stale(self, rec: dict) -> bool:
        """Under the lock: ``rec`` was delivered (or set aside), or a newer call that got the same task
        id back has replaced it; a late outcome or write of it must not touch the newer record."""
        key = _key(rec)
        return key in self._delivered or self._records.get(key, rec) is not rec

    def _inject(self, rec: dict, content: str) -> bool:
        try:
            if rec.get("session_key"):
                return bool(self.ctx.inject_message(content, role="user", session_key=rec["session_key"]))
            if rec.get("origin"):
                return bool(self.ctx.inject_message(content, role="user", origin=rec["origin"]))
        except Exception:
            logger.warning("A2A: injecting the result of task %s failed", rec["task_id"], exc_info=True)
        return False

    def _deliver(self, rec: dict, state: str, text: str) -> bool:
        """Persist and inject one terminal result; True when the injection was accepted. Holding the
        lock, the delivered set and the record file change together, so a second sighting (stream and
        poll, or a reload) never injects again. A fan-out member goes to its group instead."""
        if rec.get("group"):
            return self._deliver_member(rec, state, text)
        from . import chain
        # The gateway's authorization may read pairing state from disk: asked before the lock, decided under it.
        allowed = chain.authorize_delivery(self, rec) if isinstance(rec.get("inbound"), dict) else None
        with self._lock:
            delivered = self._deliver_locked(rec, state, text, allowed)
        if isinstance(delivered, str):  # made serving an inbound task it can no longer be delivered to
            chain.undeliverable(self, rec, delivered)
        return delivered is True

    def _deliver_locked(self, rec: dict, state: str, text: str, allowed: bool | None = None) -> bool | str:
        """``_deliver`` under the lock; for ``rec`` made serving an inbound task, the gate (``chain.ENDED``
        or ``chain.DENIED``) that retires it undelivered (``allowed``: ``chain.authorize_delivery``)."""
        tid, key = rec["task_id"], _key(rec)
        if self._stop.is_set():
            return False
        if self._stale(rec):
            return False
        if "result" not in rec:
            rec["result"] = {"state": state, "text": text}
        # A result already claimed (kept, or given up by ``_expire``) is the one delivered, whichever thread
        # delivers it: what is persisted and what is injected (``format_result``) are the same outcome.
        state, text = rec["result"]["state"], rec["result"].get("text") or ""
        if not rec.get("persisted"):
            protocol.persist_message(rec["context_id"], "agent", text or f"[{short_state(state)}]", tid)
            protocol.metrics.inbound_total += 1
            rec["persisted"] = True
        path = _record_path(self.pending_dir, rec)
        if _norm_state(state) == protocol.STATE_CANCELED and (
                rec.get("caller_cancelled") or (_read(path) or {}).get("caller_cancelled")):
            # a2a_task_cancel asked for it and already told the caller: nothing to inject. The file
            # is re-read because the tool may have marked it from another process.
            self._delivered.add(key)
            self._records.pop(key, None)
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
            logger.info("A2A: task %s from %s cancelled by the caller; no result injected", tid, rec["peer"])
            return False
        if isinstance(rec.get("inbound"), dict):
            from . import chain
            if (gate := chain.delivery_gate(self, rec, allowed)) != chain.OPEN:
                if gate != chain.BUSY:
                    return gate
                self._write(rec)  # the inbound session runs (or is about to run) a turn: retried soon, then by the tick
                self._retry_busy(rec)
                return False
        if self._inject(rec, format_result(rec)):
            # Accepted only means scheduled: keep the result as a tombstone, never re-delivered. The
            # inbound task counts it as outstanding until the adapter sees its turn end (in_flight).
            if inbound := _inbound_task(rec):
                self._in_flight[inbound] = self.clock()
                self._lapsed.discard(inbound)
            self._delivered.add(key)
            self._records.pop(key, None)
            self._retry_at.pop(key, None)
            rec["delivered_at"] = self.clock()
            try:
                self._write(rec)
                os.replace(path, _tombstone(path))
            except OSError:
                logger.warning("A2A: could not keep the delivered result of task %s", tid, exc_info=True)
                with contextlib.suppress(OSError):
                    path.unlink()
            logger.info("A2A: delivered async result of task %s (%s) from %s", tid, short_state(state), rec["peer"])
            return True
        self._refused([rec], f"result of task {tid} from {rec['peer']}")
        return False

    def _refused(self, recs: list[dict], what: str) -> None:
        """Under the lock: the injection of ``recs`` (one record, or the members of a group) was refused.
        The gateway refuses a session it has closed, which is what it does to a chat some minutes after
        its last viewer left, so a refusal is not final: after ``max_attempts`` tries, one per tick, the
        result is held and tried less and less often (``HELD_RETRY_MAX``), at once when its chat is opened
        again (``session_opened``). Refused for ``HELD_KEPT``, it is set aside as ``.failed``. The result of a
        call made serving an inbound task is set aside after ``max_attempts``: no person opens that session,
        and its task must not wait for days."""
        now = self.clock()
        attempts = max((int(rec.get("attempts", 0)) for rec in recs), default=0) + 1
        since = min((float(rec.get("refused_since") or now) for rec in recs), default=now)
        gone = now - since >= HELD_KEPT or (attempts >= self.max_attempts and any(_inbound_task(rec) for rec in recs))
        for rec in recs:
            rec["attempts"], rec["refused_since"] = attempts, since
            self._write(rec)
            key = _key(rec)
            if gone:
                path = _record_path(self.pending_dir, rec)
                with contextlib.suppress(OSError):
                    os.replace(path, path.with_name(path.name + ".failed"))
                self._delivered.add(key)
                self._records.pop(key, None)
                self._retry_at.pop(key, None)
            elif attempts >= self.max_attempts:
                # The exponent is capped: the wait reaches HELD_RETRY_MAX long before 2**16 ticks.
                self._retry_at[key] = now + min(self.poll_interval * 2 ** min(attempts - self.max_attempts, 16),
                                                HELD_RETRY_MAX)
        if gone:
            logger.error("A2A: %s was refused %d times; set aside as .failed (check plugins.entries.%s."
                         "allow_gateway_injection and the caller session)", what, attempts,
                         getattr(self.ctx, "plugin_id", "?"))
        elif attempts == self.max_attempts:
            logger.warning("A2A: %s was refused %d times and is held: its chat is probably closed. It is delivered "
                           "when that chat is opened again, and kept for %s", what, attempts, _duration(HELD_KEPT))
        elif attempts < self.max_attempts:
            logger.warning("A2A: %s not accepted for injection (attempt %d); retrying next tick", what, attempts)

    def _waits(self, rec: dict) -> bool:
        """``rec`` holds a result refused ``max_attempts`` times whose next try is not due yet."""
        with self._lock:
            return self.clock() < self._retry_at.get(_key(rec), 0.0)

    def session_opened(self, session_id: str) -> None:
        """A client opened the local chat ``session_id``: the refused results of its calls are tried now,
        off the caller's thread, and again on every tick should the gateway not take them yet."""
        with self._lock:
            recs = [rec for rec in self._records.values()
                    if isinstance(rec.get("result"), dict) and rec.get("refused_since") and _local_chat(rec) == session_id]
            groups = {gid for rec in recs if (gid := _group_id(rec)) is not None}
            for rec in self._records.values():  # a group's count is that of all its members, running ones too
                if rec in recs or _group_id(rec) in groups:
                    rec["attempts"] = 0
                    self._retry_at.pop(_key(rec), None)
        if recs:
            self._run_thread(lambda: self._deliver_reopened(recs), "a2a-session-opened")

    def _deliver_reopened(self, recs: list[dict]) -> None:
        checked: set[str] = set()
        for rec in recs:
            try:
                self._tick_one(rec, checked, [])
            except Exception:
                logger.warning("A2A: delivering the held result of task %s failed; the tick retries it",
                               rec.get("task_id"), exc_info=True)

    def hand_over(self, target: dict) -> Optional[dict]:
        """The refused result of ``target`` (its peer, rpc url and task id), handed to the session that asked
        for it instead of injected: its record becomes a tombstone and is returned. None when that call has
        no refused result here (any more), or its result belongs to a fan-out group, whose one combined message
        stays to be delivered, or to an inbound task."""
        with self._lock:
            rec = self._records.get(_key(target))
            if rec is None or not isinstance(rec.get("result"), dict) or not rec.get("refused_since") \
                    or rec.get("group") or _inbound_task(rec):
                return None
            self._retire([rec])
            return dict(rec)

    def _retry_busy(self, rec: dict) -> None:
        """Under the lock: the result of ``rec`` is kept but its inbound session runs a turn. Without this
        it would wait for the next tick (up to ``poll_interval``) although that turn usually ends within
        a second or two: one thread per record retries after ``_BUSY_RETRY``, doubling, and leaves the
        record to the tick once the delay reaches the tick interval."""
        key = _key(rec)
        self._busy_hit.add(key)
        if not self.running or key in self._busy_retry:
            return
        self._busy_retry.add(key)
        self._run_thread(lambda: self._busy_loop(rec), "a2a-busy-retry")

    def _busy_loop(self, rec: dict) -> None:
        key, delay = _key(rec), _BUSY_RETRY
        try:
            while delay < self.poll_interval and not self._stop.wait(delay):
                with self._lock:
                    if self._stale(rec) or not isinstance(result := rec.get("result"), dict):
                        return
                    self._busy_hit.discard(key)
                if self._deliver(rec, result["state"], result.get("text", "")):
                    return
                with self._lock:
                    if key not in self._busy_hit:  # retired, or refused for another reason: the tick's to retry
                        return
                delay *= 2
        except Exception:
            logger.warning("A2A: prompt retry of task %s failed; the tick retries it", rec.get("task_id"),
                           exc_info=True)
        finally:
            with self._lock:
                self._busy_retry.discard(key)
                self._busy_hit.discard(key)

    # ── fan-out groups ───────────────────────────────────────────────────────
    def _deliver_member(self, rec: dict, state: str, text: str) -> bool:
        """A fan-out member's terminal result: kept in its record file, where a restarted follower finds
        it, then the group is checked. A member cancelled by hand counts as cancelled."""
        with self._lock:
            if self._stop.is_set() or self._stale(rec):
                return False
            if "result" not in rec or not rec.get("persisted"):
                result = rec.setdefault("result", {"state": state, "text": text, "at": self.clock()})
                state, text = result["state"], result.get("text") or ""  # a claimed result is the one persisted
                if not rec.get("persisted"):
                    protocol.persist_message(rec["context_id"], "agent", text or f"[{short_state(state)}]", rec["task_id"])
                    protocol.metrics.inbound_total += 1
                    rec["persisted"] = True
                self._write(rec)
        return self._deliver_group(rec)

    def _deliver_group(self, rec: dict) -> bool:
        """Inject the ONE combined message of ``rec``'s group once it is complete; True when accepted.
        Under the delivery lock the group is read back from its member records, so stream, poll, tick
        and a restarted follower agree and only one of them injects; on acceptance every member becomes
        a tombstone. Members still running then get a best-effort CancelTask, outside the lock and in
        the background (``cancel_members``)."""
        with self._lock:
            if self._stop.is_set() or self._stale(rec):
                return False
            group = self._holder_group(rec["group"])
            members, delivered = self._group_members(group)
            if delivered:  # injected before a restart that came ahead of retiring every member
                cancel = self._retire(members)
            else:
                if not group_outcome(group.get("mode"), members)[0]:
                    return False
                if not self._inject(rec, format_group(group, members)):
                    self._refused([m for m in members if not m.get("inline")],
                                  f"combined result of fan-out group {group['id']}")
                    return False
                cancel = self._retire(members)
                logger.info("A2A: delivered the combined result of fan-out group %s (%d peers)", group["id"],
                            len(members))
        self.cancel_members(cancel)
        return not delivered

    def _holder_group(self, group: dict) -> dict:
        """Under the lock: ``group`` as kept by its first member record (live or on disk), the only one
        that keeps the inline members' texts (``add_group``); ``group`` itself when that record is gone."""
        first = next((m for m in group.get("members") or [] if m.get("task_id")), None)
        if first is None:
            return group
        rec = self._records.get(_key(first))
        if _group_id(rec) != group["id"]:
            rec = _read(_record_path(self.pending_dir, first))
        return rec["group"] if rec is not None and _group_id(rec) == group["id"] else group

    def _group_members(self, group: dict) -> tuple[list[dict], bool]:
        """Under the lock: (members of ``group`` as records, already delivered). A member with a task
        is its live or on-disk record; one without is its inline result (failed at send time, answered
        at once); one whose record is gone is lost. A member tombstone of this group means delivered."""
        gid, members, delivered = group["id"], [], False
        for m in group.get("members") or []:
            if not m.get("task_id"):
                result = m.get("result") or {"state": _LOST, "text": ""}
                if "text" not in result and not result.get("not_sent"):  # kept by a holder record now gone
                    result = {"state": _LOST, "text": _INLINE_GONE}
                members.append({"peer": m.get("peer", "?"), "task_id": "", "context_id": m.get("context_id", ""),
                                "result": result, "inline": True})
                continue
            path = _record_path(self.pending_dir, m)
            rec = self._records.get(_key(m))
            if _group_id(rec) != gid:
                rec = _read(path)
            if rec is not None and _group_id(rec) == gid:
                members.append(rec)
            elif _group_id(_read(_tombstone(path))) == gid:
                delivered = True
            else:
                members.append({**m, "context_id": "", "result": {"state": _LOST, "text": _MEMBER_GONE},
                                "inline": True})
        return members, delivered

    def _retire(self, members: list[dict]) -> list[dict]:
        """Under the lock: every member record of a delivered group becomes a tombstone; returns those
        that had no result yet (mode first), kept as cancelled, to be sent CancelTask."""
        cancel, now = [], self.clock()
        for rec in members:
            if rec.get("inline"):
                continue
            key, path = _key(rec), _record_path(self.pending_dir, rec)
            self._retry_at.pop(key, None)
            if not isinstance(rec.get("result"), dict):
                rec["result"] = {"state": protocol.STATE_CANCELED, "text": ""}
                cancel.append(dict(rec))
            self._delivered.add(key)
            self._records.pop(key, None)
            rec["delivered_at"] = now
            try:
                self._write(rec)
                os.replace(path, _tombstone(path))
            except OSError:
                logger.warning("A2A: could not keep the delivered result of task %s", rec["task_id"], exc_info=True)
                with contextlib.suppress(OSError):
                    path.unlink()
        return cancel

    def cancel_members(self, recs: list[dict]) -> None:
        """Best-effort CancelTask of members no longer awaited, all at once and off the caller's path:
        each on its own daemon thread in this profile's scope, ending when its RPC does."""
        for rec in recs:
            self._run_thread(lambda rec=rec: self._cancel_member(rec), "a2a-cancel")

    def _cancel_member(self, rec: dict) -> None:
        """Best-effort CancelTask of a member no longer awaited."""
        from . import tools
        try:
            tools._task_rpc("CancelTask", {**rec, "pending": True})
        except Exception:
            logger.debug("A2A: CancelTask of fan-out member %s at %s failed", rec["task_id"], rec["rpc_url"],
                         exc_info=True)

    # ── chained calls (made serving an inbound task, see chain.py) ─────────
    def serving(self, task_id: str) -> list[dict]:
        """The undelivered records of calls made serving inbound task ``task_id``."""
        with self._lock:
            return [rec for rec in self._records.values() if _inbound_task(rec) == task_id]

    def outstanding(self, task_id: str) -> int:
        """Calls of inbound task ``task_id`` not delivered yet, plus its result turn still running."""
        with self._lock:
            return len(self.serving(task_id)) + self.in_flight(task_id)

    def in_flight(self, task_id: str) -> bool:
        """A result injected for ``task_id`` whose turn has not ended. A mark older than
        ``RESULT_TURN_TIMEOUT`` is dropped (logged): no turn ran for it (refused at dispatch)."""
        with self._lock:
            since = self._in_flight.get(task_id)
            if since is not None and self.clock() - since > RESULT_TURN_TIMEOUT:
                logger.warning("A2A: no end seen of the result turn injected for task %s %gs ago; it counts as "
                               "ended with no reply", task_id, RESULT_TURN_TIMEOUT)
                del self._in_flight[task_id]
                self._lapsed.add(task_id)
                since = None
            return since is not None

    def end_in_flight(self, task_id: str) -> bool:
        """A turn other than ``task_id``'s own ended in its session: its result turn (if one ran) ended."""
        with self._lock:
            return self._in_flight.pop(task_id, None) is not None

    def lapsed(self, task_id: str) -> bool:
        """``task_id``'s last result turn was dropped by ``RESULT_TURN_TIMEOUT``, not seen to end."""
        with self._lock:
            return task_id in self._lapsed

    def forget_task(self, task_id: str) -> None:
        """Inbound task ``task_id`` ended: nothing of it stays in flight."""
        with self._lock:
            self._in_flight.pop(task_id, None)
            self._lapsed.discard(task_id)

    def retire_unserved(self, recs: list[dict]) -> list[dict]:
        """Records whose inbound task ended become tombstones, nothing injected; returns those whose
        peer task may still run (to be cancelled)."""
        with self._lock:
            live = [rec for rec in recs if not self._stale(rec)]
            running = [dict(rec) for rec in live if not _peer_terminal(rec)]
            self._retire(live)
        return running

    # ── tool-side helpers ────────────────────────────────────────────────────
    def at_capacity(self, adding: int = 1) -> bool:
        """Whether ``adding`` more undelivered records would pass the ``MAX_PENDING`` this follower tracks.
        A refused result waits for its chat, not for a peer: it does not count."""
        with self._lock:
            return sum(1 for rec in self._records.values() if not rec.get("refused_since")) + adding > MAX_PENDING

    def injection_allowed(self) -> bool:
        """Whether this profile's config grants the plugin gateway injection (same key the host reads)."""
        from . import tools
        cfg = self._scope.copy().run(tools._load_config)
        entry = ((cfg.get("plugins") or {}).get("entries") or {}).get(getattr(self.ctx, "plugin_id", ""))
        return isinstance(entry, dict) and entry.get("allow_gateway_injection") is True


def task_request(rec: dict) -> tuple[dict, dict]:
    """(headers, params) for a task RPC (GetTask, SubscribeToTask, CancelTask) on a pending record's
    peer; the auth header is re-resolved from config each time, and left out when that peer now points
    at another endpoint than the record's (a task tool's target built from the current endpoint,
    ``pending`` False, is not a record)."""
    from . import tools
    peer = tools._resolve_peer(rec["peer"]) if rec.get("peer") else None
    if rec.get("pending") is not False and _endpoint_moved(rec, peer):
        peer = None  # the current token never goes to the old endpoint
    headers = tools._auth_header((peer or {}).get("auth", {}) or {})
    params: dict[str, Any] = {"id": rec["task_id"]}
    if rec.get("tenant"):
        params["tenant"] = rec["tenant"]
    return headers, params


def _origin(url: str) -> tuple[str, str, Optional[int]]:
    parts = urllib.parse.urlsplit(url or "")
    scheme = parts.scheme.lower()
    return scheme, (parts.hostname or "").lower(), parts.port or {"http": 80, "https": 443}.get(scheme)


def origin_key(url: str) -> str:
    """``scheme://host:port`` of ``url`` (default ports filled in), as stored in a record's ``peer_origin``."""
    scheme, host, port = _origin(url)
    return f"{scheme}://{host}:{port}"


def _endpoint_moved(rec: dict, peer: Optional[dict]) -> bool:
    """Whether the configured ``peer`` of ``rec`` now points at another scheme, host or port than it did
    when the record was created (the operator moved it). The record's rpc url may come from the peer's
    Agent Card, on another origin than the configured URL, so it is the configured URL's origin at that
    moment (``peer_origin``) that is compared. A record without it (an earlier version's) and a peer
    named by its URL are never moved."""
    stored = rec.get("peer_origin")
    if not stored or peer is None or str(rec.get("peer") or "").startswith(("http://", "https://")):
        return False
    try:
        return origin_key(peer.get("url", "")) != stored
    except ValueError:  # an unparsable port
        return True


def _read(path: Path) -> Optional[dict]:
    with contextlib.suppress(OSError, ValueError):
        rec = json.loads(path.read_text(encoding="utf-8-sig"))
        if isinstance(rec, dict) and rec.get("task_id"):
            return rec
    return None


def _progress_text(event: Any) -> str:
    """The status text of one stream payload of a task still running, "" for any other payload."""
    if isinstance(event, dict) and "jsonrpc" in event:
        event = event.get("result")
    if not isinstance(event, dict):
        return ""
    update = next((event[k] for k in ("statusUpdate", "task") if isinstance(event.get(k), dict)), event)
    status = update.get("status")
    if not isinstance(status, dict) or _norm_state(status.get("state")) != protocol.STATE_WORKING:
        return ""
    message = status.get("message")
    return protocol.extract_text(message).strip() if isinstance(message, dict) else ""


def _local_chat(rec: dict) -> str:
    """The gateway session id of ``rec``'s caller when that is a local chat (Desktop, web, phone, CLI), else ""."""
    origin = rec.get("origin")
    return str(origin.get("chat_id") or "") if isinstance(origin, dict) and origin.get("platform") == "local" else ""


def on_session_open(session_id: str = "", **_: Any) -> None:
    """``on_session_open`` hook (a client opened a local chat; runs in the owning profile's scope):
    results the gateway refused while that chat was closed are delivered now."""
    if session_id and (fol := current_follower()) is not None:
        fol.session_opened(session_id)


def _inbound_task(rec: Any) -> str:
    inbound = rec.get("inbound") if isinstance(rec, dict) else None
    return str(inbound.get("task_id") or "") if isinstance(inbound, dict) else ""


def _peer_terminal(rec: dict) -> bool:
    """The record holds a result the peer will not change (input-required still runs there)."""
    result = rec.get("result")
    return isinstance(result, dict) and _norm_state(result.get("state")) in protocol.TERMINAL_STATES


def retire_records(unserved) -> list[dict]:
    """With no follower running yet (adapter ``connect``): each pending record of a call made serving
    an inbound task for which ``unserved(task_id)`` holds becomes its tombstone, nothing injected;
    returns those whose peer task may still run (to be cancelled)."""
    cancel, pending_dir = [], get_hermes_home() / PENDING_DIR
    for rec in list_records():
        if not (task_id := _inbound_task(rec)) or not unserved(task_id):
            continue
        path = _record_path(pending_dir, rec)
        if not _peer_terminal(rec):
            cancel.append(dict(rec))
        if not isinstance(rec.get("result"), dict):
            rec["result"] = {"state": protocol.STATE_CANCELED, "text": ""}
        rec["delivered_at"] = time.time()
        try:
            _write_json(_tombstone(path), rec)
            path.unlink()
        except OSError:
            logger.warning("A2A: could not retire the record of task %s", rec["task_id"], exc_info=True)
    return cancel


def find_records(task_id: str) -> list[dict]:
    """This profile's pending records of ``task_id``: one per peer that returned that id, oldest first."""
    return [rec for rec in list_records() if rec["task_id"] == task_id]


def find_delivered(task_id: str) -> list[dict]:
    """The tombstones of ``task_id`` (result text and ``delivered_at``), any age: one per peer."""
    return [rec for rec in list_delivered(max_age=float("inf")) if rec["task_id"] == task_id]


def list_records() -> list[dict]:
    """This profile's pending async calls (records not yet delivered or set aside), oldest first."""
    with contextlib.suppress(FileNotFoundError):
        paths = sorted((get_hermes_home() / PENDING_DIR).glob("*.json"))
        return sorted((rec for p in paths if not p.name.startswith(".") and not p.name.endswith(DELIVERED_SUFFIX)
                       and (rec := _read(p))), key=lambda r: r.get("created_at") or 0)
    return []


def list_delivered(max_age: float = DELIVERED_LISTED, now: Optional[float] = None) -> list[dict]:
    """This profile's tombstones delivered within ``max_age`` seconds, oldest first."""
    cutoff = (now if now is not None else time.time()) - max_age
    with contextlib.suppress(FileNotFoundError):
        recs = (_read(p) for p in (get_hermes_home() / PENDING_DIR).glob("*" + DELIVERED_SUFFIX))
        return sorted((r for r in recs if r and float(r.get("delivered_at") or 0) >= cutoff),
                      key=lambda r: r.get("delivered_at") or 0)
    return []


def update_record(target: dict, **fields: Any) -> Optional[dict]:
    """Change fields of this profile's pending record of ``target`` (its peer, rpc url and task id)
    through its follower (under the delivery lock) or, with none running in this process, in the file;
    None when there is no such record."""
    if (fol := current_follower()) is not None:
        return fol.update(target, **fields)
    path = _record_path(get_hermes_home() / PENDING_DIR, target)
    if (rec := _read(path)) is None:
        return None
    rec.update(fields)
    _write_json(path, rec)
    return rec


def new_record(*, peer: str, rpc_url: str, task_id: str, context_id: str, tenant: str,
               caller: dict[str, Any], state: str = "", peer_url: str = "") -> dict[str, Any]:
    rec: dict[str, Any] = {"peer": peer, "rpc_url": rpc_url, "task_id": task_id, "context_id": context_id,
                           "session_key": caller.get("session_key") or "", "origin": caller.get("origin"),
                           "created_at": time.time(), "state": _norm_state(state)}
    if tenant:
        rec["tenant"] = tenant
    if peer_url:  # the configured url of the peer now: what a later config change is compared with
        rec["peer_origin"] = origin_key(peer_url)
    if caller.get("inbound"):  # made serving an inbound A2A task (chain.py)
        rec["inbound"], rec["hop"] = dict(caller["inbound"]), int(caller.get("hop") or 0)
    return rec


__all__ = ["ResultFollower", "capture_caller", "current_follower", "find_delivered", "find_records", "format_group",
           "format_result", "group_outcome",
           "list_delivered", "list_records", "new_record", "on_session_open", "register_context", "start_follower", "stop_follower", "task_request", "update_record"]
