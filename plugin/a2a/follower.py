"""Async ``a2a_call`` results: pending records and the per-profile follower that delivers them.

An async call leaves ``<profile home>/a2a_pending/<task>.json`` (peer name, rpc url, task and context
ids, the caller's session key / origin — never a token). The follower of that profile, started by the
A2A adapter's ``connect()`` in the adapter's profile scope, holds a ``SubscribeToTask`` stream per
record, polls ``GetTask`` every tick as a safety net, and on a terminal state persists the reply to the
conversation log and injects it into the caller's session with the profile's own ``PluginContext``.
Once the injection is accepted the record becomes the tombstone ``<task>.delivered.json`` (result text
and delivery time kept: "accepted" only means the turn was scheduled, so ``a2a_task_get`` can still
hand the result back); an in-memory delivered set, checked and updated under one lock with that
rename, and a scan that never loads a tombstone make stream + poll + reload deliver at most once.
A record whose peer left the config, or whose GetTask failed for ``UNREACHABLE_LIMIT``, is delivered
once as lost.

Registries are keyed by profile home (``hermes_home_key``): ``register(ctx)`` runs under the
plugin manager's home scope, the adapter under its profile's runtime scope, and a tool call under
its session's profile scope, so each finds its own profile's entries."""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import json
import logging
import os
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, Optional

from hermes_constants import get_hermes_home, hermes_home_key, mkdir_under_hermes_home

from . import exchange, protocol, security

logger = logging.getLogger(__name__)

PENDING_DIR = "a2a_pending"
POLL_INTERVAL = 30.0  # seconds between GetTask safety-net polls / directory rescans / inject retries
MAX_BACKOFF = 30.0  # cap of the resubscribe backoff
MAX_ATTEMPTS = 20  # refused injections before a record is set aside as .failed
_STREAM_READ_TIMEOUT = 90.0  # a Hermes peer sends a keepalive every 5 s
_LOST = "lost"
_CLIENT_TERMINAL = protocol.TERMINAL_STATES | {protocol.STATE_INPUT_REQUIRED}
CLEANUP_INTERVAL = 6 * 3600.0  # seconds between exchange / received-files clean-ups (D9)
DELIVERED_SUFFIX = ".delivered.json"  # tombstone of a delivered record
DELIVERED_LISTED = 24 * 3600.0  # a2a_task_list shows tombstones this recent
DELIVERED_KEPT = 7 * 86400.0  # the clean-up removes older tombstones
UNREACHABLE_LIMIT = 24 * 3600.0  # GetTask failing this long (never "not found") gives the result up
_PEER_REMOVED = ("lost: peer '{peer}' is no longer configured (a2a_agents), so the result of this task "
                 "cannot be fetched. Send the request again if it is still needed.")
_PEER_UNREACHABLE = ("lost: peer unreachable. GetTask has failed for {hours:g} h, so the result of this "
                     "task is given up. Send the request again if it is still needed.")


def cleanup_files(now: Optional[float] = None) -> int:
    """Delete exchange and received files, and delivered-record tombstones, older than 7 days (this
    profile's scope). Never raises."""
    removed = 0
    try:
        removed += exchange.cleanup(now=now)
    except Exception:
        logger.warning("A2A: file clean-up failed", exc_info=True)
    cutoff = (now if now is not None else time.time()) - DELIVERED_KEPT
    with contextlib.suppress(OSError):
        for path in (get_hermes_home() / PENDING_DIR).glob("*" + DELIVERED_SUFFIX):
            rec = _read(path) or {}
            with contextlib.suppress(OSError, TypeError, ValueError):
                if float(rec.get("delivered_at") or path.stat().st_mtime) < cutoff:
                    path.unlink()
                    removed += 1
    return removed

_registry_lock = threading.Lock()
_contexts: dict[str, Any] = {}  # profile home key -> PluginContext
_followers: dict[str, ResultFollower] = {}  # profile home key -> running follower


def _home_key(home: Path | str | None = None) -> str:
    return hermes_home_key(home if home is not None else get_hermes_home())


def register_context(ctx: Any) -> None:
    """Remember the PluginContext of the profile whose plugin manager is calling ``register``."""
    with _registry_lock:
        _contexts[_home_key()] = ctx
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


def short_state(state: str) -> str:
    return state.replace("TASK_STATE_", "").replace("_", "-").lower()


def _norm_state(state: Any) -> str:
    """v1.0 ``TASK_STATE_*``; a v0.3 lowercase state (``input-required``) is mapped onto it."""
    state = str(state or "")
    return state if not state or state.startswith("TASK_STATE_") else "TASK_STATE_" + state.upper().replace("-", "_")


def is_client_terminal(state: str) -> bool:
    """Terminal for the caller: the A2A terminal states plus input-required (the turn is the caller's)."""
    return _norm_state(state) in _CLIENT_TERMINAL


def _record_name(task_id: str) -> str:
    """Peer-chosen ids name a file only when they are plain ASCII; anything else is hashed."""
    if protocol.is_file_safe_context_id(task_id) and 0 < len(task_id) <= 128:
        return f"{task_id}.json"
    return f"{hashlib.sha256(task_id.encode('utf-8')).hexdigest()[:40]}.json"


def _tombstone_name(task_id: str) -> str:
    return _record_name(task_id)[:-len(".json")] + DELIVERED_SUFFIX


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
    result = rec["result"]
    state, text = result["state"], result.get("text") or ""
    context_id = security.safe_label(rec["context_id"])
    head = (f"[A2A result] peer={rec['peer']} task={security.safe_label(rec['task_id'])} context={context_id} "
            f"state={short_state(state)}")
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
    return f"{head}\n\n{body}"


class ResultFollower:
    """Delivers the async a2a_call results of ONE profile home (see the module docstring)."""

    def __init__(self, home: Path, scope: contextvars.Context, ctx: Any, *, poll_interval: float = POLL_INTERVAL,
                 max_backoff: float = MAX_BACKOFF, max_attempts: int = MAX_ATTEMPTS, clock=time.time) -> None:
        self.home, self.key, self.ctx, self.clock = Path(home), _home_key(home), ctx, clock
        self._scope = scope
        self.poll_interval, self.max_backoff, self.max_attempts = poll_interval, max_backoff, max_attempts
        self._lock = threading.RLock()
        self._records: dict[str, dict] = {}  # task_id -> pending record (the dict also written to disk)
        self._followed: set[str] = set()  # task ids with a live subscription thread
        self._delivered: set[str] = set()  # task ids whose injection was accepted (or set aside)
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
        thread = threading.Thread(target=scope.run, args=(target,), name=name, daemon=True)
        thread.start()
        return thread

    # ── records ──────────────────────────────────────────────────────────────
    def _write(self, rec: dict) -> None:
        mkdir_under_hermes_home(self.pending_dir)
        path = self.pending_dir / _record_name(rec["task_id"])
        tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text(json.dumps(rec, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, path)

    def add(self, rec: dict) -> None:
        """A new async call (tool thread): write its record, then follow it at once."""
        rec = {**rec, "attempts": 0}
        self._write(rec)
        self._track(rec)

    def _track(self, rec: dict) -> None:
        tid = rec["task_id"]
        with self._lock:
            if not self.running or tid in self._delivered:
                return
            rec = self._records.setdefault(tid, rec)
            if "result" in rec or tid in self._followed:
                return
            self._followed.add(tid)
        self._run_thread(lambda: self._follow(rec), f"a2a-follow-{tid[:8]}")

    def scan(self) -> None:
        """Load records written to this profile's pending dir that are not followed yet."""
        with contextlib.suppress(FileNotFoundError):
            for path in sorted(self.pending_dir.glob("*.json")):
                if path.name.startswith(".") or path.name.endswith(DELIVERED_SUFFIX):
                    continue
                if (path.parent / (path.name[:-len(".json")] + DELIVERED_SUFFIX)).exists():
                    # already delivered (a tool rewrote the record after the rename): never again
                    with contextlib.suppress(OSError):
                        path.unlink()
                    continue
                try:
                    rec = json.loads(path.read_text(encoding="utf-8"))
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

    def update(self, task_id: str, **fields: Any) -> Optional[dict]:
        """Change fields of a followed (or on-disk) record under the delivery lock; None when the
        task is not pending here any more."""
        with self._lock:
            if task_id in self._delivered:
                return None
            rec = self._records.get(task_id) or _read(self.pending_dir / _record_name(task_id))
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

    def _poll(self, rec: dict) -> Optional[tuple[str, str]]:
        """GetTask -> (state, text) when terminal or lost, else None (still running / unreachable).
        Lost also when the peer left the config, or GetTask has failed for ``UNREACHABLE_LIMIT``."""
        from . import tools
        if rec.get("peer") and tools._resolve_peer(rec["peer"]) is None:
            return _LOST, _PEER_REMOVED.format(peer=rec["peer"])
        headers, params = task_request(rec)
        body = {"jsonrpc": "2.0", "id": protocol.new_task_id(), "method": "GetTask", "params": params}
        try:
            resp = tools._http_post_json(rec["rpc_url"], body, headers, 30)
        except Exception as e:
            logger.debug("A2A: GetTask %s at %s failed: %s", rec["task_id"], rec["rpc_url"], e)
            return self._unreachable(rec)
        if "error" in resp:
            return (_LOST, "") if self._not_found(resp["error"]) else self._unreachable(rec)
        self._mark_unreachable(rec, None)
        task = resp.get("result")
        state = _norm_state(((task or {}).get("status") or {}).get("state")) if isinstance(task, dict) else ""
        return (state, self._result_text(rec, task)) if is_client_terminal(state) else None

    def _mark_unreachable(self, rec: dict, since: Optional[float]) -> None:
        """Set (``since``) or clear (None) the start of a GetTask failure run, on disk too."""
        with self._lock:
            if rec["task_id"] in self._delivered or rec.get("unreachable_since") == since:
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
        None when the stream ends (or fails) first."""
        from hermes_cli.urllib_security import open_credentialed_url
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
                    if self._stop.is_set():
                        return None
                    line = raw.decode("utf-8", "replace").strip()
                    if not line.startswith("data:"):
                        continue
                    if (outcome := self._stream_event(json.loads(line[5:].strip() or "{}"), artifacts)) is not None:
                        return self._with_files(rec, outcome, artifacts)
        except Exception as e:
            logger.debug("A2A: SubscribeToTask %s at %s ended: %s", rec["task_id"], rec["rpc_url"], e)
        return None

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
        GetTask and resubscribed with backoff (capped)."""
        tid, backoff = rec["task_id"], 1.0
        try:
            while not self._stop.is_set() and tid not in self._delivered:
                outcome = self._subscribe(rec) or self._poll(rec)
                if outcome is not None:
                    self._deliver(rec, *outcome)
                    return
                if self._stop.wait(backoff):
                    return
                backoff = min(backoff * 2, self.max_backoff)
        finally:
            with self._lock:
                self._followed.discard(tid)

    def _tick_loop(self) -> None:
        while not self._stop.wait(self.poll_interval):
            try:
                self.tick()
            except Exception:
                logger.warning("A2A: async result follower tick failed", exc_info=True)

    def tick(self) -> None:
        """Rescan the pending dir, retry refused injections, and GetTask every task still running;
        every CLEANUP_INTERVAL also clear old transferred files."""
        if time.time() - self._last_cleanup >= CLEANUP_INTERVAL:
            self._last_cleanup = time.time()
            self._scope.copy().run(cleanup_files)
        self.scan()
        with self._lock:
            records = list(self._records.values())
        for rec in records:
            if self._stop.is_set():
                return
            if isinstance(result := rec.get("result"), dict):
                self._deliver(rec, result["state"], result.get("text", ""))
            elif (outcome := self._poll(rec)) is not None:
                self._deliver(rec, *outcome)

    # ── delivery ─────────────────────────────────────────────────────────────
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
        poll, or a reload) never injects again."""
        tid = rec["task_id"]
        with self._lock:
            if self._stop.is_set():
                return False
            if tid in self._delivered:
                return False
            rec = self._records.get(tid) or rec
            if "result" not in rec:
                rec["result"] = {"state": state, "text": text}
            if not rec.get("persisted"):
                protocol.persist_message(rec["context_id"], "agent", text or f"[{short_state(state)}]", tid)
                protocol.metrics.inbound_total += 1
                rec["persisted"] = True
            path = self.pending_dir / _record_name(tid)
            if _norm_state(state) == protocol.STATE_CANCELED and (
                    rec.get("caller_cancelled") or (_read(path) or {}).get("caller_cancelled")):
                # a2a_task_cancel asked for it and already told the caller: nothing to inject. The file
                # is re-read because the tool may have marked it from another process.
                self._delivered.add(tid)
                self._records.pop(tid, None)
                with contextlib.suppress(FileNotFoundError):
                    path.unlink()
                logger.info("A2A: task %s from %s cancelled by the caller; no result injected", tid, rec["peer"])
                return False
            if self._inject(rec, format_result(rec)):
                # Accepted only means scheduled: keep the result as a tombstone, never re-delivered.
                self._delivered.add(tid)
                self._records.pop(tid, None)
                rec["delivered_at"] = self.clock()
                try:
                    self._write(rec)
                    os.replace(path, self.pending_dir / _tombstone_name(tid))
                except OSError:
                    logger.warning("A2A: could not keep the delivered result of task %s", tid, exc_info=True)
                    with contextlib.suppress(OSError):
                        path.unlink()
                logger.info("A2A: delivered async result of task %s (%s) from %s", tid, short_state(state), rec["peer"])
                return True
            rec["attempts"] = int(rec.get("attempts", 0)) + 1
            if rec["attempts"] >= self.max_attempts:
                logger.error("A2A: result of task %s from %s was refused %d times; kept as %s.failed (check "
                             "plugins.entries.%s.allow_gateway_injection and the caller session)", tid, rec["peer"],
                             rec["attempts"], path.name, getattr(self.ctx, "plugin_id", "?"))
                self._write(rec)
                with contextlib.suppress(OSError):
                    os.replace(path, path.with_name(path.name + ".failed"))
                self._delivered.add(tid)
                self._records.pop(tid, None)
            else:
                logger.warning("A2A: result of task %s not accepted for injection (attempt %d); retrying next tick",
                               tid, rec["attempts"])
                self._write(rec)
            return False

    # ── tool-side helpers ────────────────────────────────────────────────────
    def injection_allowed(self) -> bool:
        """Whether this profile's config grants the plugin gateway injection (same key the host reads)."""
        from . import tools
        cfg = self._scope.copy().run(tools._load_config)
        entry = ((cfg.get("plugins") or {}).get("entries") or {}).get(getattr(self.ctx, "plugin_id", ""))
        return isinstance(entry, dict) and entry.get("allow_gateway_injection") is True


def task_request(rec: dict) -> tuple[dict, dict]:
    """(headers, params) for a task RPC (GetTask, SubscribeToTask, CancelTask) on a pending record's
    peer; the auth header is re-resolved from config each time."""
    from . import tools
    peer = tools._resolve_peer(rec["peer"]) if rec.get("peer") else None
    headers = tools._auth_header((peer or {}).get("auth", {}) or {})
    params: dict[str, Any] = {"id": rec["task_id"]}
    if rec.get("tenant"):
        params["tenant"] = rec["tenant"]
    return headers, params


def _read(path: Path) -> Optional[dict]:
    with contextlib.suppress(OSError, ValueError):
        rec = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(rec, dict) and rec.get("task_id"):
            return rec
    return None


def read_record(task_id: str) -> Optional[dict]:
    """This profile's pending record of ``task_id``, None once delivered (or never made here)."""
    return _read(get_hermes_home() / PENDING_DIR / _record_name(task_id))


def read_delivered(task_id: str) -> Optional[dict]:
    """The tombstone of ``task_id`` (its result text and ``delivered_at``), None if not delivered."""
    return _read(get_hermes_home() / PENDING_DIR / _tombstone_name(task_id))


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


def update_record(task_id: str, **fields: Any) -> Optional[dict]:
    """Change fields of this profile's pending record through its follower (under the delivery lock)
    or, with none running in this process, in the file; None when there is no such record."""
    if (fol := current_follower()) is not None:
        return fol.update(task_id, **fields)
    path = get_hermes_home() / PENDING_DIR / _record_name(task_id)
    if (rec := _read(path)) is None:
        return None
    rec.update(fields)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(rec, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)
    return rec


def new_record(*, peer: str, rpc_url: str, task_id: str, context_id: str, tenant: str,
               caller: dict[str, Any], state: str = "") -> dict[str, Any]:
    rec: dict[str, Any] = {"peer": peer, "rpc_url": rpc_url, "task_id": task_id, "context_id": context_id,
                           "session_key": caller.get("session_key") or "", "origin": caller.get("origin"),
                           "created_at": time.time(), "state": _norm_state(state)}
    if tenant:
        rec["tenant"] = tenant
    return rec


__all__ = ["ResultFollower", "capture_caller", "current_follower", "format_result", "list_delivered", "list_records",
           "new_record", "read_delivered", "read_record", "register_context", "start_follower", "stop_follower", "task_request", "update_record"]
