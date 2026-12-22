"""A2A protocol helpers — Agent Card, JSON-RPC framing, task store, conversation persistence.
Wire shape is A2A v1.0: SCREAMING_SNAKE_CASE states/roles; Parts and StreamResponse events are
discriminated by member presence (no ``kind``/``final``); SSE closure signals the terminal state.
Stdlib only. ``extract_text`` stays tolerant of v0.3 peers."""

from __future__ import annotations

import builtins
import contextlib
import hashlib
import json
import logging
import os
import queue
import stat
import threading
import time
import uuid
from collections import OrderedDict, defaultdict, deque
from concurrent.futures import Future
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Callable, Optional

from gateway.platforms._shared import coerce_port as _coerce_int
from hermes_constants import get_hermes_home, mkdir_under_hermes_home

from .process_state import survive_reload

try:
    import fcntl
except ImportError:  # Windows: appends to a conversation log and its clean-up are not serialised
    fcntl = None

logger = logging.getLogger(__name__)

PROTOCOL_VERSION = "1.0"

# A2A v1.0 task lifecycle states + message roles.
STATE_SUBMITTED, STATE_WORKING, STATE_INPUT_REQUIRED = "TASK_STATE_SUBMITTED", "TASK_STATE_WORKING", "TASK_STATE_INPUT_REQUIRED"
STATE_COMPLETED, STATE_FAILED = "TASK_STATE_COMPLETED", "TASK_STATE_FAILED"
STATE_CANCELED, STATE_REJECTED = "TASK_STATE_CANCELED", "TASK_STATE_REJECTED"
TERMINAL_STATES = frozenset({STATE_COMPLETED, STATE_FAILED, STATE_CANCELED, STATE_REJECTED})
_SETTLED_STATES = TERMINAL_STATES | {STATE_INPUT_REQUIRED}  # the agent has replied: nothing more is on its way
ROLE_USER, ROLE_AGENT = "ROLE_USER", "ROLE_AGENT"

# A reply starting with this marker is a clarification request -> TASK_STATE_INPUT_REQUIRED (marker stripped).
INPUT_REQUIRED_MARKER = "[INPUT_REQUIRED]"

# JSON-RPC / A2A error codes. -32001..-32003 are A2A spec-defined; custom errors
# live at -32050..-32059 (implementation-defined space, clear of the A2A block).
ERR_PARSE, ERR_INVALID_PARAMS, ERR_METHOD_NOT_FOUND = -32700, -32602, -32601
ERR_TASK_NOT_FOUND, ERR_TASK_NOT_CANCELABLE = -32001, -32002  # A2A spec: TaskNotFoundError / TaskNotCancelableError
ERR_UNAUTHORIZED, ERR_RATE_LIMITED, ERR_UNTRUSTED_PEER = -32050, -32051, -32052
# Hermes extension hermes/askTask: the task has no running turn / no answer could be given.
ERR_TASK_NOT_RUNNING, ERR_ASK_UNAVAILABLE = -32053, -32054

# Anti-loop: max inbound turns per context. A2A_MAX_PINGPONG_TURNS env, capped at 20.
_DEFAULT_MAX_PINGPONG, _HARD_MAX_PINGPONG = 5, 20
_RATE_LIMIT_DEFAULT, _RATE_WINDOW = 60, 60.0  # requests per minute, window seconds


def _env_int(name: str, default: int) -> int:
    return _coerce_int(os.getenv(name, default), default)


def max_pingpong_turns() -> int:
    v = _env_int("A2A_MAX_PINGPONG_TURNS", _DEFAULT_MAX_PINGPONG)
    return max(1, min(v, _HARD_MAX_PINGPONG))


def now_iso() -> str:
    """ISO 8601 UTC timestamp with millisecond precision (A2A v1.0)."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_agent_card(*, name: str, url: str, description: str, skills: Optional[list[dict]] = None,
                     streaming: bool = False, push_notifications: bool = False, auth_required: bool = False,
                     tenant: str = "") -> dict:
    """A2A v1.0 Agent Card. ``tenant`` is the optional multi-tenancy routing key on
    AgentInterface; when present, clients MUST echo it in request params."""
    iface: dict[str, Any] = {"url": url, "protocolBinding": "JSONRPC", "protocolVersion": PROTOCOL_VERSION, **({"tenant": tenant} if tenant else {})}
    card: dict[str, Any] = {
        "name": name,
        "description": description,
        "url": url,  # convenience for pre-1.0 clients; canonical is supportedInterfaces
        "version": "1.0.0",
        "provider": {"organization": os.getenv("A2A_PROVIDER_ORG", "Hermes Agent"), "url": os.getenv("A2A_PROVIDER_URL", "") or url},
        "supportedInterfaces": [iface],
        "capabilities": {"streaming": streaming, "pushNotifications": push_notifications,
                         "stateTransitionHistory": False, "extendedAgentCard": False},
        "defaultInputModes": ["text/plain"], "defaultOutputModes": ["text/plain"], "skills": skills or [],
    }
    if auth_required:
        card["securitySchemes"] = {"bearer": {"type": "http", "scheme": "bearer"}}
        card["security"] = [{"bearer": []}]
    return card


def skills_from_toolsets(toolsets: list[str] | dict[str, list[str]] | None) -> list[dict]:
    """A2A skill descriptors from toolset names or a toolset -> tool-names mapping (tool names
    become tags, max 10)."""
    if not isinstance(toolsets, dict):
        toolsets = {ts: [] for ts in set(toolsets or [])}
    skills = [{"id": f"toolset.{name}", "name": name, "description": f"Hermes '{name}' capabilities",
               "tags": [name] + [str(t) for t in (toolsets[name] or [])][:10]} for name in sorted(toolsets)]
    return skills or [{"id": "general", "name": "general", "description": "General-purpose conversational agent", "tags": ["general"]}]


def jsonrpc_result(req_id: Any, result: Any) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def jsonrpc_error(req_id: Any, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def send_message_response(payload: dict) -> dict:
    """v1.0 SendMessageResponse oneof: exactly one of ``task`` / ``message``."""
    if isinstance(payload, dict) and payload.get("status") and payload.get("id"):
        return {"task": payload}
    return {"message": payload}


def unwrap_send_message_response(result: Any) -> Any:
    """Task/Message inside a v1.0 response; legacy bare payloads pass through."""
    if isinstance(result, dict):
        if isinstance(result.get("task"), dict):
            return result["task"]
        if isinstance(result.get("message"), dict):
            return result["message"]
    return result


def stream_task(task: dict) -> dict:
    """v1.0 StreamResponse with a task member."""
    return {"task": task}


def new_task_id() -> str:
    return "task-" + uuid.uuid4().hex[:16]


def new_context_id() -> str:
    return "ctx-" + uuid.uuid4().hex[:16]


def message_context_id(scope: str, message_id: str) -> str:
    """The context a first message without a ``contextId`` opens. Named by the message, so a retry
    of that send after a timeout reopens the same context instead of a fresh one."""
    return "ctx-" + hashlib.sha256(f"{scope}\0{message_id}".encode()).hexdigest()[:16]


def text_part(text: str) -> dict:
    """v1.0 text Part (member-presence discriminated, no ``kind``)."""
    return {"text": text, "mediaType": "text/plain"}


def text_message(role: str, text: str, context_id: str = "") -> dict:
    """A2A v1.0 Message with a single text Part."""
    msg: dict[str, Any] = {"role": role, "parts": [text_part(text)], "messageId": uuid.uuid4().hex}
    if context_id:
        msg["contextId"] = context_id
    return msg


def _file_note(fname: str, body: str, mtype: str) -> str:
    label = f"[file: {fname}]" if fname else "[file]"
    return f"{label} {body}" + (f" ({mtype})" if mtype else "")


def _json_or_str(data: Any) -> str:
    try:
        return json.dumps(data, ensure_ascii=False, default=str)
    except (TypeError, ValueError):
        return str(data)


def extract_text(message_or_params: dict, *, skip_raw: bool = False) -> str:
    """Concatenated text from an A2A Message / Task-result / params payload. v1.0, v0.3
    (``kind``) and pre-0.3 (``type``) Parts all carry ``text``; file Parts render as
    URL/filename (raw base64 noted, not decoded, unless ``skip_raw``: the caller saves it);
    data Parts render their JSON. ``file://`` Parts are never text: ``exchange`` verifies them."""
    msg = message_or_params.get("message", message_or_params)
    chunks = []
    for part in msg.get("parts", []) if isinstance(msg, dict) else []:
        if not isinstance(part, dict):
            continue
        if isinstance(txt := part.get("text"), str):
            chunks.append(txt)
        elif isinstance(url := part.get("url"), str) and url.startswith("file:"):
            continue
        elif isinstance(url, str) and url:
            chunks.append(_file_note(part.get("filename") or part.get("name") or "", url,
                                     part.get("mediaType") or part.get("mimeType") or ""))
        elif isinstance(v03 := part.get("file"), dict) and isinstance(v03.get("fileWithUri"), str):
            chunks.append(_file_note(v03.get("name") or "", v03["fileWithUri"], v03.get("mimeType") or ""))
        elif isinstance(part.get("raw"), str) and not skip_raw:
            chunks.append(_file_note(part.get("filename") or "", f"{len(part['raw'])} bytes base64-encoded",
                                     part.get("mediaType") or ""))
        elif (data := part.get("data")) is not None:
            chunks.append(f"[data ({part.get('mediaType') or 'application/json'})]\n{_json_or_str(data)}")
    return "\n".join(chunks).strip()


def extract_message_id(params: dict) -> str:
    """v1.0 puts messageId inside the Message; a peer retrying a send repeats it."""
    msg = params.get("message") or {}
    return str(msg.get("messageId") or "") if isinstance(msg, dict) else ""


def extract_context_id(params: dict) -> str:
    """v1.0 puts contextId inside the Message; tolerate legacy top-level."""
    msg = params.get("message") or {}
    return (str(msg.get("contextId") or "") if isinstance(msg, dict) else "") or str(params.get("contextId") or "")


def build_task(task_id: str, context_id: str, state: str, agent_text: str = "", *, created_at: str = "",
               files: Optional[list[dict]] = None) -> dict:
    """A2A v1.0 Task. ``created_at`` is accepted but NOT serialized: the v1.0 Task proto has no
    createdAt and strict ProtoJSON parsers (a2a-sdk) reject unknown fields."""
    status: dict[str, Any] = {"state": state, "timestamp": now_iso()}
    task: dict[str, Any] = {"id": task_id, "contextId": context_id, "status": status}
    if agent_text:
        task["status"]["message"] = text_message(ROLE_AGENT, agent_text, context_id)
        if state == STATE_COMPLETED:
            task["artifacts"] = [{"artifactId": uuid.uuid4().hex, "parts": [text_part(agent_text)]}]
    if files and state in (STATE_COMPLETED, STATE_INPUT_REQUIRED):
        task.setdefault("artifacts", []).append(file_artifact(files))
    return task


def file_artifact(files: list[dict]) -> dict:
    """The result files of a task (``exchange.file_part`` Parts) as one artifact."""
    return {"artifactId": uuid.uuid4().hex, "name": "files", "parts": list(files)}


def status_update(task_id: str, context_id: str, state: str, text: str = "") -> dict:
    """v1.0 StreamResponse with a statusUpdate member."""
    status: dict[str, Any] = {"state": state, "timestamp": now_iso()}
    if text:
        status["message"] = text_message(ROLE_AGENT, text, context_id)
    return {"statusUpdate": {"taskId": task_id, "contextId": context_id, "status": status}}


def artifact_update(task_id: str, context_id: str, text: str) -> dict:
    """v1.0 StreamResponse with an artifactUpdate member."""
    artifact = {"artifactId": uuid.uuid4().hex, "parts": [text_part(text)]}
    return {"artifactUpdate": {"taskId": task_id, "contextId": context_id, "artifact": artifact}}


def sse_data(payload: dict, req_id: Any = None) -> str:
    """One StreamResponse as an SSE data frame. §9.4 requires a full JSON-RPC envelope (a2a-sdk
    breaks on bare StreamResponses); ``req_id=None`` is the legacy no-envelope fallback."""
    envelope = jsonrpc_result(req_id, payload) if req_id is not None else payload
    return f"data: {json.dumps(envelope, ensure_ascii=False)}\n\n"


def sse_done() -> str:
    """Stream-closure marker as an SSE *comment* — ``data: {}`` would make JSON-RPC clients parse."""
    return ": done\n\n"


class TurnTracker:
    """Counts inbound turns per context_id; beyond max_pingpong_turns() the adapter rejects."""

    _TTL = 3600  # prune contexts idle longer than 1 hour

    def __init__(self) -> None:
        self._turns: dict[str, tuple[int, float]] = {}  # context_id -> (count, last_seen)
        self._lock = threading.Lock()

    def track(self, context_id: str) -> int:
        """Increment and return the turn count; prunes stale contexts."""
        with self._lock:
            now = time.time()
            self._turns = {cid: v for cid, v in self._turns.items() if now - v[1] <= self._TTL}
            count = self._turns.get(context_id, (0, now))[0] + 1
            self._turns[context_id] = (count, now)
            return count

    def reset(self, context_id: str) -> None:
        with self._lock:
            self._turns.pop(context_id, None)


class RateLimiter:
    """Sliding-window request limiter, one bucket per authenticated identity."""

    def __init__(self) -> None:
        self._buckets: dict[tuple[str, str], deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, identity: str, *, bucket: str = "", multiplier: int = 1) -> bool:
        """Count one request for ``identity``. A named ``bucket`` is counted apart from the default
        one, with ``multiplier`` times the configured limit."""
        with self._lock:
            limit = max(1, _env_int("A2A_RATE_LIMIT", _RATE_LIMIT_DEFAULT)) * multiplier
            now = time.time()
            stamps = self._buckets[(identity, bucket)]
            while stamps and now - stamps[0] > _RATE_WINDOW:
                stamps.popleft()
            if len(stamps) >= limit:
                return False
            stamps.append(now)
            return True


class Metrics:
    """Counters for A2A operations (module singleton ``metrics`` shared by the inbound adapter
    and outbound tools; not persisted)."""

    inbound_total: int  # the counters are set in __init__ from _COUNTERS
    outbound_total: int
    streams_started: int
    push_sent: int
    push_failed: int
    tasks_completed: int
    tasks_failed: int
    anti_loop_triggers: int
    rate_limit_triggers: int

    _COUNTERS = ("inbound_total", "outbound_total", "streams_started", "push_sent", "push_failed",
                 "tasks_completed", "tasks_failed", "anti_loop_triggers", "rate_limit_triggers")

    def __init__(self) -> None:
        for name in self._COUNTERS:
            setattr(self, name, 0)
        self._start_time = time.time()
        self._latencies: deque[float] = deque(maxlen=100)  # last 100 completed inbound tasks

    def record_latency(self, seconds: float) -> None:
        self._latencies.append(seconds)

    def avg_latency(self) -> float:
        return sum(self._latencies) / len(self._latencies) if self._latencies else 0.0

    def snapshot(self) -> dict[str, Any]:
        return {"uptime_seconds": round(time.time() - self._start_time, 1), **{n: getattr(self, n) for n in self._COUNTERS},
                "avg_latency_ms": round(self.avg_latency() * 1000, 1)}


# One set of counters for the adapter and the tools, also across a force reload (process_state.py).
metrics = survive_reload("protocol.metrics", Metrics)


class TaskStore:
    """In-memory A2A tasks, kept after completion for tasks/get. Records carry agent slug, tenant
    and owner (the creating client, ``A2ASecurityContext.owner_key``); readers pass a scope and get
    not-found outside it (spec 3.3.2/13.1: never reveal another client's task)."""

    _MAX_TERMINAL = 500

    def __init__(self) -> None:
        self._tasks: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._watchers: dict[str, list[Future]] = {}
        self._listeners: dict[str, list[queue.Queue]] = {}  # task_id -> progress queues of live streams
        self._lock = threading.Lock()
        # Called with the task id after every terminal transition (outside the lock): whatever path
        # ends a task (reply, cancel, orphan sweep, refusal), its resume record goes (adapter.py).
        self.on_terminal: Optional[Callable[[str], None]] = None

    @staticmethod
    def _in_scope(rec: dict, agent_slug: str = "", tenant: str = "", owner: str = "") -> bool:
        return not ((agent_slug and rec.get("agent_slug", "") != agent_slug) or (tenant and rec.get("tenant", "") != tenant)
                    or rec.get("owner", "") != owner)

    def _scoped(self, task_id: str, agent_slug: str = "", tenant: str = "", owner: str = "") -> Optional[dict]:
        """Live record if visible in scope. Caller holds the lock."""
        rec = self._tasks.get(task_id)
        return rec if rec and self._in_scope(rec, agent_slug, tenant, owner) else None

    def _push_rec(self, task_id: str, config_id: str = "", agent_slug: str = "", tenant: str = "", owner: str = "") -> Optional[dict]:
        """Scoped record that has a push config (matching ``config_id`` if given). Caller holds the lock."""
        rec = self._scoped(task_id, agent_slug, tenant, owner)
        if rec and rec.get("push_url") and (not config_id or rec.get("push_config_id") == config_id):
            return rec
        return None

    @staticmethod
    def _push_config_view(rec: dict) -> dict:
        return {"configId": rec.get("push_config_id") or "", "taskId": rec["task_id"],
                "createdAt": rec.get("created_iso", ""), "pushNotificationConfig": {"url": rec.get("push_url") or ""}}

    def create(self, task_id: str, context_id: str, peer: str, agent_slug: str = "", tenant: str = "",
               input_id: str = "", owner: str = "") -> dict:
        """``input_id``: the owner admission a forwarded task was sent as (empty for local tasks)."""
        rec = {"task_id": task_id, "context_id": context_id, "peer": peer, "agent_slug": agent_slug or "", "tenant": tenant or "",
               "owner": owner or "",
               "input_id": input_id, "state": STATE_SUBMITTED, "reply": "", "created_at": time.time(), "created_iso": now_iso(), "push_url": "", "push_config_id": ""}
        with self._lock:
            self._tasks[task_id] = rec
        return dict(rec)

    def set_state(self, task_id: str, state: str) -> None:
        with self._lock:
            if (rec := self._tasks.get(task_id)) and rec["state"] not in TERMINAL_STATES:
                rec["state"] = state

    def set_progress(self, task_id: str, text: str) -> bool:
        """Make ``text`` the latest status message of a running task (state WORKING) and hand it to
        every live stream of the task; False when the task is terminal, unknown or already says it."""
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or rec["state"] in TERMINAL_STATES or not text or rec.get("progress") == text:
                return False
            rec.update(state=STATE_WORKING, progress=text)
            listeners = list(self._listeners.get(task_id, ()))
        for updates in listeners:
            updates.put(text)
        return True

    def listen(self, task_id: str) -> queue.Queue:
        """A queue of the task's progress texts from now on, primed with the latest one. The caller
        has checked visibility (``get``/``watch``) and calls ``unlisten`` when its stream ends."""
        updates: queue.Queue = queue.Queue()
        with self._lock:
            rec = self._tasks.get(task_id)
            if rec and rec["state"] not in TERMINAL_STATES:
                self._listeners.setdefault(task_id, []).append(updates)
                if rec.get("progress"):
                    updates.put(rec["progress"])
        return updates

    def unlisten(self, task_id: str, updates: queue.Queue) -> None:
        with self._lock:
            listeners = self._listeners.get(task_id) or []
            if updates in listeners:
                listeners.remove(updates)
            if not listeners:
                self._listeners.pop(task_id, None)

    def set_push_config(self, task_id: str, url: str, agent_slug: str = "", tenant: str = "", owner: str = "",
                        config_id: str = "") -> Optional[dict]:
        """Attach a push notification config; returns the stored config or None. ``config_id``: the id
        it already had (a task restored after a restart), else a new one."""
        with self._lock:
            if not (rec := self._scoped(task_id, agent_slug, tenant, owner)):
                return None
            rec["push_url"], rec["push_config_id"] = url, config_id or "cfg-" + uuid.uuid4().hex[:12]
            return self._push_config_view(rec)

    def get_push_config(self, task_id: str, config_id: str = "", agent_slug: str = "", tenant: str = "", owner: str = "") -> Optional[dict]:
        with self._lock:
            return self._push_config_view(rec) if (rec := self._push_rec(task_id, config_id, agent_slug, tenant, owner)) else None

    def list_push_configs(self, task_id: str, agent_slug: str = "", tenant: str = "", owner: str = "") -> list[dict]:  # ty: ignore[invalid-type-form]
        cfg = self.get_push_config(task_id, "", agent_slug, tenant, owner)
        return [cfg] if cfg else []

    def delete_push_config(self, task_id: str, config_id: str = "", agent_slug: str = "", tenant: str = "", owner: str = "") -> bool:
        with self._lock:
            rec = self._push_rec(task_id, config_id, agent_slug, tenant, owner)
            if rec:
                rec["push_url"] = rec["push_config_id"] = ""
            return rec is not None

    def pop_push_url(self, task_id: str) -> str:
        with self._lock:
            rec = self._tasks.get(task_id)
            if rec:
                url, rec["push_url"] = rec["push_url"], ""
            return url if rec else ""

    def peek(self, task_id: str) -> Optional[dict]:
        """A copy of the record of ``task_id`` in any scope: for the adapter's own bookkeeping, never a peer's request."""
        with self._lock:
            return dict(rec) if (rec := self._tasks.get(task_id)) else None

    def get(self, task_id: str, agent_slug: str = "", tenant: str = "", owner: str = "") -> Optional[dict]:
        with self._lock:
            return dict(rec) if (rec := self._scoped(task_id, agent_slug, tenant, owner)) else None

    def claim_outcome(self, task_id: str) -> tuple[bool, Optional[dict]]:
        """Make the caller the one recorder of the outcome of ``task_id`` -> (whether it is, the record
        when the outcome is already decided). (True, None): the task runs (or is unknown) and its outcome
        is the caller's: no other ``complete`` ends it before the caller's ``complete(..., claimed=True)``.
        (True, rec): another path (CancelTask) ended it first and nobody recorded that outcome yet: the
        caller records it. (False, rec): another caller records the outcome."""
        with self._lock:
            if (rec := self._tasks.get(task_id)) is None:
                return True, None
            if rec.get("recorder"):
                return False, dict(rec)
            rec["recorder"] = True
            return True, dict(rec) if rec["state"] in TERMINAL_STATES else None

    def complete(self, task_id: str, state: str, reply: str = "", files: Optional[builtins.list[dict]] = None,
                 claimed: bool = False) -> Optional[dict]:
        """Transition a task to a terminal state. Idempotent. ``files``: its result file Parts.
        None when the task is unknown, already terminal, or its outcome is claimed (``claim_outcome``)
        and this call is not the claimant's (``claimed``). The claimant's call to a state that is not
        terminal (input-required) ends the claim: the task can be cancelled, failed, or claimed again."""
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or rec["state"] in TERMINAL_STATES or (rec.get("recorder") and not claimed):
                return None
            rec.update(state=state, reply=reply, completed_at=time.time(), files=list(files or []))
            if state not in TERMINAL_STATES:
                rec.pop("recorder", None)
            watchers = self._watchers.pop(task_id, [])
            self._listeners.pop(task_id, None)
            self._trim_locked()
            out = dict(rec)
        for fut in watchers:
            if not fut.done():
                fut.set_result((state, reply))
        if self.on_terminal is not None:  # after the watchers: a failing hook must not leave a stream waiting
            try:
                self.on_terminal(task_id)
            except Exception:
                logger.exception("A2A: terminal hook of task %s failed", task_id)
        return out

    def release(self, task_id: str, result: tuple[str, str]) -> None:
        """End the live streams of a running task without making it terminal (the gateway stops and
        the task is resumed after the restart): its watchers resolve with ``result``."""
        with self._lock:
            watchers = self._watchers.pop(task_id, [])
            self._listeners.pop(task_id, None)
        for fut in watchers:
            if not fut.done():
                fut.set_result(result)

    def watch(self, task_id: str, agent_slug: str = "", tenant: str = "", owner: str = "") -> Optional[Future]:
        with self._lock:
            if not (rec := self._scoped(task_id, agent_slug, tenant, owner)):
                return None
            fut: Future = Future()
            if rec["state"] in _SETTLED_STATES:  # a stream opened after the question was asked gets it at once
                fut.set_result((rec["state"], rec.get("reply", "")))
            else:
                self._watchers.setdefault(task_id, []).append(fut)
            return fut

    def list(self, context_id: str = "", state: str = "", page_size: int = 50, offset: int = 0,
             agent_slug: str = "", tenant: str = "", with_total: bool = False, owner: str = ""):
        """Filtered task page (newest first) as ``(records, next_offset)``, or
        ``(records, next_offset, total)`` with ``with_total`` (v1.0 ListTasks totalSize)."""
        page_size = max(1, min(int(page_size or 50), 100))
        with self._lock:
            recs = [dict(r) for r in reversed(self._tasks.values())
                    if self._in_scope(r, agent_slug, tenant, owner)
                    and (not context_id or r["context_id"] == context_id) and (not state or r["state"] == state)]
        total = len(recs)
        page = recs[offset:offset + page_size]
        next_offset = offset + page_size if offset + page_size < total else 0
        return (page, next_offset, total) if with_total else (page, next_offset)

    def fail_orphans(self, timeout_seconds: float = 300, *, exclude: set[str] | None = None) -> list[str]:  # ty: ignore[invalid-type-form]
        """Fail the tasks no reply came for. One waiting for input has its reply, the question: it stays as
        it is, however long the peer takes to answer it (``_trim_locked`` bounds how many are kept)."""
        excluded = exclude or set()
        with self._lock:
            stale = [tid for tid, rec in self._tasks.items()
                     if tid not in excluded and rec["state"] not in _SETTLED_STATES
                     and time.time() - rec["created_at"] > timeout_seconds]
        return [tid for tid in stale if self.complete(tid, STATE_FAILED, "[task orphaned — no reply produced]")]

    def _trim_locked(self) -> None:
        terminal = [tid for tid, rec in self._tasks.items() if rec["state"] in _SETTLED_STATES]
        for tid in terminal[:max(0, len(terminal) - self._MAX_TERMINAL)]:
            self._tasks.pop(tid, None)

    @staticmethod
    def to_task(rec: dict, include_artifacts: bool = True) -> dict:
        """Render a stored record as an A2A v1.0 Task; a running task carries its latest progress."""
        text = rec.get("reply", "") or ("" if rec["state"] in TERMINAL_STATES else rec.get("progress", ""))
        task = build_task(rec["task_id"], rec["context_id"], rec["state"], text,
                          created_at=rec.get("created_iso", ""), files=rec.get("files"))
        if not include_artifacts:
            task.pop("artifacts", None)
        return task


def _file_stem(context_id: str) -> str:
    return "".join(c for c in context_id if c.isalnum() or c in "-_")


def _conv_path(context_id: str) -> Path:
    safe = _file_stem(context_id or "default") or "default"
    return get_hermes_home() / "a2a_conversations" / f"{safe}.jsonl"


def is_file_safe_context_id(context_id: str) -> bool:
    """True when ``context_id`` is already its own log file name (ASCII letters, digits, ``-``,
    ``_``). Any other id would share a log, and so an owner and a transcript, with another id."""
    return context_id.isascii() and _file_stem(context_id) == context_id


def _open_log(context_id: str):
    """The context's log opened for appending (binary) under an exclusive ``flock``, which closing
    releases. ``prune_conversations`` changes or removes a log under the same lock; a log it removed
    while this waited is opened again, so no line is appended to a removed file."""
    path = _conv_path(context_id)
    mkdir_under_hermes_home(path.parent)
    while True:
        fh = path.open("a+b")
        try:
            if fcntl is None:
                return fh
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            with contextlib.suppress(FileNotFoundError):
                if os.path.samestat(os.fstat(fh.fileno()), os.stat(path)):
                    return fh
        except BaseException:
            fh.close()
            raise
        fh.close()


def persist_message(context_id: str, role: str, text: str, task_id: str = "", input_id: str = "") -> None:
    """Append one message to the context's on-disk conversation log. Never raises."""
    try:
        entry = {"ts": time.time(), "role": role, "text": text, "task_id": task_id, **({"input_id": input_id} if input_id else {})}
        line = (json.dumps(entry, ensure_ascii=False) + "\n").encode("utf-8")
        with _open_log(context_id) as fh:
            fh.write(line)
    except Exception:
        pass


def _owner_line(owner: str, context_id: str) -> str:
    """The owner record as ``stamp_owner`` writes it: ``owner`` first, so the line's opening bytes
    tell it apart from a message line (which opens with ``ts``) even when it is cut off."""
    return json.dumps({"owner": owner, "context_id": context_id, "ts": time.time()}, ensure_ascii=False) + "\n"


# Opening of every owner line: what is left of an owner record before its owner value.
_OWNER_LINE_PREFIX = _owner_line("", "").split('""', 1)[0]


def stamp_owner(context_id: str, owner: str) -> None:
    """Record ``owner`` (``TaskStore`` owner key) as the context's owner in its log, synced to disk.
    Raises OSError when it cannot be written: admission must not proceed without it. The stamp
    carries the exact ``context_id`` because ``_conv_path`` folds some ids onto one file."""
    line = _owner_line(owner, context_id).encode("utf-8")
    with _open_log(context_id) as fh:
        # A log cut off mid-record would otherwise swallow the owner line into that record.
        if fh.seek(0, os.SEEK_END):
            fh.seek(-1, os.SEEK_END)
            if fh.read(1) != b"\n":
                line = b"\n" + line
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())


def context_owner(context_id: str) -> Optional[str]:
    """Owner key stamped on ``context_id`` (``stamp_owner``), or None when it has no stamp (new
    context, outbound-only log, or one written before stamping).
    Raises OSError / ValueError when an existing log cannot be read, or when its owner line names
    another context (a file system that folds case or Unicode maps both ids to one file), so callers
    can refuse. Lines are decoded one at a time and the scan stops at the first owner line (a new
    context's first line): bytes after it that do not decode do not matter, bytes before it that
    do not decode leave the owner unknown and raise."""
    try:
        fh = _conv_path(context_id).open("rb")
    except FileNotFoundError:
        return None
    with fh:
        _lock_shared(fh)  # a clean-up cutting the log mid-scan would hide an owner line further in
        found = _owner_record(fh, context_id)
    return found[0] if found is not None else None


def _lock_shared(fh: Any) -> None:
    """Hold a shared ``flock`` on the open log ``fh`` until it is closed: ``prune_conversations`` cuts
    and removes logs under the exclusive one, so a reader never sees a log half cut."""
    if fcntl is not None:
        fcntl.flock(fh.fileno(), fcntl.LOCK_SH)


def _owner_record(fh: Any, context_id: str) -> Optional[tuple[str, bytes]]:
    """``(owner, raw line)`` of the first owner record in the open log ``fh``, as ``context_owner``
    reads it (same None and same errors)."""
    for raw in fh:
        line = raw.decode("utf-8-sig")
        # An owner record is a line that parses as an object with a top-level "owner" key, or
        # one that opens like the writer's owner line but is cut off. Any other line, whatever
        # its text says, is a message. A recognised owner record that is cut off or whose owner
        # is not a string leaves the owner unknown, the same as one that does not decode.
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as exc:
            if line.startswith(_OWNER_LINE_PREFIX):
                raise ValueError(f"owner line in the log for {context_id!r} does not parse") from exc
            continue
        if not (isinstance(entry, dict) and "owner" in entry):
            continue
        if not isinstance(entry["owner"], str):
            raise ValueError(f"owner line in the log for {context_id!r} is not an owner record")
        if entry.get("context_id") != context_id:
            raise ValueError(f"conversation log for {context_id!r} belongs to {entry.get('context_id')!r}")
        return entry["owner"], raw
    return None


def prune_conversations(cutoff: float, keep: set[str]) -> tuple[int, int]:
    """Drop the messages of every conversation log last written before ``cutoff`` (its mtime) whose
    context is not in ``keep`` -> ``(logs removed, logs cut to their owner line)``. A log with an
    owner record keeps that line alone, so the context stays its owner's (another peer naming it is
    still refused); a log without one is removed. A log whose owner cannot be read is left as it is,
    and so is a symlinked folder or file. Never raises."""
    folder = get_hermes_home() / "a2a_conversations"
    kept = {_conv_path(context_id).name for context_id in keep}
    removed = reduced = 0
    try:
        paths = [] if folder.is_symlink() else [p for p in folder.iterdir() if p.suffix == ".jsonl" and p.name not in kept]
    except OSError:
        return 0, 0
    for path in paths:
        try:
            outcome = _prune_log(path, cutoff)
        except (OSError, ValueError):
            logger.debug("A2A: conversation log %s not pruned", path.name, exc_info=True)
            continue
        removed += outcome == "removed"
        reduced += outcome == "reduced"
    return removed, reduced


def _prune_log(path: Path, cutoff: float) -> str:
    """``prune_conversations`` for one log -> "removed", "reduced" or "" (left as it is). Holds the
    lock ``_open_log`` takes, so no message is appended between the read and the change."""
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_mtime >= cutoff:
        return ""
    with path.open("r+b") as fh:
        if fcntl is not None:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        st = os.fstat(fh.fileno())
        # Written, or removed by another clean-up, while this waited for the lock.
        if st.st_mtime >= cutoff or not os.path.samestat(st, path.lstat()):
            return ""
        found = _owner_record(fh, path.stem)
        if found is None:
            path.unlink()
            return "removed"
        line = found[1] if found[1].endswith(b"\n") else found[1] + b"\n"
        if st.st_size == len(line):
            return ""
        # In place, never a new file: a reader without the lock finds the owner line at every step.
        fh.seek(0)
        fh.write(line)
        fh.truncate()
        fh.flush()
        os.fsync(fh.fileno())
    return "reduced"


def logged_input(context_id: str, input_id: str) -> bool:
    """True when the context's durable log already holds the forwarded input ``input_id``."""
    # limit=0 slices out[-0:], i.e. every entry.
    return any(entry.get("input_id") == input_id for entry in load_conversation(context_id, limit=0))


def _log_entries(context_id: str) -> list[dict]:
    """Every entry of the context's log ([] when absent); raises when an existing log cannot be read."""
    try:
        fh = _conv_path(context_id).open("r", encoding="utf-8-sig")
    except FileNotFoundError:
        return []
    with fh:
        _lock_shared(fh)
        lines = fh.read().splitlines()
    out: list[dict] = []
    for line in lines:
        if line.strip():
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(entry, dict):
                out.append(entry)
    return out


def load_conversation(context_id: str, limit: int = 50) -> list[dict]:
    """Last *limit* messages for a context (empty list if none / unreadable); owner stamps are not messages."""
    try:
        return [e for e in _log_entries(context_id) if "role" in e][-limit:]
    except (OSError, ValueError):
        return []


def list_conversations() -> list[str]:
    """Context-ids that have persisted conversations."""
    return sorted(p.stem for p in (get_hermes_home() / "a2a_conversations").glob("*.jsonl"))
