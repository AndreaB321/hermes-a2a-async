"""Chained async A2A calls (A -> B -> C): an ``a2a_call`` made while serving an async inbound task.

B's turn serving A's async task may call C async when the task is still open, the result's injected
turn will be authorized by the gateway, and the chain is not too deep (``route``). The pending record
of that call names the inbound task (``inbound``) and its depth (``hop``). B's final reply is then
interim while the task has outstanding calls (``outstanding``): the task stays WORKING and the reply
of the turn the result injects completes it. A result counts as outstanding from its injection until
its turn ends (``result_turn_ended``). That turn is recognised exactly, never as "some other turn on
the context" (a process notice of the task's own background process is one too): under a session
authority its event carries the gateway's producer identity for this plugin and the task's session,
seen when its final reply is sent (``reply_of_result_turn``); without one, its ``on_processing_complete``
event carries this plugin's injection marker (``injected_turn``). One result turn runs at a time per
task, and a turn end never seen is dropped after ``follower.RESULT_TURN_TIMEOUT`` (not while the
gateway reports the session running a turn: ``session_busy``). A result turn that ends with no reply
fails a task that waits for nothing else (``fail_unanswered``). The follower injects a result only into
a task still open, not while its session runs a turn or another of its result turns is in flight, and
only while the gateway still authorizes that turn (``delivery_gate``, with the verdict
``authorize_delivery`` obtained before the follower's lock); calls of a task that ended are retired and
cancelled at their peers (``task_ended``), and so are those of every task a restart lost
(``retire_orphaned_outbound``)."""

from __future__ import annotations

import json
import logging
from typing import Any

from . import follower, protocol, security

logger = logging.getLogger(__name__)

HOP_KEY = "hermes.a2a.hop"  # Message metadata: async hops before the task carrying it (absent = 0)
MAX_HOP = 3  # an async call from a task at this hop or deeper runs blocking
_HOP_CAP = 16  # a peer-supplied hop is clamped into [0, _HOP_CAP]
WAITING_PREFIX = "waiting for peers: "
PLUGIN_PRODUCER = "plugin"  # gateway/run_plugin_injection.py _PLUGIN_PRODUCER: an injected turn's identity head
OPEN, BUSY, ENDED, DENIED = "open", "busy", "ended", "denied"

BLOCKING_HOPS = ("ran blocking: this task is already {hop} async A2A hops deep (limit {limit}); deeper calls "
                 "run blocking so a chain of agents cannot loop forever")
BLOCKING_UNAUTHORIZED = ("ran blocking: the result would arrive as a new turn in this session, and the gateway "
                         "would not authorize that turn for peer '{peer}'; add it to A2A_ALLOWED_USERS (or "
                         "A2A_ALLOW_ALL_USERS / GATEWAY_ALLOWED_USERS / pairing) to let it call peers async")
BLOCKING_NO_RUNNER = "ran blocking: the gateway runner that authorizes a later result turn is not reachable"
NO_REPLY_AFTER_RESULT = "[the agent did not produce a reply after its peer's result arrived]"
RESULT_UNAUTHORIZED = ("[a peer's result could not be delivered: the gateway no longer authorizes the turn that "
                       "would carry it for peer '{peer}' (authorization for injected turns was withdrawn: "
                       "A2A_ALLOWED_USERS / A2A_ALLOW_ALL_USERS / GATEWAY_ALLOWED_USERS / pairing)]")


def read_hop(params: dict) -> int:
    """The hop counter a peer put in the message metadata; missing or malformed counts as 0."""
    msg = params.get("message") if isinstance(params, dict) else None
    meta = msg.get("metadata") if isinstance(msg, dict) else None
    raw = meta.get(HOP_KEY) if isinstance(meta, dict) else None
    if raw is None or isinstance(raw, bool):
        return 0
    try:
        return min(max(int(raw), 0), _HOP_CAP)
    except (TypeError, ValueError, OverflowError):
        return 0


def hop_metadata(hop: Any) -> dict | None:
    """The metadata an outgoing message carries for a call made at ``hop`` (None: no chain)."""
    return {HOP_KEY: int(hop)} if hop else None


def adapter_of(fol: Any) -> Any:
    """The live A2A adapter whose follower is ``fol`` (the calling profile's), or None."""
    from .adapter import _live_adapters
    return next((a for a in list(_live_adapters) if a._follower is fol), None)


def route(fol: Any, blocking_note: str) -> tuple[dict, int, str]:
    """For a tool call in a session serving an inbound A2A task: (inbound, hop of the new call, "")
    when it may run async, else ({}, 0, why it runs blocking; ``blocking_note`` for a task that is
    not an open async one)."""
    from gateway.session_context import get_session_env
    context_id = get_session_env("HERMES_SESSION_CHAT_ID", "")
    adapter = adapter_of(fol)
    task_id = adapter.open_async_task(context_id) if adapter is not None and context_id else ""
    if not task_id:
        return {}, 0, blocking_note
    with adapter._pending_lock:
        hop, session_key = adapter._task_hops.get(task_id, 0), adapter._task_sessions.get(task_id, "")
    if hop >= MAX_HOP:
        return {}, 0, BLOCKING_HOPS.format(hop=hop, limit=MAX_HOP)
    peer = get_session_env("HERMES_SESSION_USER_ID", "")
    allowed = _result_turn_authorized(adapter, fol, context_id, peer, f"a2a chain pre-check task={task_id}")
    if allowed is None:
        return {}, 0, BLOCKING_NO_RUNNER
    if not allowed:
        return {}, 0, BLOCKING_UNAUTHORIZED.format(peer=security.safe_label(peer))
    return {"task_id": task_id, "context_id": context_id, "session_key": session_key, "peer": peer}, hop + 1, ""


def _result_turn_authorized(adapter: Any, fol: Any, context_id: str, peer: str, target: str) -> bool | None:
    """The gateway runner's verdict on a result turn in ``context_id`` from ``peer`` (None: no runner)."""
    check = getattr(getattr(adapter, "gateway_runner", None), "_plugin_injection_authorized", None)
    if not callable(check):
        return None
    source = adapter.build_source(chat_id=context_id, chat_name=f"a2a:{peer}", chat_type="dm", user_id=peer,
                                  user_name=peer)
    return check(source, plugin_id=getattr(fol.ctx, "plugin_id", ""), target=target) is True


def outstanding(adapter: Any, task_id: str) -> int:
    """Async calls of ``task_id`` whose result turn has not ended (never under ``_pending_lock``)."""
    fol = adapter._follower
    return fol.outstanding(task_id) if fol is not None else 0


def session_busy(adapter: Any, session_key: str) -> bool:
    """A turn runs or is queued in ``session_key``: the adapter's guards, or the gateway runner's
    running-turn slot, which also holds a turn the session authority runs outside those guards."""
    from .resume import _session_busy
    return _session_busy(adapter, session_key)


def _inbound_peer(adapter: Any, inbound: dict) -> str:
    """The peer whose task the call serves; a record written before it named one (``inbound.peer``)
    falls back to the peer of the task in the adapter's store ("" when that is gone too)."""
    if peer := inbound.get("peer"):
        return peer
    with adapter.tasks._lock:
        task = adapter.tasks._tasks.get(inbound.get("task_id", "")) or {}
    return task.get("peer", "")


def authorize_delivery(fol: Any, rec: dict) -> bool | None:
    """The gateway's verdict on the result turn of ``rec`` (a call made serving an inbound task), asked
    before the follower's lock is taken: it may read pairing state from disk. None: nobody to ask."""
    inbound, adapter = rec["inbound"], adapter_of(fol)
    if adapter is None:
        return None
    return _result_turn_authorized(adapter, fol, inbound.get("context_id", ""), _inbound_peer(adapter, inbound),
                                   f"a2a chain delivery task={inbound.get('task_id')}")


def delivery_gate(fol: Any, rec: dict, allowed: bool | None) -> str:
    """OPEN: inject the result of ``rec`` (a call made serving an inbound task); BUSY: retry later (that
    task's session runs or queues a turn, whose reply must still see the call outstanding; another of
    its result turns is in flight; no adapter or runner to ask, as while connecting; the gateway stop
    suspended the task, resume.py resumes it after the restart); ENDED: the task ended, retire it;
    DENIED: the gateway would refuse the result turn (``allowed``, from ``authorize_delivery``), retire
    it and fail the task. The session's turn is asked first: a result turn still running is never
    counted as one whose end was not seen."""
    inbound = rec["inbound"]
    adapter = adapter_of(fol)
    task_id, context_id = inbound.get("task_id"), inbound.get("context_id", "")
    if adapter is None:  # connect() has not registered it yet, or disconnect() unregistered it
        return BUSY
    if adapter.open_async_task(context_id) != task_id:
        return BUSY if adapter._suspended.get(context_id) == task_id else ENDED
    if session_busy(adapter, inbound.get("session_key", "")) or fol.in_flight(task_id):
        return BUSY
    return BUSY if allowed is None else OPEN if allowed else DENIED


def undeliverable(fol: Any, rec: dict, gate: str) -> None:
    """``rec`` is retired undelivered (``delivery_gate`` said ENDED or DENIED; its peer, still working,
    is sent CancelTask). DENIED also fails the inbound task, naming the cause."""
    inbound = rec["inbound"]
    task_id = inbound.get("task_id", "")
    if gate == ENDED:
        retire_unserved(fol, [rec], f"inbound task {task_id} ended before the result")
        return
    retire_unserved(fol, [rec], f"the result turn of inbound task {task_id} is no longer authorized")
    adapter = adapter_of(fol)
    peer = _inbound_peer(adapter, inbound) if adapter is not None else inbound.get("peer", "")
    text = RESULT_UNAUTHORIZED.format(peer=security.safe_label(peer))
    if adapter is not None and adapter._resolve_task(task_id, protocol.STATE_FAILED, text):
        logger.warning("A2A: async task %s failed: the gateway no longer authorizes result turns from %s",
                       task_id, security.safe_label(peer))
        security.audit("inbound", peer, task_id, "failed: the result turn is no longer authorized",
                       event="chain", state=protocol.STATE_FAILED, context_id=inbound.get("context_id", ""))


def result_turn_ended(adapter: Any, task_id: str) -> bool:
    """A result turn of async task ``task_id`` ended (``reply_of_result_turn``, ``injected_turn``): the
    one in flight, if any, has ended. True when one was in flight. Called before that turn's reply is
    weighed (``_complete_reply``)."""
    fol = adapter._follower
    return fol is not None and fol.end_in_flight(task_id)


def _is_result_turn(adapter: Any, task_id: str, plugin_id: Any, session_key: Any) -> bool:
    """A turn this plugin's follower injected (``plugin_id``) into the session of ``task_id``."""
    fol = adapter._follower
    with adapter._pending_lock:
        own_key = adapter._task_sessions.get(task_id, "")
    return (fol is not None and bool(task_id) and bool(own_key) and session_key == own_key
            and plugin_id == getattr(fol.ctx, "plugin_id", None))


def reply_of_result_turn(adapter: Any, event: Any) -> bool:
    """Session-authority lane: the final reply of ``event``'s turn is about to be sent. When the gateway
    admitted that turn for a result this plugin injected into the session of the async task waiting on
    the event's context, its id is the producer identity ``["plugin", plugin id, session key, nonce]``
    (``GatewayRunner._admit_plugin_injection``): that result turn ended. No ``on_processing_complete``
    follows such a turn, and its reply is sent anchored to nothing (an internal event). True when the
    turn was one; any other identity or id changes nothing."""
    identity = getattr(event, "message_id", None)
    try:
        parts = json.loads(identity) if isinstance(identity, str) and identity.startswith("[") else None
    except ValueError:
        return False
    if not (isinstance(parts, list) and len(parts) == 4 and all(isinstance(p, str) for p in parts)
            and parts[0] == PLUGIN_PRODUCER):
        return False
    task_id = adapter._awaiting_task_of(str(getattr(getattr(event, "source", None), "chat_id", "") or ""))
    if not _is_result_turn(adapter, task_id, parts[1], parts[2]):
        return False
    result_turn_ended(adapter, task_id)
    return True


def injected_turn(adapter: Any, event: Any, task_id: str) -> bool:
    """Lane without a session authority: ``event`` (whose turn ended) is the one this plugin injected
    into ``task_id``'s session (``hermes_plugin_injection``), not a process notice or any other turn."""
    meta = getattr(event, "metadata", None)
    meta = meta if isinstance(meta, dict) else {}
    return meta.get("hermes_plugin_injection") is True and _is_result_turn(
        adapter, task_id, meta.get("hermes_plugin_id"), meta.get("gateway_session_key"))


def fail_unanswered(adapter: Any, task_id: str) -> None:
    """A result turn of ``task_id`` ended with no reply (failed, cancelled, empty). A task waiting for
    nothing else (no call outstanding, no background process of its own) fails now; the settle rule
    would complete it with the interim reply. A stopping gateway leaves it to ``disconnect``."""
    from .adapter import _session_processes
    if adapter._gateway_draining() or outstanding(adapter, task_id):
        return
    with adapter._pending_lock:
        session_key = adapter._async_tasks.get(task_id, ("", "", 0.0))[1]
        baseline = adapter._bg_baseline.get(task_id, frozenset())
    if _session_processes(session_key, notifying=True) - baseline:
        return  # its own background process may still answer: the settle rule decides, as before
    if adapter._resolve_task(task_id, protocol.STATE_FAILED, NO_REPLY_AFTER_RESULT):
        logger.warning("A2A: async task %s failed: no reply after its peer's result", task_id)


def lapsed(adapter: Any, task_id: str) -> bool:
    """``task_id``'s last result turn was never seen to end (``follower.RESULT_TURN_TIMEOUT``)."""
    fol = adapter._follower
    return fol is not None and fol.lapsed(task_id)


def cancel_at_peers(recs: list[dict], why: str) -> None:
    """Best-effort CancelTask of calls no longer awaited (a failure is logged with its traceback)."""
    from . import tools
    for rec in recs:
        security.audit("outbound", rec.get("peer", ""), rec["task_id"], why, event="chain", state="canceled",
                       context_id=rec.get("context_id", ""))
        try:
            tools._task_rpc("CancelTask", {**rec, "pending": True})
        except Exception:
            logger.warning("A2A: CancelTask of chained call %s at %s failed", rec["task_id"], rec.get("rpc_url"),
                           exc_info=True)


def retire_unserved(fol: Any, recs: list[dict], why: str) -> None:
    """Retire ``recs`` (their inbound task ended): tombstones, nothing injected; peers still working
    on one are sent CancelTask."""
    if recs:
        logger.info("A2A: %d chained call(s) retired: %s", len(recs), why)
        cancel_at_peers(fol.retire_unserved(recs), why)


def task_ended(adapter: Any, task_id: str) -> None:
    """An async inbound task ended (completed, failed, cancelled): its outstanding calls are retired
    and nothing of it stays in flight."""
    fol = adapter._follower
    if fol is not None:
        fol.forget_task(task_id)
    if fol is not None and fol.running:
        retire_unserved(fol, fol.serving(task_id), f"inbound task {task_id} ended")


def retire_orphaned_outbound(adapter: Any) -> list[dict]:
    """At ``connect()``, after ``resume.restore`` and before the follower follows anything: the calls
    made serving inbound tasks that are not live in this process (a restart failed them, or they were
    not resumed) are retired, nothing injected, and cancelled at their peers (in a thread: connect runs
    on the event loop). The calls of a task resumed after the restart are kept: it waits on them again."""
    scope = adapter._scope_ctx.copy()
    cancel = scope.run(follower.retire_records, lambda task_id: not adapter.open_async_task(task_id=task_id))
    if cancel:
        logger.warning("A2A: %d chained call(s) of inbound tasks lost in a restart cancelled", len(cancel))
        from .adapter import _daemon_thread
        run = adapter._scope_ctx.copy().run
        _daemon_thread(lambda: run(cancel_at_peers, cancel, "inbound task lost in a restart"), "a2a-chain-retire")
    return cancel
