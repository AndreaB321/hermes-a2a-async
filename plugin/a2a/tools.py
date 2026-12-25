"""A2A client tools (``a2a`` toolset): a2a_discover/call/list/history/orchestrate talk to *other*
agents. Peers come from config.yaml ``a2a_agents: {name: {url, auth: {type: bearer, token}, timeout,
capabilities}}``. Stdlib urllib; wire format is A2A v1.0 ``SendMessage`` (v0.3 replies still parse)."""

from __future__ import annotations

import contextlib
import contextvars
import http.client
import json
import os
import logging
import queue
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

from gateway.platforms._shared import coerce_port as _coerce_int, get_scoped_secret as _get_scoped_secret

from . import chain, exchange, protocol, security
from hermes_cli.urllib_security import open_credentialed_url

logger = logging.getLogger(__name__)

_DEFAULT_TIMEOUT = 120
_ORCHESTRATE_MAX_WORKERS = 6  # max parallel peers for fan-out


def _load_config() -> dict:
    """Read-only view of config.yaml; peers are only read, never mutated (cache-safe)."""
    from hermes_cli.config import load_config_readonly
    return load_config_readonly() or {}


def _configured_peers() -> dict:
    return _load_config().get("a2a_agents") or {}


def _peer_from_entry(entry: dict, **extra: Any) -> dict:
    return {"url": entry.get("url", ""), "auth": entry.get("auth", {}) or {},
            "timeout": int(entry.get("timeout", _DEFAULT_TIMEOUT)), "tenant": entry.get("tenant", ""), **extra}


def _resolve_peer(agent: str) -> Optional[dict]:
    """Peer name -> {url, auth, timeout, capabilities, tenant}, or treat ``agent`` as a URL."""
    if agent.startswith(("http://", "https://")):
        return {"url": agent, "auth": {}, "timeout": _DEFAULT_TIMEOUT, "capabilities": []}
    entry = _configured_peers().get(agent)
    return _peer_from_entry(entry, capabilities=entry.get("capabilities", []) or [],
                            **{"async": entry.get("async") is True}) if entry else None


def _auth_header(auth: dict) -> dict:
    return {"Authorization": f"Bearer {auth['token']}"} if auth and auth.get("type") == "bearer" and auth.get("token") else {}


def _http_json(url: str, headers: dict, timeout: int, method: str, data: Optional[bytes] = None) -> dict:
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with open_credentialed_url(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _http_get_json(url: str, headers: dict, timeout: int) -> dict:
    return _http_json(url, headers, timeout, "GET")


def _http_post_json(url: str, body: dict, headers: dict, timeout: int) -> dict:
    hdrs = {"Content-Type": "application/json", "A2A-Version": protocol.PROTOCOL_VERSION, **headers}
    return _http_json(url, hdrs, timeout, "POST", json.dumps(body).encode("utf-8"))


def _fetch_card(base_url: str, headers: dict, timeout: int) -> dict:
    """GET the v1.0 agent-card.json; on 404 fall back to the v0.2 agent.json alias."""
    _http_origin(base_url)
    base = base_url.rstrip("/")
    try:
        return _http_get_json(base + "/.well-known/agent-card.json", headers, timeout)
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    return _http_get_json(base + "/.well-known/agent.json", headers, timeout)


class _CardCache:
    """The Agent Cards this module's calls used, per (base URL, auth header value): a fetched card for
    300 s, a failed fetch (None) for 30 s, so an unreachable peer does not cost a card timeout on every
    call; at most 64 entries, the oldest evicted. It only saves the GET: the caller still verifies the
    card's signature on every use. A plain module global, not ``process_state``: each profile's copy of
    this module has its own, and one a plugin reload drops costs a single fetch per peer (and is the way
    to make every card be read again)."""

    TTL_FETCHED, TTL_FAILED, MAX_ENTRIES = 300.0, 30.0, 64

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._entries: OrderedDict[tuple[str, str], tuple[float, Optional[dict]]] = OrderedDict()

    def get(self, key: tuple[str, str]) -> tuple[bool, Optional[dict]]:
        """(found and not expired, card or None for a failed fetch)."""
        with self._lock:
            expires, card = self._entries.get(key, (0.0, None))
            return expires > self.clock(), card

    def put(self, key: tuple[str, str], card: Optional[dict]) -> None:
        with self._lock:
            self._entries.pop(key, None)
            self._entries[key] = (self.clock() + (self.TTL_FETCHED if card is not None else self.TTL_FAILED), card)
            while len(self._entries) > self.MAX_ENTRIES:
                self._entries.popitem(last=False)

    def drop_fetched(self, key: tuple[str, str]) -> None:
        """Forget the fetched card of ``key``; a failed fetch stays (its peer is still unreachable)."""
        with self._lock:
            if self._entries.get(key, (0.0, None))[1] is not None:
                del self._entries[key]

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


_CARD_CACHE = _CardCache()


def _card_key(base_url: str, headers: dict) -> tuple[str, str]:
    return base_url.rstrip("/"), str(headers.get("Authorization") or "")


def _endpoint_gone(e: BaseException) -> bool:
    """Whether a failed POST says the RPC URL taken from the card may be stale: no connection to it, or
    HTTP 404 / 410 from it."""
    if isinstance(e, urllib.error.HTTPError):
        return e.code in (404, 410)
    return isinstance(e, (urllib.error.URLError, ConnectionError))


def _select_jsonrpc_interface(card: Optional[dict]) -> Optional[dict]:
    if isinstance(card, dict):
        for iface in card.get("supportedInterfaces", []) or []:
            if isinstance(iface, dict) and iface.get("protocolBinding") == "JSONRPC" and iface.get("url"):
                return iface
    return None


def _http_origin(url: str) -> tuple[str, str, int]:
    # urllib.parse silently strips some controls. Validate the original string first.
    if not isinstance(url, str) or not url.isprintable() or " " in url:
        raise ValueError("Invalid A2A peer URL")
    parsed = urlsplit(url)
    # A malformed port raises ValueError; an explicit port 0 is not a default.
    scheme, host, port = parsed.scheme.lower(), (parsed.hostname or "").lower().rstrip("."), parsed.port
    if (
        scheme not in ("http", "https") or not host or parsed.username is not None
        or parsed.password is not None or parsed.netloc.endswith(":")
    ):
        raise ValueError("Expected a valid HTTP(S) peer URL without userinfo")
    return scheme, host, port if port is not None else {"http": 80, "https": 443}[scheme]


def _rpc_endpoint(base_url: str, card: Optional[dict]) -> tuple[str, str]:
    """Resolve the RPC URL and tenant together: neither may come from a rejected interface."""
    origin = _http_origin(base_url)  # An invalid base has no safe fallback.
    iface = _select_jsonrpc_interface(card)
    candidate = (iface or card).get("url") if isinstance(card, dict) else None
    if candidate:
        with contextlib.suppress(ValueError):
            if _http_origin(candidate) == origin:
                # Retain the exact peer authority: even a trailing dot can change proxy routing.
                rpc = urlsplit(candidate)._replace(netloc=urlsplit(base_url).netloc, fragment="")
                return rpc.geturl(), str((iface or {}).get("tenant") or "")
        logger.warning("a2a: invalid or cross-origin card RPC URL; using base URL instead")
        return base_url, ""
    return base_url.rstrip("/"), ""


def _rpc_url(base_url: str, card: Optional[dict]) -> str:
    return _rpc_endpoint(base_url, card)[0]


def _post_send_message(agent_label: str, peer: dict, message: str, context_id: str,
                       configuration: Optional[dict] = None, files: Optional[list[exchange.Outbound]] = None,
                       metadata: Optional[dict] = None, outcome: bool = True) -> tuple[Any, str, str, str, str]:
    """POST one SendMessage -> (payload, context_id, rpc_url, rpc_id, tenant). Raises urllib errors /
    ValueError for the caller to format; handles redaction, audit, outbound persistence, metrics.
    ``files`` (from ``exchange.check_outbound``): staged into the shared exchange folder of the context and sent as
    ``file://`` Parts; only to a loopback endpoint and a context id that is one safe path component (D9).
    ``outcome=False``: a reply leaves the outcome line to the caller (``_audit_outcome``), which first
    decides whether the peer's task id can be followed; an error still writes it here."""
    ctx = context_id or protocol.new_context_id()
    if files and not protocol.is_file_safe_context_id(ctx):  # often copied from a peer's reply
        raise ValueError(f"Error: unsafe context id for file transfer: {ctx!r} (only ASCII letters, digits, "
                         f"'-' and '_'; omit context_id to start a new conversation); nothing was sent.")
    headers = _auth_header(peer.get("auth", {}) or {})
    timeout = int(peer.get("timeout", _DEFAULT_TIMEOUT))
    rpc_url, tenant = _peer_endpoint(agent_label, peer)
    if files and not exchange.is_loopback_url(rpc_url):  # the card may point the RPC elsewhere
        raise ValueError(f"Error: {exchange.REMOTE_REFUSED} (peer '{agent_label}' is served at {rpc_url}).")
    safe_message = security.redact_outbound(message)
    # v1.0: contextId lives inside the Message, not at the params top level.
    rpc_params: dict[str, Any] = {"message": protocol.text_message(protocol.ROLE_USER, safe_message, context_id=ctx)}
    if metadata:  # the chain hop of a call made serving an inbound task (chain.py)
        rpc_params["message"]["metadata"] = metadata
    rpc_body: dict[str, Any] = {"jsonrpc": "2.0", "id": protocol.new_task_id(), "method": "SendMessage", "params": rpc_params}
    staged: list[dict] = []
    if files:
        staged = exchange.stage_outbound(files, ctx, rpc_body["id"])
        rpc_params["message"]["parts"] += staged
        safe_message += "\n" + "\n".join(f"[file sent: {os.path.basename(f.path)}]" for f in files)
    if tenant:
        rpc_body["params"]["tenant"] = tenant
    if configuration:
        rpc_body["params"]["configuration"] = configuration
    mode = "async" if (configuration or {}).get("returnImmediately") else "blocking"
    security.audit("outbound", agent_label, rpc_body["id"], safe_message, message_id=rpc_params["message"].get("messageId"),
                   mode=mode, context_id=ctx, event="request", session=_calling_session())
    try:  # from here on every path writes exactly one outcome line
        protocol.persist_message(ctx, "user", safe_message, rpc_body["id"])
        protocol.metrics.outbound_total += 1
        resp = _http_post_json(rpc_url, rpc_body, headers, timeout)
        if "error" in resp:
            raise ValueError(f"Peer '{agent_label}' returned an error: {resp['error'].get('message', resp['error'])}")
        payload = protocol.unwrap_send_message_response(resp.get("result", {}))
    except BaseException as e:  # the send was refused or never arrived: the staged copies would only linger
        if _endpoint_gone(e):  # the next call reads the card again
            _CARD_CACHE.drop_fetched(_card_key(peer.get("url", ""), headers))
        _audit_outcome(agent_label, rpc_body["id"], mode, ctx, error=str(e))
        exchange.remove_staged(staged, ctx)
        raise
    if outcome:
        _audit_outcome(agent_label, rpc_body["id"], mode, ctx, payload=payload)
    status = payload.get("status") if isinstance(payload, dict) else None
    if staged and isinstance(status, dict) and status.get("state") == protocol.STATE_REJECTED:
        exchange.remove_staged(staged, ctx)  # busy context, anti-loop...: the peer took no file
    return payload, ctx, rpc_url, rpc_body["id"], tenant


def _calling_session() -> str:
    """The stored id of the chat this call is made from (the monitor opens it), "" when there is none."""
    from gateway.session_context import get_session_env
    return get_session_env("HERMES_SESSION_ID", "") or ""


def _audit_outcome(agent_label: str, rpc_id: str, mode: str, ctx: str, payload: Any = None, error: str = "",
                   refused: str = "") -> None:
    """The caller's outcome line of one SendMessage: the peer's task id and state, or the error (redacted
    like the request), or state ``refused`` with the reason this side refused the reply's task id. A
    payload or status of the wrong shape is state ``error``."""
    task = payload if isinstance(payload, dict) else {}
    status = task.get("status") or {}
    if error or not isinstance(payload, dict) or not isinstance(status, dict):
        state = "error"
    else:
        state = "refused" if refused else str(status.get("state") or "")
    security.audit("outbound", agent_label, "" if error else str(task.get("id") or ""),
                   security.redact_outbound(error) or refused, rpc_id=rpc_id, state=state, mode=mode, context_id=ctx,
                   event="outcome")


UNUSABLE_TASK_ID = "peer returned an unusable task id"
UNREADABLE_STATUS = "peer returned a task status that is not an object"
RECORD_NOT_WRITTEN = "the pending record of the task could not be written"


def _usable_task_id(task_id: str) -> bool:
    """A peer's task id this side can keep and follow: at most 200 characters, no control character or
    lone surrogate (it names a record and is shown to the model)."""
    return len(task_id) <= 200 and not any(
        ord(c) < 32 or 127 <= ord(c) < 160 or "\ud800" <= c <= "\udfff" for c in task_id)


def _reply_task(payload: Any) -> tuple[str, str, bool]:
    """(task id, normalized state, readable) of a SendMessage reply. Not readable: a dict whose
    ``status`` is not an object, the malformed Task the follower's ``_poll`` refuses too."""
    from . import follower as _follower
    if not isinstance(payload, dict):
        return "", "", True
    status = payload.get("status") or {}
    task_id = str(payload.get("id") or "")
    if not isinstance(status, dict):
        return task_id, "", False
    return task_id, _follower._norm_state(status.get("state")), True


def _outcome_verdict(text: str) -> dict[str, str]:
    """The ``_audit_outcome`` arguments of a reply whose task id was refused with ``text`` (else none)."""
    from . import follower as _follower
    if text == UNUSABLE_TASK_ID:
        return {"error": text}
    return {"refused": text} if text in (_follower.REUSED_TASK_ID, UNREADABLE_STATUS, RECORD_NOT_WRITTEN) else {}


def _peer_endpoint(agent_label: str, peer: dict) -> tuple[str, str]:
    """(rpc_url, tenant) of a peer from its Agent Card, fetched best-effort (the base URL when it is
    unreachable) and kept in ``_CARD_CACHE``. Raises ValueError when the card fails a required
    signature check, which runs on every call, on a kept card too."""
    base_url = peer.get("url", "")
    headers = _auth_header(peer.get("auth", {}) or {})
    key = _card_key(base_url, headers)
    found, card = _CARD_CACHE.get(key)
    if not found:
        try:
            fetched = _fetch_card(base_url, headers, min(int(peer.get("timeout", _DEFAULT_TIMEOUT)), 30))
        except (OSError, ValueError, TypeError, AttributeError, http.client.HTTPException):
            fetched = None
        card = fetched if isinstance(fetched, dict) else None
        _CARD_CACHE.put(key, card)
    # A required signature must also block calls when fetching the Agent Card fails:
    # the configured base URL is not an authenticated fallback.
    trusted, reason = security.verify_peer_card(card)
    if not trusted:
        raise ValueError(f"Peer '{agent_label}' Agent Card rejected: {reason}")
    rpc_url, card_tenant = _rpc_endpoint(base_url, card)
    return rpc_url, card_tenant or str(peer.get("tenant") or "")


def _send_task(agent_label: str, peer: dict, message: str, context_id: str,
               files: Optional[list[exchange.Outbound]] = None) -> tuple[str, str, str]:
    """One blocking SendMessage to a peer -> (reply_text, context_id, state)."""
    payload, ctx, _rpc, rpc_id, _tenant = _post_send_message(agent_label, peer, message, context_id, files=files)
    return _record_reply(payload, ctx, rpc_id)


def _record_reply(payload: Any, ctx: str, rpc_id: str) -> tuple[str, str, str]:
    """Persist a peer's reply payload -> (reply_text, context_id, state)."""
    reply = _reply_text_from_result(payload)
    reply_ctx, state = ctx, ""
    if isinstance(payload, dict):
        reply_ctx = payload.get("contextId", ctx)
        state = (payload.get("status") or {}).get("state", "")
        reply = _with_result_files(reply, payload, str(reply_ctx or ""))
    protocol.persist_message(reply_ctx, "agent", reply, rpc_id)
    protocol.metrics.inbound_total += 1
    return reply, reply_ctx, state


def _with_result_files(text: str, task: Any, context_id: str) -> str:
    """``text`` plus the peer's result files, verified and copied into this profile's
    ``a2a_files/<context_id>/`` (one ``[file received: <path>]`` or refusal line each)."""
    lines = exchange.import_results(task, context_id) if protocol.is_file_safe_context_id(context_id) else ""
    return "\n\n".join(filter(None, [text, lines]))


def _reply_text_from_result(result: Any) -> str:
    result = protocol.unwrap_send_message_response(result)
    if not isinstance(result, dict):
        return str(result)
    # Artifacts first (final output), then status message (interim/clarify), else bare Message.
    for artifact in result.get("artifacts", []) or []:
        txt = protocol.extract_text(artifact)
        if txt:
            return txt
    return protocol.extract_text((result.get("status", {}) or {}).get("message") or result)


_AUTH_ERR = "Error: peer '{agent}' rejected auth (HTTP {code}). Check the configured token."
_HTTP_CALL_ERRORS = {401: _AUTH_ERR, 403: _AUTH_ERR, 429: "Error: peer '{agent}' rate limited us (HTTP 429). Retry later."}

def a2a_discover(args: dict, **_: Any) -> str:
    """Fetch and summarize the Agent Card at ``url``; always a fresh fetch, which also replaces the card
    kept for calls to ``url`` without auth."""
    url = str(args.get("url") or "").strip()
    if not url:
        return "Error: 'url' is required (e.g. http://localhost:9999)."
    try:
        card = _fetch_card(url, {}, _DEFAULT_TIMEOUT)
    except urllib.error.HTTPError as e:
        _CARD_CACHE.put(_card_key(url, {}), None)
        return f"Error: discovery failed — HTTP {e.code} from {url}."
    except Exception as e:
        _CARD_CACHE.put(_card_key(url, {}), None)
        return f"Error: could not reach {url} — {e}."
    _CARD_CACHE.put(_card_key(url, {}), card if isinstance(card, dict) else None)
    trusted, reason = security.verify_peer_card(card)
    if not trusted:
        return f"Error: refusing the Agent Card at {url} — {reason}. Its endpoints and skills are not shown."
    caps = card.get("capabilities", {}) or {}
    skills = card.get("skills", []) or []
    auth = "yes" if card.get("security") else "no"
    proto = ", ".join(
        f"{i.get('protocolBinding', '?')} v{i.get('protocolVersion', '?')}"
        for i in (card.get("supportedInterfaces", []) or []) if isinstance(i, dict)
    ) or f"v{card.get('protocolVersion', '?')} (pre-1.0 card)"
    lines = [f"Agent: {card.get('name', '?')}", f"Description: {card.get('description', '')}", f"URL: {_rpc_url(url, card)}",
             f"Protocol: {proto}",
             f"Streaming: {bool(caps.get('streaming'))}  Push: {bool(caps.get('pushNotifications'))}  Auth required: {auth}",
             f"Skills ({len(skills)}):"]
    lines.extend(f"  - {s.get('name', s.get('id', '?'))}: {s.get('description', '')}" for s in skills[:20])
    return "\n".join(lines)


def a2a_call(args: dict, **_: Any) -> str:
    """Send a task to a peer (configured name or direct URL); ``context_id`` continues a prior exchange."""
    # Accept common aliases models reach for (observed live: 'agent_name').
    agent = str(args.get("agent") or args.get("agent_name") or args.get("name") or "").strip()
    message = str(args.get("message") or args.get("text") or args.get("task") or "").strip()
    context_id = str(args.get("context_id") or args.get("contextId") or "").strip()
    if not agent or not message:
        return "Error: both 'agent' and 'message' are required."
    peer = _resolve_peer(agent)
    if not peer or not peer.get("url"):
        return f"Error: unknown agent '{agent}'. Configure it under 'a2a_agents' in config.yaml or pass a full http(s):// URL."
    files = None
    if args.get("files"):
        if not exchange.is_loopback_url(peer["url"]):
            return f"Error: {exchange.REMOTE_REFUSED} (peer '{agent}' is at {peer['url']}); nothing was sent."
        try:
            files = exchange.check_outbound(args["files"])
        except exchange.ProtectedFile as e:
            for real, category in e.files:
                security.audit("outbound", agent, "", f"file refused ({category}): {real}",
                               event="refused", state="refused")
            return f"Error: {e}; nothing was sent."
        except ValueError as e:
            return f"Error: {e}; nothing was sent."
    wait = _as_bool(args.get("wait"))
    if not (peer.get("async") if wait is None else not wait):
        return _call_blocking(agent, peer, message, context_id, files=files)
    fol, caller, note = _async_route(1, chained=True)
    if note:
        return _call_blocking(agent, peer, message, context_id, note=note, files=files)
    try:
        sent = _post_send_message(agent, peer, message, context_id, configuration={"returnImmediately": True},
                                  files=files, metadata=chain.hop_metadata(caller.get("hop")), outcome=False)
    except Exception as e:  # tool boundary: the model gets the error text
        logger.debug("A2A: call to %s failed", agent, exc_info=True)
        return _call_error(agent, e)
    payload, ctx, _rpc_url, rpc_id, _tenant = sent
    verdict = ""
    try:  # exactly one outcome line: the reply's, or this side's refusal of its task id
        out, verdict = _follow_reply(fol, caller, agent, peer, sent)
    finally:
        _audit_outcome(agent, rpc_id, "async", ctx, payload=payload, **_outcome_verdict(verdict))
    return out


# Ends the reply to an accepted async call. Without it a caller fills the wait with a provisional answer, which
# the result then repeats or contradicts.
_AWAIT_RESULT = (
    "Do not poll or call again for it. You do not have the answer yet: finish any work that does not depend on it, "
    "then end the turn with one short line saying whom you asked and that you will answer when the result arrives. "
    "Do not give a provisional answer, a guess, a hypothesis or a summary of the request, also if the user asks about "
    "it before the result arrives. Add only what the user must act on now.")


def _follow_reply(fol: Any, caller: dict, agent: str, peer: dict, sent: tuple) -> tuple[str, str]:
    """(tool text, refusal) of an async call's reply: the answer given at once, or its task followed;
    the refusal (``UNUSABLE_TASK_ID``, ``REUSED_TASK_ID``, ``UNREADABLE_STATUS``, ``RECORD_NOT_WRITTEN``)
    when its task cannot be followed. A task the peer took on but this side cannot follow (its state
    unreadable, its record not written) is sent CancelTask off the tool's path."""
    from . import follower as _follower
    payload, ctx, rpc_url, rpc_id, tenant = sent
    task_id, state, readable = _reply_task(payload)
    if readable and (not task_id or not state or _follower.is_client_terminal(state)):  # answered at once
        return _format_reply(agent, *_record_reply(payload, ctx, rpc_id),
                             note=_BLOCKING_TERMINAL if task_id else ""), ""
    if not _usable_task_id(task_id):  # no record, no CancelTask: this side cannot name the task safely
        return (f"Error: peer '{agent}' returned an unusable task id (over 200 characters, or control "
                f"characters); its result cannot be followed, so none will arrive."), UNUSABLE_TASK_ID
    if not readable and not task_id:
        return (f"Error: peer '{agent}' returned a reply whose task status is not an object and that names no "
                f"task; it cannot be followed, so no result will arrive."), UNREADABLE_STATUS
    reply_ctx = str(payload.get("contextId") or ctx)
    shown_task = security.safe_label(task_id)  # the peer chose both ids; the record keeps them raw
    rec = _follower.new_record(peer=agent, rpc_url=rpc_url, task_id=task_id, context_id=reply_ctx,
                               tenant=tenant, caller=caller, state=state, peer_url=str(peer.get("url") or ""))
    if not readable:
        fol.cancel_members([rec])
        return _not_followable(agent, shown_task, "its task status is not an object"), UNREADABLE_STATUS
    try:
        added = fol.add(rec)
    except (OSError, ValueError) as e:
        logger.warning("A2A: could not write the pending record of task %s from %s", shown_task, agent, exc_info=True)
        fol.cancel_members([rec])
        return _not_followable(agent, shown_task, f"its pending record could not be written ({e})"), RECORD_NOT_WRITTEN
    if not added:  # still pending for an older call, whose record would absorb this one
        return (f"Error: peer '{agent}' returned task id {shown_task}, which is still pending for an earlier "
                f"call; this call's result cannot be followed, so none will arrive. The earlier call is "
                f"unaffected."), _follower.REUSED_TASK_ID
    return (f"[{agent} · context {security.safe_label(reply_ctx)} · {_follower.short_state(state)}]\n"
            f"Task {shown_task} accepted; the peer is working on it asynchronously. Its result will arrive later "
            f"as a new message starting with '[A2A result] peer={agent} task={shown_task}'. {_AWAIT_RESULT}"), ""


def _not_followable(agent: str, shown_task: str, why: str) -> str:
    return (f"Error: peer '{agent}' took on task {shown_task}, but {why}, so the call was not accepted in a "
            f"followable way. The peer was asked to cancel the task (CancelTask); no result will arrive.")


def _async_route(adding: int, chained: bool = False) -> tuple[Any, dict, str]:
    """(follower, caller, "") when ``adding`` new async tasks can be followed and their results
    delivered to this session; else (None, {}, the note saying why the call runs blocking).
    ``chained``: a session serving an inbound A2A task may call async (chain.py); its caller then
    carries ``inbound`` and ``hop``. A fan-out there runs blocking."""
    from . import follower as _follower
    if (fol := _follower.current_follower()) is None:
        return None, {}, _BLOCKING_NO_FOLLOWER
    if not fol.injection_allowed():
        return None, {}, _BLOCKING_NO_INJECTION.format(plugin_id=getattr(fol.ctx, "plugin_id", "platforms/a2a"))
    from gateway.session_context import async_delivery_supported, get_session_env
    inbound, hop = {}, 0
    if get_session_env("HERMES_SESSION_PLATFORM", "") == "a2a":
        # Serving a blocking inbound A2A task, this turn's reply completes that task; a later result
        # would land in a session with no open task and be dropped.
        inbound, hop, note = chain.route(fol, _BLOCKING_NO_WAKE) if chained else ({}, 0, _BLOCKING_NO_WAKE)
        if note:
            return None, {}, note
    if not async_delivery_supported():
        return None, {}, _BLOCKING_NO_WAKE
    if fol.at_capacity(adding):
        return None, {}, _BLOCKING_AT_CAPACITY.format(limit=_follower.MAX_PENDING)
    if (caller := _follower.capture_caller()) is None:
        return None, {}, _BLOCKING_NO_SESSION
    return fol, ({**caller, "inbound": inbound, "hop": hop} if inbound else caller), ""


_BLOCKING_NO_FOLLOWER = ("ran blocking: no A2A result follower runs for this profile in this process "
                         "(the A2A platform must be connected in this gateway)")
_BLOCKING_NO_INJECTION = ("ran blocking: async results need plugins.entries.{plugin_id}.allow_gateway_injection: "
                          "true in config.yaml")
_BLOCKING_NO_SESSION = "ran blocking: no caller session to deliver a later result to"
_BLOCKING_NO_WAKE = ("ran blocking: this session cannot be woken later to receive the result (it serves an "
                     "inbound A2A task, or its channel has no async delivery)")
_BLOCKING_AT_CAPACITY = ("ran blocking: the limit of {limit} pending async tasks for this profile is reached; "
                         "calls run async again once some of those results have arrived")
_BLOCKING_TERMINAL = "the peer finished at once, so no async result will follow"


def _as_bool(value: Any) -> Optional[bool]:
    """Tool argument as a bool; models sometimes send "true"/"false". None = not given / unclear."""
    if isinstance(value, bool):
        return value
    text = str(value or "").strip().lower()
    return True if text in ("true", "1", "yes") else False if text in ("false", "0", "no") else None


def _call_error(agent: str, e: Exception) -> str:
    if isinstance(e, urllib.error.HTTPError):
        return _HTTP_CALL_ERRORS.get(e.code, "Error: call to '{agent}' failed — HTTP {code}.").format(agent=agent, code=e.code)
    if isinstance(e, ValueError):
        return str(e)
    return f"Error: call to '{agent}' failed — {e}."


def _call_blocking(agent: str, peer: dict, message: str, context_id: str, note: str = "",
                   files: Optional[list[exchange.Outbound]] = None) -> str:
    try:
        reply, reply_ctx, state = _send_task(agent, peer, message, context_id, files=files)
    except Exception as e:  # tool boundary: the model gets the error text
        logger.debug("A2A: call to %s failed", agent, exc_info=True)
        return _call_error(agent, e)
    return _format_reply(agent, reply, reply_ctx, state, note=note)


def _format_reply(agent: str, reply: str, reply_ctx: str, state: str, note: str = "") -> str:
    from . import follower as _follower
    state, shown_ctx = _follower._norm_state(state), security.safe_label(reply_ctx)  # both chosen by the peer
    header = f"[{agent} · context {shown_ctx}" + (f" · {_follower.short_state(state)}" if state else "") + "]"
    body = reply or "(no text reply)"
    if state == protocol.STATE_INPUT_REQUIRED:
        body += f"\n\n(The peer needs more input — answer by calling a2a_call again with context_id '{shown_ctx}'.)"
    return f"{header}\n{body}" + (f"\n\n(Async call {note}.)" if note else "")


def a2a_list(args: dict | None = None, **_: Any) -> str:
    """List configured A2A peers, persisted conversations, and metrics."""
    peers = _configured_peers()
    lines = []
    if peers:
        lines.append(f"Configured peers ({len(peers)}):")
        for name, entry in peers.items():
            caps = entry.get("capabilities", [])
            lines.append(f"  - {name}: {entry.get('url', '?')} (auth: {(entry.get('auth') or {}).get('type', 'none')})"
                         + (f" caps: {', '.join(caps)}" if caps else ""))
    else:
        lines.append("No peers configured. Add them under 'a2a_agents' in config.yaml.")
    if convos := protocol.list_conversations():
        lines.append("")
        lines.append(f"Persisted conversations ({len(convos)}) — recall with a2a_history:")
        lines.extend(f"  - {c}" for c in convos[:25])
    m = protocol.metrics.snapshot()
    lines.append("")
    lines.append(f"Metrics: {m['inbound_total']} in / {m['outbound_total']} out, {m['tasks_completed']} completed, "
                 f"{m['tasks_failed']} failed, {m['streams_started']} streams, {m['push_sent']} push sent, "
                 f"{m['anti_loop_triggers']} anti-loop, {m['rate_limit_triggers']} rate-limited, avg {m['avg_latency_ms']}ms")
    return "\n".join(lines)


def a2a_history(args: dict, **_: Any) -> str:
    """Recall a persisted A2A conversation (survives compaction/restarts)."""
    context_id = str(args.get("context_id") or args.get("contextId") or "").strip()
    if not context_id:
        return "Error: 'context_id' is required (see a2a_list for known conversations)."
    limit = max(1, min(_coerce_int(args.get("limit") or 50, 50), 200))
    messages = protocol.load_conversation(context_id, limit=limit)
    if not messages:
        return f"No persisted conversation for context '{context_id}'."
    lines = [f"Conversation {context_id} (last {len(messages)} messages):"]
    for m in messages:
        text = (m.get("text") or "").strip()
        lines.append(f"[{m.get('role', '?')}] {text[:1000] + ' …[truncated]' if len(text) > 1000 else text}")
    return "\n".join(lines)


def _task_args(args: dict) -> tuple[str, str]:
    """(task_id, agent) arguments of a task tool."""
    return (str(args.get("task_id") or args.get("taskId") or args.get("id") or "").strip(),
            str(args.get("agent") or args.get("agent_name") or "").strip())


def _task_records(task_id: str, agent: str) -> tuple[list[dict], list[dict]]:
    """(pending records, delivered tombstones) of ``task_id`` in this profile. Peers choose task ids,
    so several peers may share one; when ``agent`` is the peer of some of them, only that peer's count."""
    from . import follower as _follower
    pending, done = _follower.find_records(task_id), _follower.find_delivered(task_id)
    if agent and any(rec.get("peer") == agent for rec in pending + done):
        pending, done = ([rec for rec in recs if rec.get("peer") == agent] for recs in (pending, done))
    return pending, done


def _names_other_peer(agent: str, rec: dict) -> bool:
    """Whether ``agent`` (a configured peer name or URL) is a peer other than the record's."""
    if not agent or agent == rec.get("peer"):
        return False
    named, own = _resolve_peer(agent), _resolve_peer(str(rec.get("peer") or ""))
    return named is not None and (own is None or named.get("url") != own.get("url"))


def _pick(task_id: str, recs: list[dict], agent: str) -> tuple[Optional[dict], str]:
    """The one record of ``recs`` -> (record, ""); (None, error naming the peers) when several remain
    and ``agent`` does not choose among them; (None, "") when there is none or ``agent`` names another
    peer (the caller then resolves ``agent`` itself)."""
    if len(recs) == 1 and not _names_other_peer(agent, recs[0]):
        return recs[0], ""
    if recs and (not agent or any(rec.get("peer") == agent for rec in recs)):
        peers = ", ".join(sorted({f"'{rec.get('peer', '?')}'" for rec in recs}))
        return None, (f"Error: task '{task_id}' matches async calls to more than one peer ({peers}); pass "
                      f"'agent' with the name of the peer you mean.")
    return None, ""


def _task_target(args: dict) -> tuple[Optional[dict], str]:
    """(target, error) for a task tool: ``target`` is the pending record of ``task_id`` in this
    profile, else one built from ``agent`` (a configured peer name or URL); ``pending`` says which."""
    task_id, agent = _task_args(args)
    if not task_id:
        return None, "Error: 'task_id' is required."
    rec, error = _pick(task_id, _task_records(task_id, agent)[0], agent)
    if rec is not None or error:
        return ({**rec, "pending": True} if rec is not None else None), error
    if not agent:
        return None, (f"Error: task '{task_id}' is not one of this profile's pending async calls (see "
                      f"a2a_task_list); pass 'agent' (the peer it was sent to).")
    peer = _resolve_peer(agent)
    if not peer or not peer.get("url"):
        return None, f"Error: unknown agent '{agent}'. Configure it under 'a2a_agents' in config.yaml or pass a full http(s):// URL."
    try:
        rpc_url, tenant = _peer_endpoint(agent, peer)
    except ValueError as e:
        return None, str(e)
    return {"peer": agent, "rpc_url": rpc_url, "task_id": task_id, "tenant": tenant, "pending": False}, ""


def _task_rpc(method: str, target: dict, extra: Optional[dict] = None, max_timeout: int = 30) -> dict:
    """One task RPC (never SendMessage) -> the JSON-RPC response."""
    from . import follower as _follower
    headers, params = _follower.task_request(target)
    body = {"jsonrpc": "2.0", "id": protocol.new_task_id(), "method": method, "params": {**params, **(extra or {})}}
    timeout = int((_resolve_peer(target["peer"]) or {}).get("timeout", _DEFAULT_TIMEOUT))
    return _http_post_json(target["rpc_url"], body, headers, min(timeout, max_timeout))


def _task_header(target: dict, task: dict, state: str) -> str:
    ctx = security.safe_label(task.get("contextId") or target.get("context_id"))
    return f"[{target['peer']} · task {security.safe_label(target['task_id'])} · context {ctx} · {_short_state(state)}]"


def _short_state(state: str) -> str:
    from . import follower as _follower
    if state == _follower._LOST:  # the follower's own state of a result that cannot arrive
        return state
    return _follower.short_state(_follower._norm_state(state)) if state else "unknown"


def _peer_error(target: dict, message: Any) -> str:
    """A peer's error message as framed, filtered peer text (it chose every character of it)."""
    return security.frame_peer_reply(target["peer"], target["task_id"], str(message))


def a2a_task_get(args: dict, **_: Any) -> str:
    """GetTask on the peer: state, latest progress text, final text once terminal."""
    from . import follower as _follower
    task_id, agent = _task_args(args)
    pending, done = _task_records(task_id, agent) if task_id else ([], [])
    if not pending:
        rec, error = _pick(task_id, done, agent)
        if rec is not None or error:
            return _delivered_result(rec) if rec is not None else error
    target, error = _task_target(args)
    if target is None:
        return error
    if target.get("refused_since") and isinstance(target.get("result"), dict):
        return _refused_result(target)
    try:
        resp = _task_rpc("GetTask", target)
    except Exception as e:  # tool boundary: the model gets the error text
        logger.debug("A2A: GetTask on %s failed", target["peer"], exc_info=True)
        return _call_error(target["peer"], e)
    if "error" in resp:
        return f"Error: peer '{target['peer']}' answered GetTask with:\n{_peer_error(target, (resp['error'] or {}).get('message', resp['error']))}"
    task = resp.get("result")
    if not isinstance(task, dict):
        task = {}
    state = _follower._norm_state((task.get("status") or {}).get("state"))
    if target["pending"]:
        _follower.update_record(target, state=state)
    if _follower.is_client_terminal(state):
        tail = ("\n\n(The follower still delivers this result as an '[A2A result]' message"
                + (" (the combined result of its fan-out group)" if target.get("group") else "") + ".)"
                if target["pending"] else "")
        text = _reply_text_from_result(task)
        body = security.frame_peer_reply(target["peer"], target["task_id"], text) if text else "(no text)"
        return f"{_task_header(target, task, state)}\n{body}{tail}"
    progress = protocol.extract_text((task.get("status") or {}).get("message") or {})
    return f"{_task_header(target, task, state)}\n" + (
        "Latest progress:\n" + security.frame_peer_reply(target["peer"], target["task_id"], progress) if progress
        else "No progress message yet; the peer is still working.")


def _kept_result(rec: dict) -> str:
    """Header and body of the result kept in ``rec`` (a delivered task's tombstone, or a refused result):
    the same body an '[A2A result]' message carries."""
    from . import follower as _follower
    result = rec.get("result")
    if not isinstance(result, dict):
        result = {}
    rec = {**rec, "peer": rec.get("peer", "?"),
           "result": {**result, "state": str(result.get("state") or ""), "text": str(result.get("text") or "")}}
    return f"{_task_header(rec, {}, rec['result']['state'])}\n{_follower._result_body(rec)}"


def _refused_result(rec: dict) -> str:
    """a2a_task_get of a finished task whose result the gateway refused to inject (the chat was closed): the
    kept text, not another GetTask (the peer may have forgotten the task). The session it is for takes it
    here, and no '[A2A result]' message follows; for any other session, and for a delegated child (which
    has its parent's session key), it stays to be delivered."""
    from hermes_cli.plugin_session import in_delegated_child
    from . import follower as _follower
    caller, fol = _follower.capture_caller() or {}, _follower.current_follower()
    if caller.get("session_key") and caller["session_key"] == rec.get("session_key") and fol is not None \
            and not in_delegated_child() and (taken := fol.hand_over(rec)) is not None:
        return (f"{_kept_result(taken)}\n\n(This result could not be delivered while this chat was closed. This is "
                f"its delivery: no '[A2A result]' message follows.)")
    # Delivered between the read of the record and now.
    if (done := next((r for r in _follower.find_delivered(rec["task_id"]) if r.get("rpc_url") == rec.get("rpc_url")), None)):
        return _delivered_result(done)
    group = " (the combined result of its fan-out group)" if rec.get("group") else ""
    return (f"{_kept_result(rec)}\n\n(The gateway has refused to deliver this result so far, probably because its chat "
            f"is closed. The follower still delivers it as an '[A2A result]' message{group}.)")


def _delivered_result(rec: dict) -> str:
    """a2a_task_get of a task whose '[A2A result]' was already handed to the session: the kept text."""
    import time as _time
    when = _time.strftime("%Y-%m-%d %H:%M:%S", _time.localtime(float(rec.get("delivered_at") or 0)))
    return (f"{_kept_result(rec)}\n\n"
            f"(Delivered to this session as an '[A2A result]' message at {when}; this is the kept copy.)")


def a2a_task_cancel(args: dict, **_: Any) -> str:
    """CancelTask on the peer. A pending call cancelled this way gets no '[A2A result]' message."""
    target, error = _task_target(args)
    if target is None:
        return error
    from . import follower as _follower
    tid = target["task_id"]
    # Marked before the request, so the follower cannot inject the CANCELED result in between.
    if target["pending"]:
        _follower.update_record(target, caller_cancelled=True)
    resp: dict[str, Any]
    try:
        resp = _task_rpc("CancelTask", target)
    except Exception as e:  # tool boundary: the model gets the error text
        logger.debug("A2A: CancelTask on %s failed", target["peer"], exc_info=True)
        resp = {"error": {"message": _call_error(target["peer"], e)}}
    task = resp.get("result")
    if not isinstance(task, dict):
        task = {}
    state = _follower._norm_state((task.get("status") or {}).get("state"))
    if state != protocol.STATE_CANCELED:
        if target["pending"]:
            _follower.update_record(target, caller_cancelled=False)
        reason = (resp.get("error") or {}).get("message") if isinstance(resp.get("error"), dict) else ""
        head = f"Error: task {security.safe_label(tid)} was not cancelled:"
        return f"{head}\n{_peer_error(target, reason)}" if reason else f"{head} peer answered state {_short_state(state)}."
    if target["pending"] and (rec := _follower.update_record(target, state=state)) is not None \
            and isinstance(kept := rec.get("result"), dict) \
            and _follower._norm_state(kept.get("state")) == protocol.STATE_INPUT_REQUIRED:
        # The peer's question, kept but not delivered yet, was cancelled with its task.
        _follower.update_record(target, result={**kept, "state": state, "text": ""})
    tail = (" It counts as cancelled in the combined '[A2A result]' message of its fan-out group "
            f"{security.safe_label(_group_of(target))}." if _group_of(target)
            else " No '[A2A result]' message will follow for it." if target["pending"] else "")
    return f"{_task_header(target, task, state)}\nTask cancelled.{tail}"


def _group_of(rec: dict) -> str:
    """The fan-out group id of a pending record, "" when it is a single call."""
    group = rec.get("group")
    return str(group.get("id") or "") if isinstance(group, dict) else ""


_ASK_METHOD = "hermes/askTask"  # Hermes extension; a non-Hermes peer answers "method not found"
_ASK_WAIT = 75  # seconds: the peer answers or gives up within 60


def a2a_ask(args: dict, **_: Any) -> str:
    """Side question to a busy peer about its running task; the task keeps running untouched."""
    question = str(args.get("question") or "").strip()
    if not question:
        return "Error: 'question' is required."
    target, error = _task_target(args)
    if target is None:
        return error
    try:
        resp = _task_rpc(_ASK_METHOD, target, {"question": question}, max_timeout=_ASK_WAIT)
    except Exception as e:  # tool boundary: the model gets the error text
        logger.debug("A2A: %s on %s failed", _ASK_METHOD, target["peer"], exc_info=True)
        return _call_error(target["peer"], e)
    if "error" in resp:
        err = resp["error"] if isinstance(resp["error"], dict) else {"message": resp["error"]}
        if err.get("code") == protocol.ERR_METHOD_NOT_FOUND:
            return f"Error: peer '{target['peer']}' does not support side questions ({_ASK_METHOD} is a Hermes extension)."
        return f"Error: peer '{target['peer']}' could not answer:\n{_peer_error(target, err.get('message', err))}"
    answer = str((resp.get("result") or {}).get("answer") or "").strip() if isinstance(resp.get("result"), dict) else ""
    return (f"[{target['peer']} · task {security.safe_label(target['task_id'])} · side answer; the task keeps running]\n"
            + (security.frame_peer_reply(target["peer"], target["task_id"], answer) if answer else "(empty answer)"))


def a2a_task_list(args: dict | None = None, **_: Any) -> str:
    """This profile's pending async a2a_call tasks."""
    from . import follower as _follower
    import time as _time
    recs, done = _follower.list_records(), _follower.list_delivered()
    if not recs and not done:
        return "No pending async A2A tasks in this profile."
    now = _time.time()
    lines = [f"Pending async A2A tasks ({len(recs)}):"] if recs else ["No pending async A2A tasks in this profile."]
    for rec in recs:
        state = ((rec.get("result") or {}).get("state") if isinstance(rec.get("result"), dict) else "") or rec.get("state") or ""
        note = " (cancelled by you)" if rec.get("caller_cancelled") else \
            " (finished, not delivered yet: its chat was closed; a2a_task_get returns the result)" \
            if rec.get("refused_since") and isinstance(rec.get("result"), dict) else ""
        group = f" group={security.safe_label(_group_of(rec))}" if _group_of(rec) else ""
        lines.append(f"  - peer={rec.get('peer', '?')} task={security.safe_label(rec['task_id'])} "
                     f"context={security.safe_label(rec.get('context_id'))} age={int(max(0, now - float(rec.get('created_at') or now)))}s state={_short_state(state)}{group}{note}")
    if done:
        lines.append(f"Delivered in the last 24 h ({len(done)}; a2a_task_get returns the kept result):")
    for rec in done:
        state = (rec.get("result") or {}).get("state") if isinstance(rec.get("result"), dict) else ""
        group = f" group={security.safe_label(_group_of(rec))}" if _group_of(rec) else ""
        lines.append(f"  - peer={rec.get('peer', '?')} task={security.safe_label(rec['task_id'])} "
                     f"context={security.safe_label(rec.get('context_id'))} delivered {int(max(0, now - float(rec.get('delivered_at') or now)))}s ago "
                     f"state={_short_state(state or '')}{group}")
    return "\n".join(lines)


def _match_peers_by_capability(capability: str) -> list[tuple[str, dict]]:
    """Configured peers that advertise the capability ('*' matches all)."""
    return [(name, entry) for name, entry in _configured_peers().items()
            if capability in (entry.get("capabilities", []) or []) or capability == "*"]


class _FanoutGate:
    """The late-reply gate of one blocking fan-out: closed once the tool has its answer, after which a
    peer's reply is discarded instead of recorded and a queued call never starts. ``first`` (mode
    first): the worker recording the first success closes it, in the same step, so no other reply
    is recorded after that one; otherwise the tool closes it when it has every reply."""

    def __init__(self, first: bool = False) -> None:
        self.lock = threading.Lock()
        self.closed = False
        self.first = first


def _fanout_success(reply: str) -> bool:
    return not reply.startswith("Error:")


_FANOUT_GATE: contextvars.ContextVar[Optional[_FanoutGate]] = contextvars.ContextVar("a2a_fanout_gate", default=None)
LATE_REPLY = "Error: the reply arrived after the fan-out had answered; discarded."


def _call_peer_sync(agent_name: str, peer_entry: dict, message: str, context_id: str = "") -> tuple[str, str]:
    """Call a single peer synchronously -> (agent_name, reply_text). Under a closed fan-out gate (this
    context's) the reply is discarded: only the request and outcome audit lines remain, and a task the
    peer left open is sent CancelTask."""
    try:
        peer = _peer_from_entry(peer_entry, tenant=str(peer_entry.get("tenant") or ""))
        payload, ctx, rpc_url, rpc_id, tenant = _post_send_message(agent_name, peer, message, context_id)
        gate = _FANOUT_GATE.get()
        with gate.lock if gate else contextlib.nullcontext():
            if not (gate and gate.closed):
                reply = _record_reply(payload, ctx, rpc_id)[0] or "(no reply)"
                if gate and gate.first and _fanout_success(reply):
                    gate.closed = True  # this is the fan-out's answer: no reply is recorded after it
                return (agent_name, reply)
        _cancel_late_task(agent_name, payload, rpc_url, tenant)
        return (agent_name, LATE_REPLY)
    except Exception as e:
        return (agent_name, f"Error: {e}")


def _cancel_late_task(agent_name: str, payload: Any, rpc_url: str, tenant: str) -> None:
    """Best-effort CancelTask of the task of a discarded fan-out reply, when the peer left it open."""
    from . import follower as _follower
    task = payload if isinstance(payload, dict) else {}
    status = task.get("status")
    state = _follower._norm_state(status.get("state")) if isinstance(status, dict) else ""
    task_id = str(task.get("id") or "")
    if not state or state in protocol.TERMINAL_STATES or not _usable_task_id(task_id):
        return
    try:
        _task_rpc("CancelTask", {"peer": agent_name, "rpc_url": rpc_url, "task_id": task_id, "tenant": tenant,
                                 "pending": False})
    except (OSError, ValueError, http.client.HTTPException):
        logger.debug("A2A: CancelTask of discarded fan-out task %s at %s failed", task_id, rpc_url, exc_info=True)


def _gated_call(gate: _FanoutGate, *args: Any) -> tuple[str, str]:
    """``_call_peer_sync(*args)`` under ``gate``; run in the call's own copy of the caller's context."""
    _FANOUT_GATE.set(gate)
    return _call_peer_sync(*args)


def a2a_orchestrate(args: dict, **_: Any) -> str:
    """Fan-out a task to peers matching a capability. Modes: ``all``, ``first`` (first successful),
    ``best`` (longest successful — coarse; use ``all`` to judge yourself). Async (``wait`` false, or
    every matched peer configured ``async``) under the same rules as ``a2a_call``: the results arrive
    later as ONE combined '[A2A result]' message."""
    capability = str(args.get("capability") or "").strip()
    message = str(args.get("message") or args.get("task") or "").strip()
    mode = str(args.get("mode") or "all").strip().lower()
    mode = mode if mode in ("all", "first", "best") else "all"
    context_id = str(args.get("context_id") or "").strip()
    if not message:
        return "Error: 'message' is required."
    if not capability:
        return "Error: 'capability' is required (or use '*' for all peers)."
    if not (matches := _match_peers_by_capability(capability)):
        return f"Error: no configured peers advertise capability '{capability}'."
    wait = _as_bool(args.get("wait"))
    if not (all(entry.get("async") is True for _name, entry in matches) if wait is None else not wait):
        return _orchestrate_blocking(capability, message, mode, context_id, matches)
    fol, caller, note = _async_route(len(matches))
    if note:
        return _orchestrate_blocking(capability, message, mode, context_id, matches) + f"\n\n(Async fan-out {note}.)"
    return _orchestrate_async(fol, caller, {"id": f"g-{uuid.uuid4().hex[:16]}", "mode": mode, "capability": capability},
                              message, context_id, matches)


def _orchestrate_blocking(capability: str, message: str, mode: str, context_id: str,
                          matches: list[tuple[str, dict]]) -> str:
    """Mode first returns at the first success without waiting for the calls still running: their
    replies are discarded (``_call_peer_sync``) and each thread ends when its HTTP call does."""
    results: list[tuple[str, str]] = []
    gate = _FanoutGate(first=mode == "first")
    calls: queue.SimpleQueue = queue.SimpleQueue()
    done: queue.SimpleQueue = queue.SimpleQueue()
    for name, entry in matches:  # each call keeps this call's profile and session scope
        calls.put((name, contextvars.copy_context(), entry))

    def work() -> None:
        while True:
            with gate.lock:  # a closed gate: the calls not yet started never start
                if gate.closed:
                    return
                try:
                    name, scope, entry = calls.get_nowait()
                except queue.Empty:
                    return
            try:
                done.put(scope.run(_gated_call, gate, name, entry, message, context_id))
            except Exception as e:  # tool boundary: the model gets the error text
                logger.debug("A2A: fan-out call to %s failed", name, exc_info=True)
                done.put((name, f"Error: {e}"))

    try:
        for i in range(min(len(matches), _ORCHESTRATE_MAX_WORKERS)):  # daemon: never held up at exit
            # health: allow HX012 -- each call runs in its own copy of the calling turn's context (``scope.run`` in work)
            threading.Thread(target=work, name=f"a2a-fanout-{i}", daemon=True).start()
        for _ in matches:
            results.append(done.get())
            if mode == "first" and _fanout_success(results[-1][1]):
                break
    finally:
        with gate.lock:  # a reply recording now finishes first; none is recorded after this
            gate.closed = True
    results.sort(key=lambda r: r[0])  # deterministic output
    successes = [(name, reply) for name, reply in results if _fanout_success(reply)]
    if mode in ("best", "first"):
        if not successes:
            return "\n".join(["All peers failed:"] + [f"  {name}: {reply}" for name, reply in results])
        name, reply = max(successes, key=lambda r: len(r[1])) if mode == "best" else successes[0]
        return f"[{mode}: {name}]\n{reply}"
    return "\n".join([f"Orchestrated '{capability}' to {len(matches)} peer(s):"]
                     + [line for name, reply in results for line in (f"\n--- {name} ---", reply)])


def _send_async(name: str, entry: dict, message: str, context_id: str) -> tuple[str, Any]:
    """One returnImmediately SendMessage of a fan-out -> (name, the _post_send_message tuple or an
    error text)."""
    try:
        peer = _peer_from_entry(entry, tenant=str(entry.get("tenant") or ""))
        return name, _post_send_message(name, peer, message, context_id, configuration={"returnImmediately": True},
                                        outcome=False)  # written by _orchestrate_async
    except Exception as e:  # one refusing peer must not abort the others
        logger.debug("A2A: fan-out send to %s failed", name, exc_info=True)
        return name, _call_error(name, e)


def _orchestrate_async(fol: Any, caller: dict, group: dict, message: str, context_id: str,
                       matches: list[tuple[str, dict]]) -> str:
    """Send to every matched peer at once; the pending members go to the follower as one group whose
    combined result is injected later. A peer that errs or answers at once is an inline member. When
    the inline members already complete the group (mode first: one answered successfully), the
    combined result is returned now and the members still working are cancelled (not one whose task id
    is still pending for an earlier call: that task is the earlier call's)."""
    with ThreadPoolExecutor(max_workers=min(len(matches), _ORCHESTRATE_MAX_WORKERS)) as pool:
        futures = [pool.submit(contextvars.copy_context().run, _send_async, name, entry, message, context_id)
                   for name, entry in matches]  # each send keeps this call's profile and session scope
        sent = sorted((f.result() for f in futures), key=lambda r: r[0])
    try:
        return _start_fanout(fol, caller, group, matches, sent)
    finally:  # exactly one outcome line per peer that replied: its reply's, or this side's refusal
        texts = {m["peer"]: (m.get("result") or {}).get("text") for m in group.get("members") or []}
        for name, out in sent:
            if not isinstance(out, str):
                payload, ctx, _rpc_url, rpc_id, _tenant = out
                _audit_outcome(name, rpc_id, "async", ctx, payload=payload, **_outcome_verdict(texts.get(name) or ""))


def _start_fanout(fol: Any, caller: dict, group: dict, matches: list[tuple[str, dict]],
                  sent: list[tuple[str, Any]]) -> str:
    """The pending members of a fan-out's sends go to the follower as one group (see _orchestrate_async)."""
    from . import follower as _follower
    group["members"], records, lines, unreadable = _fanout_members(sent, matches, caller)
    fol.cancel_members(unreadable)
    if _follower.group_outcome(group["mode"], _inline_view(group))[0]:
        with fol._lock:  # a member whose task id is still pending belongs to an older call: never cancelled
            cancel = fol.drop_reused(group, records)
        return _fanout_inline(fol, group, cancel)
    for rec in records:
        rec["group"] = group
    try:
        fol.add_group(records)  # refuses a member whose task id is still pending (group["members"])
    except (OSError, ValueError) as e:
        logger.warning("A2A: could not write the pending records of fan-out group %s", group["id"], exc_info=True)
        kept = {m["peer"] for m in group["members"] if m.get("task_id")}
        fol.cancel_members([rec for rec in records if rec["peer"] in kept])
        return "\n".join([f"Error: fan-out '{group['capability']}' was not started: its pending records could not "
                          f"be written ({e}). Every peer that accepted the task was sent CancelTask; no result will "
                          f"arrive.", *_fanout_lines(group, lines)])
    if not any(m.get("task_id") for m in group["members"]):
        return _fanout_inline(fol, group, [])
    gid = security.safe_label(group["id"])
    return "\n".join([f"Fan-out '{group['capability']}' (mode {group['mode']}) sent asynchronously to "
                      f"{len(matches)} peer(s) as group {gid}:", *_fanout_lines(group, lines),
                      f"The combined result of all of them will arrive later as ONE new message starting with "
                      f"'[A2A result] group={gid}'. {_AWAIT_RESULT}"])


def _fanout_members(sent: list[tuple[str, Any]], matches: list[tuple[str, dict]],
                    caller: dict) -> tuple[list[dict], list[dict], dict[str, str], list[dict]]:
    """(group members, pending records, one line per peer, records of the tasks to cancel) of a
    fan-out's sends. A task whose state cannot be read is a failed member, and cancelled."""
    from . import follower as _follower
    urls = {name: str(entry.get("url") or "") for name, entry in matches}
    members: list[dict] = []
    records: list[dict] = []
    unreadable: list[dict] = []
    lines: dict[str, str] = {}
    for name, out in sent:
        if isinstance(out, str):
            members.append({"peer": name, "result": {"state": protocol.STATE_FAILED, "text": out, "not_sent": True}})
            lines[name] = f"  - {name}: not sent: {out}"
            continue
        payload, ctx, rpc_url, rpc_id, tenant = out
        task_id, state, readable = _reply_task(payload)
        if readable and (not task_id or not state or _follower.is_client_terminal(state)):  # answered at once
            reply, reply_ctx, reply_state = _record_reply(payload, ctx, rpc_id)
            state = _follower._norm_state(reply_state) or protocol.STATE_COMPLETED
            members.append({"peer": name, "context_id": str(reply_ctx or ""),
                            "result": {"state": state, "text": reply, "at": 0}})
            lines[name] = f"  - {name}: answered at once ({_follower.short_state(state)})"
            continue
        if not _usable_task_id(task_id) or not readable:  # like a send-time error: no record
            text = UNREADABLE_STATUS if _usable_task_id(task_id) else UNUSABLE_TASK_ID
            members.append({"peer": name, "result": {"state": protocol.STATE_FAILED, "text": text, "not_sent": True}})
            lines[name] = f"  - {name}: not sent: {text}"
            if text == UNREADABLE_STATUS and task_id:  # the peer took it on: it must not run on unseen
                unreadable.append(_follower.new_record(peer=name, rpc_url=rpc_url, task_id=task_id, context_id=ctx,
                                                       tenant=tenant, caller=caller, peer_url=urls[name]))
                lines[name] += f"; task {security.safe_label(task_id)} was sent CancelTask"
            continue
        reply_ctx = str(payload.get("contextId") or ctx)
        records.append(_follower.new_record(peer=name, rpc_url=rpc_url, task_id=task_id, context_id=reply_ctx,
                                            tenant=tenant, caller=caller, state=state, peer_url=urls[name]))
        members.append({"peer": name, "rpc_url": rpc_url, "task_id": task_id})
        lines[name] = f"  - {name}: task {security.safe_label(task_id)} accepted ({_follower.short_state(state)})"
    return members, records, lines, unreadable


def _inline_view(group: dict) -> list[dict]:
    """The members of ``group`` as ``format_group`` takes them now: a member with a task has no result."""
    return [{**m, "task_id": m.get("task_id", ""), "context_id": m.get("context_id", "")} for m in group["members"]]


def _fanout_lines(group: dict, lines: dict[str, str]) -> list[str]:
    """The per-peer lines, a member refused by the follower (task id still pending) shown as not sent."""
    from . import follower as _follower
    refused = {m["peer"] for m in group["members"] if (m.get("result") or {}).get("text") == _follower.REUSED_TASK_ID}
    return [f"  - {m['peer']}: not sent: {_follower.REUSED_TASK_ID}" if m["peer"] in refused else lines[m["peer"]]
            for m in group["members"]]


def _fanout_inline(fol: Any, group: dict, cancel: list[dict]) -> str:
    """The combined result of a fan-out complete at send time; the members in ``cancel`` (still working
    in mode first) are sent CancelTask and no group is followed."""
    from . import follower as _follower
    fol.cancel_members(cancel)
    tail = ("(A peer answered at once in mode first; the peers still working on it were sent CancelTask, so no "
            "async result will follow.)" if cancel else "(No peer is still working on it, so no async result "
                                                          "will follow.)")
    refused = [m["peer"] for m in group["members"] if (m.get("result") or {}).get("text") == _follower.REUSED_TASK_ID]
    if refused:
        tail += (f"\n(Not sent to {', '.join(refused)}: {_follower.REUSED_TASK_ID}; that task belongs to an earlier "
                 f"call, which is unaffected.)")
    return f"{_follower.format_group(group, _inline_view(group))}\n\n{tail}"


def _str(description: str) -> dict:
    return {"type": "string", "description": description}


# name -> (handler, description, properties, required)
_TOOLS: dict[str, tuple[Any, str, dict, list[str]]] = {
    "a2a_discover": (a2a_discover,
                     "Fetch a remote agent's A2A Agent Card (name, capabilities, skills) from a URL. "
                     "Use this to find out what a remote agent can do before calling it.",
                     {"url": _str("Base URL of the remote A2A agent, e.g. http://localhost:9999")}, ["url"]),
    "a2a_call": (a2a_call,
                 "Send a natural-language task to a remote A2A agent and return its reply. The agent is a peer "
                 "(any A2A-compliant framework), not a sub-agent you control. Pass 'context_id' from a previous "
                 "reply to continue a multi-turn exchange. An async call (wait=false, or a peer configured "
                 "async) returns a task id at once instead of the reply; the result arrives later as a new "
                 "message starting with '[A2A result]'.",
                 {"agent": _str("Configured peer name (from a2a_agents) or a full http(s):// URL."),
                  "message": _str("The task / message to send the peer, in natural language."),
                  "context_id": _str("Optional: context id from a prior reply, to continue the conversation."),
                  "files": {"type": "array", "items": {"type": "string"},
                            "description": "Optional: paths of local files to hand the peer (same-host peers only; "
                            "max 10 files of 100 MB; Hermes key files and credential files are refused). Files the peer "
                            "returns are listed in its reply."},
                  "wait": {"type": "boolean", "description": "Optional: true waits for the reply (blocking); false "
                           "returns a task id at once and delivers the result later as a new message. Default: "
                           "the peer's 'async' setting (blocking when unset)."}},
                 ["agent", "message"]),
    "a2a_list": (a2a_list, "List configured A2A peer agents, persisted A2A conversations, and metrics.", {}, []),
    "a2a_history": (a2a_history,
                    "Recall a persisted A2A conversation transcript by context_id. It survives restarts and "
                    "context compaction; use a2a_list to see known context ids.",
                    {"context_id": _str("Context id of the conversation to recall."),
                     "limit": {"type": "integer", "description": "Max messages to return (default 50, max 200)."}},
                    ["context_id"]),
    "a2a_task_get": (a2a_task_get,
                     "Check a task sent to a remote A2A agent (e.g. an async a2a_call): its state, the peer's "
                     "latest progress message while it runs, and its final text once finished. Use it only "
                     "when you need the status now; a pending async call's result still arrives on its own.",
                     {"task_id": _str("Task id returned by a2a_call (or listed by a2a_task_list)."),
                      "agent": _str("Optional: the peer's configured name or URL; needed only for a task that "
                                    "is not one of this profile's pending async calls.")},
                     ["task_id"]),
    "a2a_task_cancel": (a2a_task_cancel,
                        "Cancel a task running on a remote A2A agent (e.g. an async a2a_call you no longer need). "
                        "Once cancelled, no '[A2A result]' message follows for it.",
                        {"task_id": _str("Task id returned by a2a_call (or listed by a2a_task_list)."),
                         "agent": _str("Optional: the peer's configured name or URL; needed only for a task "
                                       "that is not one of this profile's pending async calls.")},
                        ["task_id"]),
    "a2a_ask": (a2a_ask,
                "Ask a busy remote A2A agent a quick question about a task it is still running (e.g. an async "
                "a2a_call): how far it is, what it found so far. The peer answers from a snapshot of its "
                "conversation without interrupting the task, which keeps running. Peers other than Hermes may "
                "not support it.",
                {"task_id": _str("Task id returned by a2a_call (or listed by a2a_task_list)."),
                 "question": _str("The question, in natural language."),
                 "agent": _str("Optional: the peer's configured name or URL; needed only for a task that "
                               "is not one of this profile's pending async calls.")},
                ["task_id", "question"]),
    "a2a_task_list": (a2a_task_list,
                      "List this profile's pending async A2A calls: peer, task id, context id, age in seconds and "
                      "last known state.", {}, []),
    "a2a_orchestrate": (a2a_orchestrate,
                        "Fan-out a task to multiple peer agents by capability. Peers are matched from config.yaml "
                        "a2a_agents.*.capabilities. Modes: 'all' (return all replies), 'first' (first successful), "
                        "'best' (longest successful reply). An async fan-out (wait=false, or every matched peer "
                        "configured async) returns task ids at once; the results arrive later as ONE combined "
                        "message starting with '[A2A result] group='.",
                        {"capability": _str("Capability to match (e.g. 'research', 'code') or '*' for all peers."),
                         "message": _str("The task to send to all matching peers."),
                         "mode": {"type": "string", "enum": ["all", "first", "best"], "description": "How to aggregate results. Default: 'all'."},
                         "context_id": _str("Optional: shared context id for all peers."),
                         "wait": {"type": "boolean", "description": "Optional: true waits for every reply "
                                  "(blocking); false returns at once and delivers one combined result later. "
                                  "Default: async only when every matched peer is configured async."}},
                        ["capability", "message"]),
}


def _a2a_tools_available() -> bool:
    """check_fn: serve the client tools ONLY when the operator opted into A2A (peers under
    ``a2a_agents``, inbound platform enabled, or A2A_PORT set). Fail closed.

    Maintainer-directed (#95681): these registered unconditionally, so every session on every install paid
    ~561 tok/call for tools whose only possible output without config is 'no peers configured'. A2A is
    unrelated to Bot Mode (bots talk over gateway RPCs) — for most installs this toolset is foreign-agent
    plumbing they never enabled. Config adds mid-session surface at the next compaction (#97073).
    """
    cfg = {}
    with contextlib.suppress(Exception):
        cfg = _load_config()
        if cfg.get("a2a_agents"):
            return True
    try:
        # Scoped like the platform gate: os.environ is the launch profile's under multiplexing (#122126).
        if _get_scoped_secret("A2A_PORT"):
            return True
        a2a_cfg = (cfg.get("platforms") or {}).get("a2a") or {}
        return bool(isinstance(a2a_cfg, dict) and a2a_cfg.get("enabled"))
    except Exception:
        return False


def register_tools(ctx) -> None:
    """Register the client tools in the ``a2a`` toolset (config-gated)."""
    for name, (handler, description, properties, required) in _TOOLS.items():
        parameters: dict[str, Any] = {"type": "object", "properties": properties}
        if required:
            parameters["required"] = required
        ctx.register_tool(name=name, toolset="a2a", handler=handler, description=description,
                          schema={"name": name, "description": description, "parameters": parameters},
                          emoji="\U0001f9e9", check_fn=_a2a_tools_available)  # puzzle piece
