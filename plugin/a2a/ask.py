"""Side question on a running A2A task (Hermes extension ``hermes/askTask``): one model call on a
snapshot of the task's session, as ``/btw`` makes it (``agent/side_question.py``). The running turn,
its history and its prompt cache are untouched; the fork answering it may call no tool."""

from __future__ import annotations

import contextvars
import logging
import threading
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeout
from typing import Any

logger = logging.getLogger(__name__)

ASK_TIMEOUT = 60.0  # seconds a peer waits for the answer

# GatewayRunner internals /btw uses (gateway/slash_commands.py ``_handle_btw_command``). This module is
# the plugin's only user of them; tests assert they still exist on the real runner class.
RUNNER_METHODS = ("_resolve_session_agent_runtime", "_cached_agent_for")


class AskUnavailable(RuntimeError):
    """The side question cannot be answered here (no runner, no provider, timeout, failure)."""


def _union(stored: list, live: list) -> list:
    """The stored transcript, then the live agent's messages it does not already hold. In the first
    turn of a session neither side has the whole conversation; later turns overlap."""
    seen = {(m.get("role"), str(m.get("content"))) for m in stored if isinstance(m, dict)}
    extra = [m for m in live if not (isinstance(m, dict) and (m.get("role"), str(m.get("content"))) in seen)]
    return stored + extra


def session_inputs(runner: Any, source: Any, session_key: str, allow_empty: bool = False) -> tuple[list, Any, dict]:
    """(history snapshot, live agent or None, main_runtime) of ``session_key``: the inputs /btw
    gives ``answer_side_question``. The snapshot is the union of the session's stored transcript and
    the live agent's in-turn messages (the running task's own steps), without duplicates.
    ``allow_empty``: the caller supplies the task's facts, so an empty snapshot is not an error."""
    missing = [m for m in RUNNER_METHODS if not callable(getattr(runner, m, None))]
    if runner is None or missing:
        raise AskUnavailable("side questions are unavailable: this gateway does not expose "
                             + (", ".join(missing) if runner is not None else "its runner to the A2A adapter"))
    model, rt = runner._resolve_session_agent_runtime(source=source, record_notice=False)
    parent = runner._cached_agent_for(session_key)
    live = list(getattr(parent, "_session_messages", None) or [])
    store = getattr(runner, "session_store", None)
    session_id = getattr(parent, "session_id", None) or (store.peek_session_id(session_key) if store else None)
    stored = list(store.load_transcript(session_id) or []) if store is not None and session_id else []
    history = _union(stored, live)
    if not history and not allow_empty:
        raise AskUnavailable("the task's session has no conversation to answer from yet")
    if not (rt or {}).get("api_key"):
        raise AskUnavailable("no model provider is configured for side questions")
    runtime = {"model": model, **{k: rt.get(k) for k in ("provider", "base_url", "api_key", "api_mode")},
               "session_id": session_id}
    return history, parent, runtime


class _Stop:
    """Interrupts the cache-parity fork once the peer stopped waiting (as the TUI's /btw holder)."""

    def __init__(self) -> None:
        self.stopped = threading.Event()
        self._lock = threading.Lock()
        self._fork = None

    def set_fork(self, fork: Any) -> None:
        with self._lock:
            self._fork = fork
        if fork is not None and self.stopped.is_set():
            self.stop()

    def stop(self) -> None:
        self.stopped.set()
        with self._lock:
            fork = self._fork
        if fork is not None:
            from agent.interrupt_compat import request_hard_interrupt
            request_hard_interrupt(fork, None)


def ask_session(runner: Any, source: Any, session_key: str, question: str,
                scope: contextvars.Context, timeout: float | None = None, facts: str = "") -> str:
    """Answer ``question`` (already framed) about ``session_key``'s conversation within ``timeout``
    seconds, run in ``scope`` (the adapter's profile). ``facts``: the task's own facts, put before the
    question so the answer does not depend on the snapshot holding the turn in flight. Raises ``AskUnavailable``."""
    timeout = ASK_TIMEOUT if timeout is None else timeout
    done: Future = Future()
    stop = _Stop()

    def body() -> None:
        try:
            from agent.side_question import answer_side_question
            history, parent, runtime = session_inputs(runner, source, session_key, allow_empty=bool(facts))
            done.set_result(answer_side_question(f"{facts}\n\n{question}" if facts else question, history, parent_agent=parent, main_runtime=runtime,
                                                 timeout=timeout, on_fork=stop.set_fork,
                                                 should_stop=stop.stopped.is_set) or "")
        except BaseException as e:  # the waiter reports it; nothing escapes the thread
            logger.debug("A2A: side question thread failed", exc_info=True)
            done.set_exception(e)

    # health: allow HX012 -- the thread runs in ``scope``, the adapter's profile, not in the spawner's context
    threading.Thread(target=lambda: scope.run(body), name="a2a-ask", daemon=True).start()
    try:
        return done.result(timeout=timeout)
    except FuturesTimeout:
        stop.stop()
        raise AskUnavailable(f"no answer within {timeout:g} s") from None
    except AskUnavailable:
        raise
    except Exception as e:
        logger.warning("A2A: side question failed: %s", e)
        raise AskUnavailable(f"side question failed: {e}") from e
