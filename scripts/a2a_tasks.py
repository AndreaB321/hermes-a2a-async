#!/usr/bin/env python3
"""One view of the A2A tasks exchanged between the Hermes profiles of a host. Read-only.

Reads ``<home>/a2a_audit.jsonl`` and ``<home>/a2a_pending/`` of every Hermes home under the root
(the root itself is the profile "default", the others are ``<root>/profiles/<name>/``) and prints
one row per task, newest first, with a footer of counts. Writes nothing."""

from __future__ import annotations

import argparse
import bisect
import json
import math
import os
import re
import statistics
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable, NamedTuple, Optional

# A client request and the server's inbound line of the same message: identical text, the server's
# line written at most this many seconds after the client's (same host, same clock).
TEXT_WINDOW = 30.0
# An async call's caller-side audit line and its pending record (written once the peer accepted).
RECORD_WINDOW = 30.0

PENDING_DIR = "a2a_pending"
DELIVERED_SUFFIX = ".delivered.json"
FAILED_SUFFIX = ".json.failed"

# Texts the server side of the plugin writes as the reply of a task it ended as failed (adapter.py).
FAILURE_MARKERS = (
    "[agent did not reply in time]", "[agent processing failed]", "[agent shutting down]",
    "[client disconnected]", "[task orphaned", "[profile unavailable]", "[profile reply unverified",
    "Profile dispatch unverified:", "[not run: this message was queued behind",
    "[interrupted: the agent's gateway restarted", "[the agent ended its turn without a reply]",
)
REFUSED_PREFIX = "file refused ("

PLUGIN_STATES = ("submitted", "working", "input-required", "auth-required", "completed", "failed",
                 "canceled", "rejected", "lost", "unknown")
DERIVED_STATES = ("open", "replied", "sent", "no-reply", "refused", "undelivered")
ALL_STATES = PLUGIN_STATES + DERIVED_STATES
OK_STATES = frozenset({"completed", "working", "submitted", "open", "replied", "sent"})
# Not a problem, yet not a success either: the outcome is not on record (a subset of OK_STATES).
UNKNOWN_STATES = frozenset({"sent"})
# The peer asked something instead of answering: no problem, and settled by the caller's next call in the
# same conversation (``_mark_questions``).
QUESTION_STATES = frozenset({"input-required"})


def is_problem(state: str) -> bool:
    return state not in OK_STATES and state not in QUESTION_STATES

EPILOG = """\
How the rows are built:
  The plugin's audit lines name their event (request, outcome, reply, refused, resume,
  chain) and carry the ids that join them exactly:
  - the caller's request line and the peer's request line of the same message carry the
    same A2A message id (link "message_id"); when two lines of the peer share it, the one
    whose logged caller is the calling profile is taken;
  - the caller's outcome line names its request's JSON-RPC id (link "rpc_id") and the
    peer's task id, which joins the peer's lines and the caller's pending or delivered
    record (link "task_id");
  - the peer's reply, resume and chain lines carry the peer's task id.
  Lines written by older versions of the plugin carry none of these fields. For those
  only, a caller's request and a peer's inbound line are joined when the request text is
  identical and the peer's line follows within 30 s, with exactly one candidate on each
  side (link "text+time"), and a record is joined to the caller's request to the same peer
  written up to 30 s before it, again only when unique (link "peer+time"). A record is
  joined to the peer's lines by the peer's task id in every case (link "task_id").
  Lines that cannot be joined stay separate rows. Chain lines never make a row.

Columns:
  CALLER  the profile that sent the request; when only the serving side is on record,
          the name the serving gateway logged for its caller.
  PEER    the peer name the caller used; when only the serving side is on record, the
          agent the request addressed (logged by newer versions), else the profile whose
          audit log holds the line.
  MODE    async or blocking as the request line logged it; for older lines, async when a
          pending or delivered record exists, "-" otherwise.
  STATE   see below; "*" marks a task resumed after a gateway restart.
  DURATION  request to the peer's reply line; for an async task seen only by its caller,
          to the delivery of its result; for a call whose end only the caller's outcome
          line records (a blocking call to a peer on another host, an error), to that line.
  Under a row: "error:" the reply, error or reason of a state that is not ok; "question:" what the
  peer asked instead of answering (input-required); "note:" a
  chain line of the task that failed or canceled it.

States (plugin names where a line or record gives them, derived otherwise), first match:
  undelivered    the peer finished, but the gateway refused the result because the caller's chat
                 was closed: held until that chat is opened again, or set aside (*.json.failed).
  completed, failed, canceled, rejected, input-required, ...
                 the final state on the peer's reply line.
  rejected       the peer refused the message before a task ran (its reason is the error).
  failed         the task was not resumed after a gateway restart and no reply was logged.
  open           the caller's a2a_pending/ record exists, the result is not delivered yet.
  completed, failed, canceled, rejected, input-required, lost, unknown, ...
                 the state stored in a delivered record (*.delivered.json).
  failed         the caller's outcome line is an error (the error text is shown).
  refused        the caller's outcome line refused the reply's task id (the reason is shown).
  working, completed, ...  the peer's state as the caller's outcome line returned it.
  unknown        a state string the script does not know.
  Only for lines without a state, written by older versions:
  failed         the peer's reply line is one of the plugin's own failure texts.
  replied        the peer logged a reply; the audit line does not record the final state.
  no-reply       the peer logged the request but no reply line (still running, or ended
                 without one, for instance by a restart).
  sent           only the caller's request line exists, and no line of the peer on this
                 host matches it.
  refused        also: the caller's file guard refused a file; nothing was sent.
  --problems selects every state except completed, working, submitted, open, replied, sent, and
  of input-required only the questions the caller has not answered (no later call in the same
  conversation). A question is not counted as a problem.
  sent is not a problem, but it is no success either: the footer counts it as "unknown outcome".

The open list in the footer shows every a2a_pending/ record of the selected callers and
peers, whatever --since, --state and --limit say. Peer-controlled text is shown without
control characters or terminal escape sequences."""

MODES = ("async", "blocking")
KNOWN_EVENTS = frozenset({"request", "outcome", "reply", "refused", "resume", "chain"})


@dataclass(eq=False)
class Served:
    """The serving side of a task: the inbound line and, if any, its reply line (same home, task id).
    ``new``: the inbound line names its event (written by a version that logs the join fields)."""
    home: str
    caller: str
    task_id: str
    ts: float
    text: str
    reply_ts: Optional[float] = None
    reply: str = ""
    request: Optional["Request"] = None
    record: Optional["Record"] = None
    new: bool = False
    message_id: str = ""
    mode: str = ""
    context_id: str = ""
    agent: str = ""
    reply_state: str = ""
    rejected: bool = False  # the message was refused before a task ran: ``text`` is the reason
    turn: str = ""  # "<turn>/<limit>" of the conversation, as the peer counted it


@dataclass(eq=False)
class Outcome:
    """A caller's outcome line: the peer's task id and state, or ``error`` / ``refused``."""
    home: str
    rpc_id: str
    task_id: str
    ts: float
    state: str
    text: str
    mode: str
    context_id: str


@dataclass(eq=False)
class Request:
    """A caller's outbound request line (task id = its JSON-RPC id)."""
    home: str
    peer: str
    rpc_id: str
    ts: float
    text: str
    served: Optional[Served] = None
    record: Optional["Record"] = None
    link: list = field(default_factory=list)
    new: bool = False
    message_id: str = ""
    mode: str = ""
    context_id: str = ""
    outcome: Optional[Outcome] = None
    file_refused: bool = False  # a refused-file line of the caller's file guard: nothing was sent
    session: str = ""  # the chat the call was made from


@dataclass(eq=False)
class Record:
    """A caller's async record: pending, delivered, or undelivered (its result is held or set aside)."""
    home: str
    kind: str
    peer: str
    task_id: str
    context_id: str
    created_at: float
    result_state: str = ""
    result_text: str = ""
    delivered_at: Optional[float] = None
    session: str = ""  # the calling chat, when it is a local one
    progress: str = ""  # the peer's latest status text while the task runs
    refused_since: Optional[float] = None
    given_up: bool = False  # set aside: the gateway tries no more to deliver it
    served: Optional[Served] = None
    request: Optional[Request] = None
    link: list = field(default_factory=list)


# ── text hygiene ──────────────────────────────────────────────────────────────
_ESC_SEQ = re.compile(
    r"\x1b\[[0-?]*[ -/]*[@-~]"                  # CSI
    r"|\x1b[\]PX^_][^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c)?"  # OSC, DCS, SOS, PM, APC
    r"|\x1b[ -/]*[0-~]"                         # other ESC sequences
    r"|\x9b[0-?]*[ -/]*[@-~]"                   # 8-bit CSI
    r"|[\x90\x98\x9d\x9e\x9f][^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c)?")  # 8-bit OSC, DCS...
_STRIPPED_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Co", "Cn", "Zl", "Zp"})
_SPACES = re.compile(r"\s+")


def clean(value: object, limit: int = 0) -> str:
    """``value`` as one line of printable text: escape sequences and control, format, separator
    and unassigned characters removed (line breaks and tabs become spaces), runs of spaces folded."""
    text = value if isinstance(value, str) else ("" if value is None else str(value))
    if not text.isprintable():
        text = _ESC_SEQ.sub("", text)
        text = "".join(" " if ch.isspace() else "" if unicodedata.category(ch) in _STRIPPED_CATEGORIES else ch
                       for ch in text)
    text = _SPACES.sub(" ", text).strip()
    if limit and len(text) > limit:
        text = text[:limit - 1] + "…"
    return text


def clean_block(value: object, limit: int = 0) -> str:
    """``value`` cleaned line by line: as ``clean``, but its line breaks and indentation stay."""
    text = value if isinstance(value, str) else ""
    lines = []
    for line in re.split(r"\r\n|[\n\r\x0b\x0c\x85\u2028\u2029]", text[:limit * 2] if limit else text):
        body = clean(line)
        indent = len(line) - len(line.lstrip(" \t"))
        lines.append(" " * min(indent, 12) + body if body else "")
    text = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip("\n")
    return text[:limit - 1] + "…" if limit and len(text) > limit else text


def short_state(state: object) -> str:
    """A record's state as the plugin's short name; anything else is "unknown"."""
    if not isinstance(state, str) or not state:
        return "unknown"
    if state == "lost":
        return "lost"
    name = state[len("TASK_STATE_"):] if state.startswith("TASK_STATE_") else state
    name = name.lower().replace("_", "-")
    return name if name in PLUGIN_STATES else "unknown"


def _number(value: object) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


# ── reading ───────────────────────────────────────────────────────────────────
class Data:
    def __init__(self) -> None:
        self.served: list[Served] = []
        self.requests: list[Request] = []
        # home, peer, ts, text and the line's position among the refused lines of its home (1, 2...)
        self.refused: list[tuple[str, str, float, str, int]] = []
        self.records: list[Record] = []
        # The peer's task id -> (ts, state, summary) of its resume lines and of its chain lines.
        self.resumes: dict[str, list[tuple[float, str, str]]] = defaultdict(list)
        self.chains: dict[str, list[tuple[float, str, str]]] = defaultdict(list)
        self.skipped: Counter = Counter()
        self.homes = 0


def homes_of(root: Path, data: Data) -> list[tuple[str, Path]]:
    if not root.is_dir():
        data.skipped["unreadable home"] += 1
        return []
    homes = [("default", root)]
    try:
        entries = sorted(os.scandir(root / "profiles"), key=lambda e: e.name)
    except FileNotFoundError:
        entries = []
    except OSError:
        data.skipped["unreadable home"] += 1
        entries = []
    for entry in entries:
        try:
            if entry.is_dir():
                homes.append((entry.name, Path(entry.path)))
        except OSError:
            data.skipped["unreadable home"] += 1
    return homes


def _str(rec: dict, key: str) -> str:
    """An optional field of an audit line: its value when a string, else empty."""
    value = rec.get(key)
    return value if isinstance(value, str) else ""


class Line(NamedTuple):
    """One usable audit line, as ``parse_lines`` placed it. ``kind``: request, outcome (the caller's),
    inbound (the peer's request or refusal), reply, refused (a refused file), resume, chain, or outbound
    (a line of an older version without event: a request or a reply). ``n``: the position of a refused
    line among the refused lines of its file (1, 2...); it keys that line's row."""
    kind: str
    ts: float
    peer: str = ""
    tid: str = ""
    summary: str = ""
    new: bool = False
    rpc_id: str = ""
    state: str = ""
    message_id: str = ""
    mode: str = ""
    context_id: str = ""
    agent: str = ""
    rejected: bool = False
    n: int = 0
    session: str = ""
    turn: str = ""


def parse_lines(lines: Iterable[str], skipped: Counter, out: list, refused: int = 0) -> int:
    """Parse audit lines into ``Line`` records appended to ``out``; unusable lines are counted in
    ``skipped``. ``refused``: the refused lines already met in this file. Returns the new count."""
    for line in lines:
        if not line.strip():
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            skipped["malformed line"] += 1
            continue
        ts = _number(rec.get("ts")) if isinstance(rec, dict) else None
        if ts is None or not all(isinstance(rec.get(k), str) for k in ("direction", "peer", "task_id")) \
                or not isinstance(rec.get("summary", ""), str):
            skipped["malformed line"] += 1
            continue
        direction, peer, tid, summary = rec["direction"], rec["peer"], rec["task_id"], rec.get("summary", "")
        event = _str(rec, "event")
        if event and direction in ("inbound", "outbound"):
            key = (event, direction)
            if key == ("request", "outbound") and tid:
                out.append(Line("request", ts, peer, tid, summary, True, message_id=_str(rec, "message_id"),
                                mode=_str(rec, "mode"), context_id=_str(rec, "context_id"),
                                session=_str(rec, "session")))
            elif key == ("outcome", "outbound") and _str(rec, "rpc_id"):
                out.append(Line("outcome", ts, peer, tid, summary, True, rpc_id=_str(rec, "rpc_id"),
                                state=_str(rec, "state"), mode=_str(rec, "mode"), context_id=_str(rec, "context_id")))
            elif key in (("request", "inbound"), ("refused", "inbound")) and tid:
                out.append(Line("inbound", ts, peer, tid, summary, True, message_id=_str(rec, "message_id"),
                                mode=_str(rec, "mode"), context_id=_str(rec, "context_id"), agent=_str(rec, "agent"),
                                rejected=event == "refused", turn=_str(rec, "turn")))
            elif key == ("reply", "outbound") and tid:
                out.append(Line("reply", ts, peer, tid, summary, True, state=_str(rec, "state"),
                                context_id=_str(rec, "context_id")))
            elif key == ("refused", "outbound"):
                refused += 1
                out.append(Line("refused", ts, peer, tid, summary, True, n=refused))
            elif event in ("resume", "chain") and tid:
                out.append(Line(event, ts, peer, tid, summary, True, state=_str(rec, "state"),
                                context_id=_str(rec, "context_id")))
            else:
                skipped["malformed line" if event in KNOWN_EVENTS else "unknown event"] += 1
        elif direction == "inbound" and tid:
            out.append(Line("inbound", ts, peer, tid, summary))
        elif direction == "outbound" and tid:
            out.append(Line("outbound", ts, peer, tid, summary))
        elif direction == "outbound" and summary.startswith(REFUSED_PREFIX):
            refused += 1
            out.append(Line("refused", ts, peer, tid, summary, n=refused))
        elif direction in ("inbound", "outbound"):
            skipped["malformed line"] += 1
        # other directions ("ask": a side question about a running task) are not tasks
    return refused


def read_audit(home: str, path: Path, data: Data) -> None:
    """One pass over a home's audit log (``parse_lines``, then ``add_lines``)."""
    lines: list[Line] = []
    try:
        with path.open(encoding="utf-8", errors="replace") as fh:
            parse_lines(fh, data.skipped, lines)
    except FileNotFoundError:
        return
    except OSError:
        data.skipped["unreadable file"] += 1
    add_lines(home, lines, data)


def add_lines(home: str, lines: Iterable[Line], data: Data) -> None:
    """Add the parsed lines of one home's audit log, in file order, to ``data``. A line naming its
    ``event`` is placed by it. For a line without one (older versions): an outbound line whose task id
    an inbound line of the same home carries is that task's reply; any other outbound line with a task
    id is a request."""
    inbound: dict[str, Served] = {}
    outbound: list[tuple[float, str, str, str]] = []
    replies: list[tuple[float, str, str, str]] = []
    requests: list[Request] = []
    outcomes: dict[str, Outcome] = {}
    for ln in lines:
        kind, tid = ln.kind, ln.tid
        if kind == "request":
            requests.append(Request(home, ln.peer, tid, ln.ts, ln.summary, new=True, message_id=ln.message_id,
                                    mode=ln.mode, context_id=ln.context_id, session=ln.session))
        elif kind == "outcome":
            if ln.rpc_id in outcomes:
                data.skipped["duplicate line"] += 1
                continue
            outcomes[ln.rpc_id] = Outcome(home, ln.rpc_id, tid, ln.ts, ln.state, ln.summary, ln.mode, ln.context_id)
        elif kind == "inbound":
            if tid in inbound:
                data.skipped["duplicate line"] += 1
                continue
            inbound[tid] = Served(home, ln.peer, tid, ln.ts, ln.summary, new=ln.new, message_id=ln.message_id,
                                  mode=ln.mode, context_id=ln.context_id, agent=ln.agent, rejected=ln.rejected,
                                  turn=ln.turn)
        elif kind == "reply":
            replies.append((ln.ts, tid, ln.summary, ln.state))
        elif kind == "refused":
            data.refused.append((home, ln.peer, ln.ts, ln.summary, ln.n))
        elif kind in ("resume", "chain"):
            (data.resumes if kind == "resume" else data.chains)[tid].append((ln.ts, ln.state, ln.summary))
        else:  # outbound
            outbound.append((ln.ts, ln.peer, tid, ln.summary))
    for ts, tid, summary, state in replies:
        served = inbound.get(tid)
        if served is None:
            data.skipped["unmatched line"] += 1
        elif served.reply_ts is None:
            served.reply_ts, served.reply, served.reply_state = ts, summary, state
        else:
            data.skipped["duplicate line"] += 1
    for ts, peer, tid, summary in outbound:
        served = inbound.get(tid)
        if served is None:
            data.requests.append(Request(home, peer, tid, ts, summary))
        elif served.reply_ts is None:
            served.reply_ts, served.reply = ts, summary
        else:
            data.skipped["duplicate line"] += 1
    for req in requests:
        req.outcome = outcomes.pop(req.rpc_id, None)
    data.requests.extend(requests)
    if outcomes:  # an outcome line without its request line
        data.skipped["unmatched line"] += len(outcomes)
    data.served.extend(inbound.values())


def read_records(home: str, path: Path, data: Data) -> None:
    try:
        entries = list(os.scandir(path))
    except FileNotFoundError:
        return
    except OSError:
        data.skipped["unreadable file"] += 1
        return
    for entry in entries:
        name = entry.name
        if name.startswith("."):
            continue  # a write in progress
        kind = ("delivered" if name.endswith(DELIVERED_SUFFIX) else "undelivered" if name.endswith(FAILED_SUFFIX)
                else "pending" if name.endswith(".json") else "")
        if not kind:
            continue
        try:
            with open(entry.path, encoding="utf-8-sig", errors="replace") as fh:
                rec = json.load(fh)
        except ValueError:
            data.skipped["bad record"] += 1
            continue
        except OSError:
            data.skipped["unreadable file"] += 1
            continue
        created = _number(rec.get("created_at")) if isinstance(rec, dict) else None
        if created is None or not isinstance(rec.get("task_id"), str) or not rec["task_id"] \
                or not isinstance(rec.get("peer", ""), str):
            data.skipped["bad record"] += 1
            continue
        result = rec.get("result") if isinstance(rec.get("result"), dict) else {}
        given_up = kind == "undelivered"
        if kind == "pending" and result and rec.get("refused_since"):  # held until its chat is opened again
            kind = "undelivered"
        text = result.get("text")
        origin = rec.get("origin") if isinstance(rec.get("origin"), dict) else {}
        data.records.append(Record(home, kind, rec.get("peer", ""), rec["task_id"], str(rec.get("context_id") or ""),
                                   created, result_state=result.get("state") or "",
                                   result_text=text if isinstance(text, str) else "",
                                   delivered_at=_number(rec.get("delivered_at")),
                                   session=_str(origin, "chat_id") if origin.get("platform") == "local" else "",
                                   progress=_str(rec, "progress") if kind == "pending" and not result else "",
                                   refused_since=_number(rec.get("refused_since")), given_up=given_up))


def load(root: Path, audit: Optional[Callable[[str, Path, Data], None]] = None) -> Data:
    """The records of every home, then their audit logs, read by ``audit`` (default ``read_audit``),
    which sees the records already loaded."""
    data = Data()
    homes = homes_of(root, data)
    for name, home in homes:
        data.homes += 1
        read_records(name, home / PENDING_DIR, data)
    for name, home in homes:
        (audit or read_audit)(name, home / "a2a_audit.jsonl", data)
    return data


# ── joining ───────────────────────────────────────────────────────────────────
def _unique_pairs(lefts, rights, key_l, key_r, ts_l, ts_r, window):
    """(left, right) pairs with the same key where ``ts_r - ts_l`` lies in [0, window] and each is
    the other's only candidate. Sorted lists and bisect: O(n log n) plus the candidates in a window."""
    index: dict = defaultdict(list)
    for r in rights:
        index[key_r(r)].append(r)
    times = {}
    for k, lst in index.items():
        lst.sort(key=ts_r)
        times[k] = [ts_r(r) for r in lst]
    hits: Counter = Counter()
    single = []
    for left in lefts:
        k = key_l(left)
        if k not in index:
            continue
        lo = bisect.bisect_left(times[k], ts_l(left))
        hi = bisect.bisect_right(times[k], ts_l(left) + window)
        for right in index[k][lo:hi]:
            hits[id(right)] += 1
        if hi - lo == 1:
            single.append((left, index[k][lo]))
    return [(left, right) for left, right in single if hits[id(right)] == 1]


def _pair(req: Request, s: Served, label: str) -> None:
    req.served, s.request = s, req
    req.link.append(label)
    if s.record is not None and s.record.request is None and req.record is None:
        req.record, s.record.request = s.record, req


def join(data: Data) -> None:
    by_task: dict[str, list[Served]] = defaultdict(list)
    for s in data.served:
        by_task[s.task_id].append(s)
    records_by_task: dict[str, list[Record]] = defaultdict(list)
    for rec in data.records:  # the record holds the peer's own task id
        records_by_task[rec.task_id].append(rec)
        found = by_task.get(rec.task_id, [])
        if len(found) == 1 and found[0].record is None:
            rec.served, found[0].record = found[0], rec
            rec.link.append("task_id")
    # Exact: the same message id on the caller's and the peer's request line.
    by_message: dict[str, list[Served]] = defaultdict(list)
    for s in data.served:
        if s.message_id:
            by_message[s.message_id].append(s)
    sent = Counter(r.message_id for r in data.requests if r.message_id)
    for req in data.requests:
        if not req.message_id or sent[req.message_id] != 1:
            continue
        found = [s for s in by_message.get(req.message_id, []) if s.request is None]
        if len(found) > 1:
            found = [s for s in found if s.caller == req.home]
        if len(found) == 1:
            _pair(req, found[0], "message_id")
    # Exact: the outcome line of the request (by its rpc id) names the peer's task id.
    for req in data.requests:
        out = req.outcome
        if out is None:
            continue
        req.link.append("rpc_id")
        if not out.task_id:
            continue
        if req.served is None:
            found = [s for s in by_task.get(out.task_id, []) if s.request is None]
            if len(found) == 1:
                _pair(req, found[0], "task_id")
        if req.record is None:
            found = [rec for rec in records_by_task.get(out.task_id, []) if rec.request is None]
            if len(found) == 1:
                req.record, found[0].request = found[0], req
                req.link.append("task_id")
    # Heuristics, only for lines written by older versions (no event, hence no ids to join by).
    for req, s in _unique_pairs([r for r in data.requests if not r.new and r.text],
                                [s for s in data.served if not s.new and s.text and s.request is None],
                                lambda r: r.text, lambda s: s.text, lambda r: r.ts, lambda s: s.ts, TEXT_WINDOW):
        _pair(req, s, "text+time")
    lefts = [r for r in data.requests if not r.new and r.served is None and r.record is None]
    rights = [rec for rec in data.records if rec.request is None and (rec.served is None or rec.served.request is None)]
    for req, rec in _unique_pairs(lefts, rights, lambda r: (r.home, r.peer), lambda c: (c.home, c.peer),
                                  lambda r: r.ts, lambda c: c.created_at, RECORD_WINDOW):
        req.record, rec.request = rec, req
        rec.link.append("peer+time")


# ── rows ──────────────────────────────────────────────────────────────────────
_NOT_ENDED = frozenset({"submitted", "working", "input-required", "auth-required", "unknown"})


def _state(req: Optional[Request], s: Optional[Served], rec: Optional[Record],
           resume: Optional[tuple[float, str, str]]) -> tuple[str, str, Optional[float]]:
    """(state, the text shown as error when the state is not ok, the end time it gives or None)."""
    out = req.outcome if req else None
    replied = s is not None and s.reply_ts is not None
    if rec is not None and rec.kind == "undelivered":  # whatever the peer's reply line says, the caller lacks it
        return "undelivered", (s.reply if replied else "") or rec.result_text, s.reply_ts if replied else None
    if replied and s.reply_state:
        return short_state(s.reply_state), s.reply, s.reply_ts
    if s is not None and s.rejected:
        return "rejected", s.text, None
    if resume is not None and short_state(resume[1]) == "failed" and not replied:
        return "failed", resume[2], resume[0]
    old_error = (s.reply if replied else "") or (rec.result_text if rec else "")
    if rec is not None:
        if rec.kind == "pending":
            return "open", old_error, None
        return short_state(rec.result_state), old_error, None
    if out is not None and out.state:
        if out.state in ("error", "refused"):
            return ("failed" if out.state == "error" else "refused"), out.text, out.ts
        state = short_state(out.state)
        return state, out.text or old_error, None if state in _NOT_ENDED else out.ts
    if s is not None:
        if not replied:
            return "no-reply", "", None
        return ("failed" if s.reply.startswith(FAILURE_MARKERS) else "replied"), s.reply, None
    return "sent", "", None


def _mode(req: Optional[Request], s: Optional[Served], rec: Optional[Record]) -> str:
    for mode in (req.mode if req else "", req.outcome.mode if req and req.outcome else "", s.mode if s else ""):
        if mode in MODES:
            return mode
    return "async" if rec else "-"


def _task_id(req: Optional[Request], s: Optional[Served], rec: Optional[Record]) -> str:
    """The peer's task id of a task: it keys the resume and chain lines."""
    out = req.outcome if req else None
    return s.task_id if s else rec.task_id if rec else out.task_id if out else ""


def _row(key: str, req: Optional[Request], s: Optional[Served], rec: Optional[Record], data: Data,
         full: bool = False) -> dict:
    """One task as a row. ``full``: the error and the notes are not shortened."""
    out = req.outcome if req else None
    start = req.ts if req else s.ts if s else rec.created_at
    if req:
        caller, peer = req.home, req.peer
    elif rec:
        caller, peer = rec.home, rec.peer
    else:
        caller, peer = s.caller, s.agent or s.home
    task_id = _task_id(req, s, rec)
    resumes = sorted(data.resumes.get(task_id, ())) if task_id else []
    if req is not None and req.file_refused:
        state, error, end = "refused", "", None
    else:
        state, error, end = _state(req, s, rec, resumes[-1] if resumes else None)
    if s and s.reply_ts is not None:
        end = s.reply_ts
    elif rec and rec.delivered_at is not None:
        end = rec.delivered_at
    elif end is None and out and state in QUESTION_STATES:  # a peer whose log is elsewhere: the question came then
        end = out.ts
    notes = [f"{short_state(st)}: {clean(text, 0 if full else 200)}"
             for _ts, st, text in sorted(data.chains.get(task_id, ()))
             if task_id and short_state(st) in ("failed", "canceled")]
    sources = ([{"kind": "request", "profile": clean(req.home)}] if req else []) \
        + ([{"kind": "served", "profile": clean(s.home)}] if s else []) \
        + ([{"kind": rec.kind, "profile": clean(rec.home)}] if rec else [])
    links = (req.link if req else []) + (rec.link if rec else [])
    context_id = (rec.context_id if rec else "") or (req.context_id if req else "") or (s.context_id if s else "") \
        or (out.context_id if out else "")
    request = req.text if req else "" if s is None or s.rejected else s.text
    counted = re.fullmatch(r"(\d{1,6})/(\d{1,6})", s.turn) if s else None
    turn, turn_limit = (int(counted[1]), int(counted[2])) if counted else (None, None)
    return {
        "key": key,
        "start": datetime.fromtimestamp(start).astimezone().isoformat(timespec="seconds"),
        "start_ts": round(start, 3),
        "caller": clean(caller, 64), "peer": clean(peer, 64),
        "mode": _mode(req, s, rec),
        "state": state,
        "duration_s": round(end - start, 3) if end is not None and end >= start else None,
        "request": clean(request),
        "problem": is_problem(state),
        # Of a question, whether the caller has called again in the same conversation (``_mark_questions``).
        "question": "open" if state in QUESTION_STATES else None,
        "error": (clean(error, 0 if full else 300) or None) if state not in OK_STATES else None,
        "progress": clean(rec.progress, 300) or None if rec else None,
        "session": clean((req.session if req else "") or (rec.session if rec else ""), 128) or None,
        "session_profile": clean((req or rec).home, 64) if req or rec else None,
        # What happens next to a result not delivered. "chat": opening its chat delivers it (only a local chat
        # asks for its waiting results); "retry": the gateway tries again; "given-up": nothing more.
        "delivery": None if state != "undelivered" or not rec else "given-up" if rec.given_up
        else "chat" if rec.session else "retry",
        "turn": turn, "turn_limit": turn_limit,
        "task_id": clean(task_id, 128) or None,
        "rpc_id": (clean(req.rpc_id, 128) or None) if req else None,
        "context_id": clean(context_id, 128) or None,
        "message_id": clean((req.message_id if req else "") or (s.message_id if s else ""), 128) or None,
        "resumed": bool(resumes),
        "notes": notes,
        "link": sorted(set(links)),
        "sources": sources,
    }


def parts(data: Data) -> list[tuple[str, Optional[Request], Optional[Served], Optional[Record]]]:
    """``(key, request, served, record)`` of every task, after ``join``. The key names the task's first
    part: the caller's request (its home and rpc id), else the serving side's line (its home and the
    task id), else the record (its home and the task id); a refused-file line by its home and its
    position among that home's refused lines. It stays the same while the files only grow; a
    duplicate gets ``#2``, ``#3``..."""
    found, used_served, used_records = [], set(), set()
    for req in data.requests:
        s = req.served or (req.record.served if req.record else None)
        rec = req.record or (s.record if s else None)
        used_served.add(id(s))
        used_records.add(id(rec))
        found.append((f"request|{req.home}|{req.rpc_id}", req, s, rec))
    for s in data.served:
        if id(s) not in used_served:
            used_records.add(id(s.record))
            found.append((f"served|{s.home}|{s.task_id}", None, s, s.record))
    found.extend((f"{rec.kind}|{rec.home}|{rec.task_id}", None, None, rec)
                 for rec in data.records if id(rec) not in used_records)
    for home, peer, ts, text, n in data.refused:
        found.append((f"refused|{home}|{n}", Request(home, peer, "", ts, text, file_refused=True), None, None))
    out, seen = [], Counter()
    for key, req, s, rec in found:
        key = clean(key, 400)
        seen[key] += 1
        out.append((key if seen[key] == 1 else f"{key}#{seen[key]}", req, s, rec))
    return out


def build_rows(data: Data, found: Optional[list] = None) -> list[dict]:
    """One row per task, newest first. ``found``: the result of ``parts(data)``, when already made."""
    rows = [_row(key, req, s, rec, data) for key, req, s, rec in (parts(data) if found is None else found)]
    rows.sort(key=lambda r: r["start_ts"], reverse=True)
    _mark_questions(rows)
    return rows


def _mark_questions(rows: list[dict]) -> None:
    """Set ``question`` to "answered" on a question after which the same caller called the same peer again
    in the same conversation. A call made before the question came, or one that ended as a problem (the
    peer may never have read it), answers nothing. ``rows``: every row, newest first."""
    latest: dict = {}  # conversation -> the start of its newest call
    for row in rows:
        if row["context_id"] and not row["problem"]:
            latest.setdefault((row["caller"], row["peer"], row["context_id"]), row["start_ts"])
    for row in rows:
        asked = row["start_ts"] + (row["duration_s"] or 0)
        if row["question"] and latest.get((row["caller"], row["peer"], row["context_id"]), 0) > asked:
            row["question"] = "answered"


EVENT_TEXT_LIMIT = 500  # as the audit summaries
DELIVERED_TEXT_LIMIT = 20000  # a delivered record holds the peer's whole answer


def task_events(req: Optional[Request], s: Optional[Served], rec: Optional[Record], data: Data) -> list[dict]:
    """The lines and records a task is made of, oldest first: the caller's request (or refused file)
    and outcome, the peer's request (or refusal) and reply, its resume and chain lines, the caller's
    record and its delivery. ``side`` is "caller" or "peer", or None for resume and chain lines (the
    audit line does not say whose log held it). Texts are cleaned, not shortened."""
    events = []

    def add(ts: float, event: str, side: Optional[str], profile: Optional[str], state: str, text: str,
            limit: int = EVENT_TEXT_LIMIT) -> None:
        events.append({"ts": round(ts, 3),
                       "time": datetime.fromtimestamp(ts).astimezone().isoformat(timespec="seconds"),
                       "event": event, "side": side, "profile": clean(profile, 64) if profile is not None else None,
                       "state": state or None, "text": clean_block(text, limit)})

    out = req.outcome if req else None
    if req is not None:
        add(req.ts, "refused" if req.file_refused else "request", "caller", req.home, "", req.text)
    if out is not None:
        add(out.ts, "outcome", "caller", out.home,
            out.state if out.state in ("error", "refused") else short_state(out.state) if out.state else "", out.text)
    if s is not None:
        add(s.ts, "refused" if s.rejected else "request", "peer", s.home, "rejected" if s.rejected else "", s.text)
        if s.reply_ts is not None:
            add(s.reply_ts, "reply", "peer", s.home, short_state(s.reply_state) if s.reply_state else "", s.reply)
    task_id = _task_id(req, s, rec)
    if task_id:
        for ts, st, text in data.resumes.get(task_id, ()):
            add(ts, "resume", None, None, short_state(st), text)
        for ts, st, text in data.chains.get(task_id, ()):
            add(ts, "chain", None, None, short_state(st), text)
    if rec is not None:
        add(rec.created_at, "record", "caller", rec.home, rec.kind, "")
        if rec.delivered_at is not None:
            add(rec.delivered_at, "delivered", "caller", rec.home,
                short_state(rec.result_state) if rec.result_state else "", rec.result_text, DELIVERED_TEXT_LIMIT)
    events.sort(key=lambda e: e["ts"])
    return events


# ── selection and summary ─────────────────────────────────────────────────────
_SPAN = re.compile(r"^(\d+(?:\.\d+)?)([smhdw])$")


def parse_since(value: str) -> float:
    value = value.strip()
    if m := _SPAN.match(value):
        return time.time() - float(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[m.group(2)]
    try:
        return datetime.fromisoformat(value).timestamp()  # a date is local midnight
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a span (30m, 24h, 7d) or a date (2026-12-01): {value!r}") from None


def parse_state(value: str) -> str:
    state = value.strip().lower().replace(" ", "-").replace("_", "-")
    if state not in ALL_STATES:
        raise argparse.ArgumentTypeError(f"unknown state {value!r} (one of: {', '.join(ALL_STATES)})")
    return state


def select(rows: list[dict], args) -> list[dict]:
    out = []
    for row in rows:
        if args.since is not None and row["start_ts"] < args.since:
            continue
        if args.caller and row["caller"] not in args.caller:
            continue
        if args.peer and row["peer"] not in args.peer:
            continue
        if args.state and row["state"] not in args.state:
            continue
        if args.problems and not row["problem"] and row["question"] != "open":
            continue
        out.append(row)
    return out


def summarize(matching: list[dict], shown: int, data: Data, args, now: float) -> dict:
    pairs: dict = defaultdict(lambda: {"count": 0, "problems": 0, "durations": []})
    for row in matching:
        p = pairs[(row["caller"], row["peer"])]
        p["count"] += 1
        p["problems"] += row["problem"]
        if row["duration_s"] is not None:
            p["durations"].append(row["duration_s"])
    durations = [r["duration_s"] for r in matching if r["duration_s"] is not None]
    open_now = []
    for rec in sorted((r for r in data.records if r.kind == "pending"), key=lambda r: r.created_at):
        caller, peer = clean(rec.home, 64), clean(rec.peer, 64)
        if (args.caller and caller not in args.caller) or (args.peer and peer not in args.peer):
            continue
        open_now.append({"caller": caller, "peer": peer, "task_id": clean(rec.task_id, 128),
                         "since": datetime.fromtimestamp(rec.created_at).astimezone().isoformat(timespec="seconds"),
                         "age_s": round(max(0.0, now - rec.created_at), 1),
                         "request": clean(rec.request.text if rec.request else rec.served.text if rec.served else "")})
    return {
        "shown": shown,
        "matching": len(matching),
        "states": dict(Counter(r["state"] for r in matching).most_common()),
        "problems": sum(r["problem"] for r in matching),
        "questions": sum(r["question"] == "open" for r in matching),
        "unknown": sum(r["state"] in UNKNOWN_STATES for r in matching),
        "median_duration_s": round(statistics.median(durations), 3) if durations else None,
        "max_duration_s": max(durations) if durations else None,
        "pairs": [{"caller": c, "peer": p, "count": v["count"], "problems": v["problems"],
                   "median_duration_s": round(statistics.median(v["durations"]), 3) if v["durations"] else None,
                   "max_duration_s": max(v["durations"]) if v["durations"] else None}
                  for (c, p), v in sorted(pairs.items(), key=lambda kv: (-kv[1]["count"], kv[0]))],
        "open": open_now,
        "homes_read": data.homes,
        "skipped": sum(data.skipped.values()),
        "skipped_by_reason": dict(sorted(data.skipped.items())),
    }


# ── output ────────────────────────────────────────────────────────────────────
def fmt_duration(seconds: Optional[float]) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds:.1f}s"
    s = int(seconds)
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    if s < 86400:
        return f"{s // 3600}h{s % 3600 // 60:02d}m"
    return f"{s // 86400}d{s % 86400 // 3600:02d}h"


def _local(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def print_table(rows: list[dict], summary: dict, root: Path, args, out) -> None:
    w_caller = min(18, max([6] + [len(r["caller"]) for r in rows]))
    w_peer = min(18, max([4] + [len(r["peer"]) for r in rows]))
    w_mode = max([5] + [len(r["mode"]) for r in rows])
    w_state = max([5] + [len(r["state"]) + r["resumed"] for r in rows])

    def cut(text: str, width: int) -> str:
        return text if len(text) <= width else text[:width - 1] + "…"

    line = f"{{:19}}  {{:{w_caller}}}  {{:{w_peer}}}  {{:{w_mode}}}  {{:{w_state}}}  {{:>8}}  {{}}"
    print(line.format("START", "CALLER", "PEER", "MODE", "STATE", "DURATION", "REQUEST"), file=out)
    for r in rows:
        print(line.format(_local(r["start_ts"]), cut(r["caller"], w_caller), cut(r["peer"], w_peer), r["mode"],
                          r["state"] + ("*" if r["resumed"] else ""), fmt_duration(r["duration_s"]),
                          cut(r["request"], 70) or "-"), file=out)
        if r["error"]:
            print(f"{'':19}  {'question' if r['question'] else 'error'}: {cut(r['error'], 100)}", file=out)
        for note in r["notes"]:
            print(f"{'':19}  note: {cut(note, 100)}", file=out)
    since = f", since {_local(args.since)}" if args.since is not None else ""
    print("", file=out)
    print(f"{summary['shown']} tasks shown of {summary['matching']} matching{since} "
          f"({summary['homes_read']} profiles read under {clean(str(root))})", file=out)
    if summary["states"]:
        print("States: " + ", ".join(f"{k} {v}" for k, v in summary["states"].items())
              + f"; problems {summary['problems']}; open questions {summary['questions']}; unknown outcome {summary['unknown']}; "
              f"duration median {fmt_duration(summary['median_duration_s'])}, "
              f"max {fmt_duration(summary['max_duration_s'])}", file=out)
    if resumed := sum(r["resumed"] for r in rows):
        print(f"Resumed after a gateway restart (state marked *): {resumed} of the rows shown", file=out)
    if summary["pairs"]:
        print("Caller -> peer: tasks, problems, median, max duration", file=out)
        for p in summary["pairs"]:
            print(f"  {p['caller']} -> {p['peer']}: {p['count']}, {p['problems']} problems, "
                  f"median {fmt_duration(p['median_duration_s'])}, max {fmt_duration(p['max_duration_s'])}", file=out)
    print(f"Open now (a2a_pending): {len(summary['open'])}", file=out)
    for o in summary["open"]:
        print(f"  {o['caller']} -> {o['peer']}  age {fmt_duration(o['age_s'])}  task {cut(o['task_id'], 24)}  "
              f"{cut(o['request'], 50) or '-'}", file=out)
    reasons = ", ".join(f"{k} {v}" for k, v in summary["skipped_by_reason"].items())
    print(f"Skipped: {summary['skipped']}" + (f" ({reasons})" if reasons else ""), file=out)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Show the A2A tasks exchanged between the Hermes profiles of this host (read-only).",
        epilog=EPILOG, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", help="Hermes root (default: $HERMES_ROOT or ~/.hermes)")
    parser.add_argument("--since", type=parse_since, help="only tasks started after a span ago (30m, 24h, 7d) or a date")
    parser.add_argument("--caller", action="append", help="only tasks of this caller (repeatable)")
    parser.add_argument("--peer", action="append", help="only tasks sent to this peer (repeatable)")
    parser.add_argument("--state", action="append", type=parse_state, help="only tasks in this state (repeatable)")
    parser.add_argument("--problems", action="store_true", help="only tasks that did not complete normally")
    parser.add_argument("--limit", type=int, default=50, help="rows to show, newest first (default 50, 0 = all)")
    parser.add_argument("--json", action="store_true", help="print rows and summary as one JSON document")
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit must be 0 or more")
    root = Path(args.root or os.environ.get("HERMES_ROOT") or "~/.hermes").expanduser()
    now = time.time()
    data = load(root)
    join(data)
    matching = select(build_rows(data), args)
    shown = matching[:args.limit] if args.limit else matching
    summary = summarize(matching, len(shown), data, args, now)
    if args.json:
        json.dump({"root": clean(str(root)), "generated_at": datetime.fromtimestamp(now).astimezone().isoformat(
            timespec="seconds"), "rows": shown, "summary": summary}, sys.stdout, ensure_ascii=False, indent=1)
        sys.stdout.write("\n")
    else:
        print_table(shown, summary, root, args, sys.stdout)
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")
    try:
        sys.exit(main())
    except BrokenPipeError:  # piped into head
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(0)
    except KeyboardInterrupt:
        sys.exit(130)
