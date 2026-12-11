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
from typing import Optional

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

EPILOG = """\
How the rows are built:
  The caller's audit line of a request (direction outbound, its JSON-RPC id) and the
  peer's audit lines of the task it served (inbound + outbound reply, the peer's task id)
  carry different ids. They are joined only when the request text is identical and the
  peer's line follows the caller's within 30 s, with exactly one candidate on each side
  (link "text+time"). A pending or delivered record carries the peer's task id and is
  joined to the peer's lines by that id (link "task_id"), or else to the caller's request
  to the same peer written up to 30 s before it, again only when unique (link "peer+time").
  Lines that cannot be joined stay separate rows.

Columns:
  CALLER  the profile that sent the request; when only the serving side is on record,
          the name the serving gateway logged for its caller.
  PEER    the peer name the caller used; when only the serving side is on record, the
          profile whose audit log holds the line (a gateway serving several agents logs
          all their tasks in its own home: the line does not name the agent addressed).
  MODE    async when a pending or delivered record exists; "-" otherwise (the audit
          lines do not say whether a call was blocking).
  DURATION  request to the peer's reply line, or, for an async task seen only by its
          caller, to the delivery of its result.

States (plugin names where a record gives them, derived otherwise):
  open           the caller's a2a_pending/ record exists, the result is not delivered yet.
  completed, failed, canceled, rejected, input-required, lost, unknown, ...
                 the state stored in a delivered record (*.delivered.json).
  undelivered    a record set aside after its result was refused for injection (*.json.failed).
  failed         also: the peer's reply line is one of the plugin's own failure texts.
  replied        the peer logged a reply; the audit line does not record the final state.
  no-reply       the peer logged the request but no reply line (still running, or ended
                 without one, for instance by a restart).
  sent           only the caller's request line exists: the caller side logs no outcome,
                 and no line of the peer on this host matches it.
  refused        the caller's file guard refused a file; nothing was sent.
  --problems selects every state except completed, working, submitted, open, replied, sent.

The open list in the footer shows every a2a_pending/ record of the selected callers and
peers, whatever --since, --state and --limit say. Peer-controlled text is shown without
control characters or terminal escape sequences."""


@dataclass(eq=False)
class Served:
    """The serving side of a task: the inbound line and, if any, its reply line (same home, task id)."""
    home: str
    caller: str
    task_id: str
    ts: float
    text: str
    reply_ts: Optional[float] = None
    reply: str = ""
    request: Optional["Request"] = None
    record: Optional["Record"] = None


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


@dataclass(eq=False)
class Record:
    """A caller's async record: pending, delivered or set aside (undelivered)."""
    home: str
    kind: str
    peer: str
    task_id: str
    context_id: str
    created_at: float
    result_state: str = ""
    result_text: str = ""
    delivered_at: Optional[float] = None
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
        self.refused: list[tuple[str, str, float, str]] = []  # home, peer, ts, text
        self.records: list[Record] = []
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


def read_audit(home: str, path: Path, data: Data) -> None:
    """One pass over a home's audit log. An outbound line whose task id an inbound line of the same
    home carries is that task's reply; any other outbound line with a task id is a request."""
    inbound: dict[str, Served] = {}
    outbound: list[tuple[float, str, str, str]] = []
    try:
        with path.open(encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    data.skipped["malformed line"] += 1
                    continue
                ts = _number(rec.get("ts")) if isinstance(rec, dict) else None
                if ts is None or not all(isinstance(rec.get(k), str) for k in ("direction", "peer", "task_id")) \
                        or not isinstance(rec.get("summary", ""), str):
                    data.skipped["malformed line"] += 1
                    continue
                direction, peer, tid, summary = rec["direction"], rec["peer"], rec["task_id"], rec.get("summary", "")
                if direction == "inbound" and tid:
                    if tid in inbound:
                        data.skipped["duplicate line"] += 1
                        continue
                    inbound[tid] = Served(home, peer, tid, ts, summary)
                elif direction == "outbound" and tid:
                    outbound.append((ts, peer, tid, summary))
                elif direction == "outbound" and summary.startswith(REFUSED_PREFIX):
                    data.refused.append((home, peer, ts, summary))
                elif direction in ("inbound", "outbound"):
                    data.skipped["malformed line"] += 1
                # other directions ("ask": a side question about a running task) are not tasks
    except FileNotFoundError:
        return
    except OSError:
        data.skipped["unreadable file"] += 1
    for ts, peer, tid, summary in outbound:
        served = inbound.get(tid)
        if served is None:
            data.requests.append(Request(home, peer, tid, ts, summary))
        elif served.reply_ts is None:
            served.reply_ts, served.reply = ts, summary
        else:
            data.skipped["duplicate line"] += 1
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
        text = result.get("text")
        data.records.append(Record(home, kind, rec.get("peer", ""), rec["task_id"], str(rec.get("context_id") or ""),
                                   created, result_state=result.get("state") or "",
                                   result_text=text if isinstance(text, str) else "",
                                   delivered_at=_number(rec.get("delivered_at"))))


def load(root: Path) -> Data:
    data = Data()
    for name, home in homes_of(root, data):
        data.homes += 1
        read_audit(name, home / "a2a_audit.jsonl", data)
        read_records(name, home / PENDING_DIR, data)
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


def join(data: Data) -> None:
    by_task: dict[str, list[Served]] = defaultdict(list)
    for s in data.served:
        by_task[s.task_id].append(s)
    for rec in data.records:  # the record holds the peer's own task id
        found = by_task.get(rec.task_id, [])
        if len(found) == 1 and found[0].record is None:
            rec.served, found[0].record = found[0], rec
            rec.link.append("task_id")
    for req, s in _unique_pairs([r for r in data.requests if r.text], [s for s in data.served if s.text],
                                lambda r: r.text, lambda s: s.text, lambda r: r.ts, lambda s: s.ts, TEXT_WINDOW):
        req.served, s.request = s, req
        req.link.append("text+time")
        if s.record is not None:
            req.record, s.record.request = s.record, req
    lefts = [r for r in data.requests if r.served is None and r.record is None]
    rights = [rec for rec in data.records if rec.request is None and (rec.served is None or rec.served.request is None)]
    for req, rec in _unique_pairs(lefts, rights, lambda r: (r.home, r.peer), lambda c: (c.home, c.peer),
                                  lambda r: r.ts, lambda c: c.created_at, RECORD_WINDOW):
        req.record, rec.request = rec, req
        rec.link.append("peer+time")


# ── rows ──────────────────────────────────────────────────────────────────────
def _state(req: Optional[Request], s: Optional[Served], rec: Optional[Record]) -> str:
    if rec is not None:
        if rec.kind == "pending":
            return "open"
        return "undelivered" if rec.kind == "undelivered" else short_state(rec.result_state)
    if s is not None:
        if s.reply_ts is None:
            return "no-reply"
        return "failed" if s.reply.startswith(FAILURE_MARKERS) else "replied"
    return "sent"


def _row(req: Optional[Request], s: Optional[Served], rec: Optional[Record]) -> dict:
    start = req.ts if req else s.ts if s else rec.created_at
    if req:
        caller, peer = req.home, req.peer
    elif rec:
        caller, peer = rec.home, rec.peer
    else:
        caller, peer = s.caller, s.home
    state = _state(req, s, rec)
    end = s.reply_ts if s and s.reply_ts is not None else rec.delivered_at if rec else None
    error = ""
    if state not in OK_STATES:
        error = (s.reply if s and s.reply_ts is not None else "") or (rec.result_text if rec else "")
    sources = ([{"kind": "request", "profile": clean(req.home)}] if req else []) \
        + ([{"kind": "served", "profile": clean(s.home)}] if s else []) \
        + ([{"kind": rec.kind, "profile": clean(rec.home)}] if rec else [])
    links = (req.link if req else []) + (rec.link if rec else [])
    return {
        "start": datetime.fromtimestamp(start).astimezone().isoformat(timespec="seconds"),
        "start_ts": round(start, 3),
        "caller": clean(caller, 64), "peer": clean(peer, 64),
        "mode": "async" if rec else "-",
        "state": state,
        "duration_s": round(end - start, 3) if end is not None and end >= start else None,
        "request": clean(req.text if req else s.text if s else ""),
        "error": clean(error, 300) or None,
        "task_id": clean(s.task_id if s else rec.task_id if rec else "", 128) or None,
        "rpc_id": clean(req.rpc_id, 128) if req else None,
        "context_id": clean(rec.context_id, 128) if rec and rec.context_id else None,
        "link": sorted(set(links)),
        "sources": sources,
    }


def build_rows(data: Data) -> list[dict]:
    rows, used_served, used_records = [], set(), set()
    for req in data.requests:
        s = req.served or (req.record.served if req.record else None)
        rec = req.record or (s.record if s else None)
        used_served.add(id(s))
        used_records.add(id(rec))
        rows.append(_row(req, s, rec))
    for s in data.served:
        if id(s) not in used_served:
            used_records.add(id(s.record))
            rows.append(_row(None, s, s.record))
    rows.extend(_row(None, None, rec) for rec in data.records if id(rec) not in used_records)
    for home, peer, ts, text in data.refused:
        row = _row(Request(home, peer, "", ts, text), None, None)
        row.update(state="refused", rpc_id=None)
        rows.append(row)
    rows.sort(key=lambda r: r["start_ts"], reverse=True)
    return rows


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
        if args.problems and row["state"] in OK_STATES:
            continue
        out.append(row)
    return out


def summarize(matching: list[dict], shown: int, data: Data, args, now: float) -> dict:
    pairs: dict = defaultdict(lambda: {"count": 0, "problems": 0, "durations": []})
    for row in matching:
        p = pairs[(row["caller"], row["peer"])]
        p["count"] += 1
        p["problems"] += row["state"] not in OK_STATES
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
        "problems": sum(r["state"] not in OK_STATES for r in matching),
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
    w_state = max([5] + [len(r["state"]) for r in rows])

    def cut(text: str, width: int) -> str:
        return text if len(text) <= width else text[:width - 1] + "…"

    line = f"{{:19}}  {{:{w_caller}}}  {{:{w_peer}}}  {{:5}}  {{:{w_state}}}  {{:>8}}  {{}}"
    print(line.format("START", "CALLER", "PEER", "MODE", "STATE", "DURATION", "REQUEST"), file=out)
    for r in rows:
        print(line.format(_local(r["start_ts"]), cut(r["caller"], w_caller), cut(r["peer"], w_peer), r["mode"],
                          r["state"], fmt_duration(r["duration_s"]), cut(r["request"], 70) or "-"), file=out)
        if r["error"]:
            print(f"{'':19}  error: {cut(r['error'], 100)}", file=out)
    since = f", since {_local(args.since)}" if args.since is not None else ""
    print("", file=out)
    print(f"{summary['shown']} tasks shown of {summary['matching']} matching{since} "
          f"({summary['homes_read']} profiles read under {clean(str(root))})", file=out)
    if summary["states"]:
        print("States: " + ", ".join(f"{k} {v}" for k, v in summary["states"].items())
              + f"; problems {summary['problems']}; duration median {fmt_duration(summary['median_duration_s'])}, "
              f"max {fmt_duration(summary['max_duration_s'])}", file=out)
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
