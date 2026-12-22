#!/usr/bin/env python3
"""Tests for a2a_tasks.py: synthetic Hermes roots in a temp dir, the script run as a subprocess.

Run: python3 scripts/test_a2a_tasks.py"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "a2a_tasks.py"
ROW_FIELDS = {"key", "start", "start_ts", "caller", "peer", "mode", "state", "duration_s", "request", "error",
              "task_id", "rpc_id", "context_id", "message_id", "resumed", "notes", "link", "sources", "problem", "question", "progress",
              "session", "session_profile", "delivery", "turn", "turn_limit"}
SUMMARY_FIELDS = {"shown", "matching", "states", "problems", "questions", "unknown", "median_duration_s", "max_duration_s", "pairs",
                  "open", "homes_read", "skipped", "skipped_by_reason"}


def _env() -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_") and k != "HERMES_ROOT"}
    env.update(TZ="UTC", PYTHONDONTWRITEBYTECODE="1", PYTHONIOENCODING="utf-8")
    return env


class Root:
    """A synthetic Hermes root: ``default`` is the root itself, other profiles under profiles/."""

    def __init__(self, base: Path):
        self.path = base / "root"
        self.path.mkdir()

    def home(self, profile: str) -> Path:
        home = self.path if profile == "default" else self.path / "profiles" / profile
        home.mkdir(parents=True, exist_ok=True)
        return home

    def audit(self, profile: str, *lines) -> None:
        with (self.home(profile) / "a2a_audit.jsonl").open("a", encoding="utf-8") as fh:
            for line in lines:
                fh.write((line if isinstance(line, str) else json.dumps(line)) + "\n")

    def record(self, profile: str, name: str, rec: dict) -> None:
        d = self.home(profile) / "a2a_pending"
        d.mkdir(exist_ok=True)
        (d / name).write_text(json.dumps(rec), encoding="utf-8")

    def run(self, *args: str):
        proc = subprocess.run([sys.executable, str(SCRIPT), "--root", str(self.path), *args],
                              capture_output=True, text=True, env=_env(), timeout=120)
        return proc

    def json(self, *args: str) -> dict:
        proc = self.run("--json", *args)
        assert proc.returncode == 0 and not proc.stderr, proc.stderr
        return json.loads(proc.stdout)


def line(ts, direction, peer, task_id, summary):
    return {"ts": ts, "direction": direction, "peer": peer, "task_id": task_id, "summary": summary}


def ev(ts, direction, peer, task_id, summary, event, **fields):
    """An audit line as the plugin writes it now: the event and its optional join fields."""
    return dict(line(ts, direction, peer, task_id, summary), event=event, **fields)


class A2aTasksTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="a2a-tasks-test-"))
        self.root = Root(self.tmp)
        self.now = time.time()

    def tearDown(self):
        for p in self.tmp.rglob("*"):
            p.chmod(0o700)
        shutil.rmtree(self.tmp)

    # ── pairing ──────────────────────────────────────────────────────────
    def test_blocking_exchange_is_one_row(self):
        t = self.now - 100
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-1", "hello beta"))
        self.root.audit("beta", line(t + 0.05, "inbound", "alpha", "task-b1", "hello beta"),
                        line(t + 5, "outbound", "alpha", "task-b1", "hello alpha"))
        rows = self.root.json()["rows"]
        self.assertEqual(len(rows), 1, rows)
        row = rows[0]
        self.assertEqual((row["caller"], row["peer"], row["mode"], row["state"]), ("alpha", "beta", "-", "replied"))
        self.assertAlmostEqual(row["duration_s"], 5.0, places=2)
        self.assertEqual((row["task_id"], row["rpc_id"], row["link"]), ("task-b1", "rpc-1", ["text+time"]))
        self.assertEqual([s["kind"] for s in row["sources"]], ["request", "served"])

    def test_async_exchange_with_delivered_record(self):
        t = self.now - 300
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-2", "async job"))
        self.root.audit("beta", line(t + 0.02, "inbound", "alpha", "task-b2", "async job"),
                        line(t + 60, "outbound", "alpha", "task-b2", "job result"))
        self.root.record("alpha", "k2.delivered.json", {
            "peer": "beta", "rpc_url": "http://127.0.0.1:1/", "task_id": "task-b2", "context_id": "ctx-2",
            "created_at": t + 0.1, "state": "TASK_STATE_WORKING", "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "job result"}})
        rows = self.root.json()["rows"]
        self.assertEqual(len(rows), 1, rows)
        row = rows[0]
        self.assertEqual((row["caller"], row["peer"], row["mode"], row["state"]), ("alpha", "beta", "async", "completed"))
        self.assertAlmostEqual(row["duration_s"], 60.0, places=2)
        self.assertEqual(row["link"], ["task_id", "text+time"])
        self.assertEqual(row["context_id"], "ctx-2")
        self.assertEqual([s["kind"] for s in row["sources"]], ["request", "served", "delivered"])

    def test_record_joins_request_to_remote_peer_by_peer_and_time(self):
        t = self.now - 50
        self.root.audit("alpha", line(t, "outbound", "remote-peer", "rpc-r", "far away job"))
        self.root.record("alpha", "kr.json", {"peer": "remote-peer", "task_id": "t-r", "context_id": "c",
                                              "created_at": t + 1, "state": "TASK_STATE_WORKING"})
        rows = self.root.json()["rows"]
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual((rows[0]["state"], rows[0]["mode"], rows[0]["request"], rows[0]["link"]),
                         ("open", "async", "far away job", ["peer+time"]))

    def test_identical_requests_to_two_peers_are_not_guessed(self):
        t = self.now - 100
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-a", "status?"),
                        line(t + 0.01, "outbound", "gamma", "rpc-b", "status?"))
        self.root.audit("beta", line(t + 0.05, "inbound", "alpha", "task-x", "status?"),
                        line(t + 2, "outbound", "alpha", "task-x", "fine"))
        rows = self.root.json()["rows"]
        self.assertEqual(sorted(r["state"] for r in rows), ["replied", "sent", "sent"], rows)
        self.assertTrue(all(r["link"] == [] for r in rows))

    def test_request_without_reply_line(self):
        t = self.now - 100
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-3", "never answered"))
        self.root.audit("beta", line(t + 0.01, "inbound", "alpha", "task-b3", "never answered"))
        self.root.audit("alpha", line(t + 10, "outbound", "far-peer", "rpc-4", "no peer line"))
        rows = {r["request"]: r for r in self.root.json()["rows"]}
        self.assertEqual(rows["never answered"]["state"], "no-reply")
        self.assertIsNone(rows["never answered"]["duration_s"])
        self.assertEqual(rows["no peer line"]["state"], "sent")
        problems = self.root.json("--problems")["rows"]
        self.assertEqual([r["request"] for r in problems], ["never answered"])

    def test_sent_is_an_unknown_outcome_not_a_problem(self):
        t = self.now - 100
        self.root.audit("alpha", line(t, "outbound", "far-peer", "rpc-s1", "no peer line one"),
                        line(t + 1, "outbound", "far-peer", "rpc-s2", "no peer line two"),
                        line(t + 2, "outbound", "beta", "rpc-n", "never answered"))
        self.root.audit("beta", line(t + 2.01, "inbound", "alpha", "task-n", "never answered"),
                        line(t + 3, "inbound", "gamma", "task-ok", "fine job"),
                        line(t + 4, "outbound", "gamma", "task-ok", "done"))
        s = self.root.json()["summary"]
        self.assertEqual(s["states"], {"sent": 2, "no-reply": 1, "replied": 1})
        self.assertEqual((s["problems"], s["unknown"]), (1, 2))
        self.assertEqual({(p["caller"], p["peer"]): (p["count"], p["problems"]) for p in s["pairs"]},
                         {("alpha", "far-peer"): (2, 0), ("alpha", "beta"): (1, 1), ("gamma", "beta"): (1, 0)})
        self.assertEqual(self.root.json("--problems")["summary"]["unknown"], 0)
        sent = self.root.json("--state", "sent")
        self.assertEqual(sorted(r["request"] for r in sent["rows"]), ["no peer line one", "no peer line two"])
        self.assertEqual((sent["summary"]["unknown"], sent["summary"]["problems"]), (2, 0))
        self.assertIn("; problems 1; open questions 0; unknown outcome 2; ", self.root.run().stdout)

    def test_failure_marker_reply_is_failed_with_error(self):
        t = self.now - 100
        self.root.audit("beta", line(t, "inbound", "alpha", "task-f", "slow job"),
                        line(t + 300, "outbound", "alpha", "task-f", "[agent did not reply in time]"))
        row = self.root.json()["rows"][0]
        self.assertEqual((row["caller"], row["peer"], row["state"]), ("alpha", "beta", "failed"))
        self.assertEqual(row["error"], "[agent did not reply in time]")
        self.assertIn("error: [agent did not reply in time]", self.root.run().stdout)

    # ── questions, turns, chats, progress ────────────────────────────────
    def ask(self, at, n, ctx, caller="alpha", peer="beta", state="TASK_STATE_INPUT_REQUIRED", text="Which disk?"):
        """One call of ``caller`` in conversation ``ctx`` that ``peer`` ends in ``state``."""
        self.root.audit(caller, ev(at, "outbound", peer, f"rpc-{n}", f"call {n}", "request", message_id=f"m-{n}",
                                   context_id=ctx, mode="blocking", session=f"chat-{n}"))
        self.root.audit(peer, ev(at + 0.1, "inbound", caller, f"task-{n}", f"call {n}", "request", message_id=f"m-{n}",
                                 context_id=ctx, mode="blocking", turn=f"{n}/15"),
                        ev(at + 4, "outbound", caller, f"task-{n}", text, "reply", context_id=ctx, state=state))

    def test_a_question_is_no_problem_and_is_answered_by_the_next_call_of_its_conversation(self):
        t = self.now - 1000
        self.ask(t, 1, "ctx-a")
        self.ask(t + 60, 2, "ctx-a", state="TASK_STATE_COMPLETED", text="sda, then")
        self.ask(t + 100, 3, "ctx-b")
        self.ask(t + 160, 4, "ctx-c", state="TASK_STATE_COMPLETED")  # another conversation answers nothing
        self.ask(t + 200, 5, "ctx-b", caller="gamma", state="TASK_STATE_COMPLETED")  # nor another caller
        doc = self.root.json()
        rows = {r["request"]: r for r in doc["rows"]}
        self.assertEqual({k: (r["state"], r["problem"], r["question"]) for k, r in rows.items()}, {
            "call 1": ("input-required", False, "answered"), "call 2": ("completed", False, None),
            "call 3": ("input-required", False, "open"), "call 4": ("completed", False, None),
            "call 5": ("completed", False, None)})
        self.assertEqual(rows["call 3"]["error"], "Which disk?")
        self.assertEqual((doc["summary"]["problems"], doc["summary"]["questions"]), (0, 1))
        self.assertEqual([r["request"] for r in self.root.json("--problems")["rows"]], ["call 3"])
        out = self.root.run().stdout
        self.assertIn("  question: Which disk?", out)
        self.assertIn("; problems 0; open questions 1; ", out)

    def test_a_call_made_before_the_question_or_refused_answers_nothing(self):
        t = self.now - 1000
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-l", "long job", "request", message_id="m-l", context_id="c"),
                        ev(t + 20, "outbound", "beta", "rpc-e", "and?", "request", message_id="m-e", context_id="c"))
        self.root.audit("beta", ev(t + 0.1, "inbound", "alpha", "task-l", "long job", "request", message_id="m-l", context_id="c"),
                        ev(t + 20.1, "inbound", "alpha", "task-e", "and?", "request", message_id="m-e", context_id="c"),
                        ev(t + 25, "outbound", "alpha", "task-e", "busy", "reply", context_id="c", state="TASK_STATE_COMPLETED"),
                        ev(t + 300, "outbound", "alpha", "task-l", "Which disk?", "reply", context_id="c",
                           state="TASK_STATE_INPUT_REQUIRED"))
        question = lambda: {r["request"]: r["question"] for r in self.root.json()["rows"]}["long job"]
        self.assertEqual(question(), "open")
        self.ask(t + 400, 7, "c", state="TASK_STATE_REJECTED", text="context busy")
        self.assertEqual(question(), "open")
        self.ask(t + 500, 8, "c", state="TASK_STATE_COMPLETED")
        self.assertEqual(question(), "answered")

    def test_a_question_of_a_peer_whose_log_is_elsewhere(self):
        t = self.now - 1000
        def call(at, n, end, state, text=""):
            self.root.audit("alpha", ev(at, "outbound", "far", f"rpc-{n}", f"call {n}", "request", context_id="c"),
                            ev(end, "outbound", "far", f"task-{n}", text, "outcome", rpc_id=f"rpc-{n}", state=state, context_id="c"))
        question = lambda: {r["request"]: r["question"] for r in self.root.json()["rows"]}["call 1"]
        call(t, 1, t + 300, "TASK_STATE_INPUT_REQUIRED", "Which disk?")
        call(t + 20, 2, t + 25, "TASK_STATE_COMPLETED")  # before the question came
        self.assertEqual(question(), "open")
        call(t + 400, 3, t + 401, "error", "connection refused")
        self.assertEqual(question(), "open")
        call(t + 500, 4, t + 510, "TASK_STATE_COMPLETED")
        self.assertEqual(question(), "answered")

    def test_what_happens_next_to_a_result_not_delivered(self):
        for name, platform, suffix in (("l", "local", ".json"), ("t", "telegram", ".json"), ("g", "local", ".json.failed")):
            self.root.record("alpha", name + suffix, {
                "peer": "far", "task_id": name, "created_at": self.now - 900, "refused_since": self.now - 800, "attempts": 20,
                "origin": {"platform": platform, "chat_id": "c1"}, "result": {"state": "TASK_STATE_COMPLETED", "text": "ok"}})
        self.assertEqual({r["task_id"]: (r["state"], r["delivery"]) for r in self.root.json()["rows"]},
                         {"l": ("undelivered", "chat"), "t": ("undelivered", "retry"),
                          "g": ("undelivered", "given-up")})

    def test_turn_and_chat_of_a_call(self):
        t = self.now - 500
        self.ask(t, 6, "ctx-a", state="TASK_STATE_COMPLETED")
        self.root.audit("beta", ev(t + 50, "inbound", "alpha", "task-x", "Anti-loop protection", "refused",
                                   context_id="ctx-a", state="rejected", turn="16/15"),
                        ev(t + 60, "inbound", "alpha", "task-y", "odd turn", "request", turn="six of 15"))
        self.root.record("alpha", "k.json", {"peer": "far", "task_id": "t-far", "created_at": t + 70,
                                             "origin": {"platform": "local", "chat_id": "chat-rec"},
                                             "progress": "reading\nthe logs\x1b[2J", "progress_at": t + 80})
        self.root.record("alpha", "k2.json", {"peer": "far", "task_id": "t-tg", "created_at": t + 75,
                                              "origin": {"platform": "telegram", "chat_id": "4711"}})
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual({k: (r["turn"], r["turn_limit"], r["session"], r["session_profile"]) for k, r in rows.items()}, {
            "task-6": (6, 15, "chat-6", "alpha"), "task-x": (16, 15, None, None), "task-y": (None, None, None, None),
            "t-far": (None, None, "chat-rec", "alpha"), "t-tg": (None, None, None, "alpha")})
        self.assertEqual({k: r["progress"] for k, r in rows.items() if r["progress"]}, {"t-far": "reading the logs"})

    def test_the_progress_of_a_finished_call_is_not_shown(self):
        self.root.record("alpha", "k.delivered.json", {
            "peer": "far", "task_id": "t-1", "created_at": self.now - 60, "delivered_at": self.now - 5,
            "progress": "reading the logs", "result": {"state": "TASK_STATE_COMPLETED", "text": "done"}})
        self.assertIsNone(self.root.json()["rows"][0]["progress"])

    def test_a_block_of_text_keeps_its_lines_and_loses_its_escapes(self):
        sys.path.insert(0, str(SCRIPT.parent))
        try:
            import a2a_tasks
        finally:
            sys.path.remove(str(SCRIPT.parent))
        text = "# Title\r\n\n\n\n- one\x1b[31m\n  - two\x07\n" + " " * 40 + "deep\u2028end\n"
        self.assertEqual(a2a_tasks.clean_block(text), "# Title\n\n- one\n  - two\n" + " " * 12 + "deep\nend")
        self.assertEqual(a2a_tasks.clean_block("a\n" * 50, 10), "a\na\na\na\na…")
        self.assertEqual(a2a_tasks.clean_block(None), "")

    def test_refused_file(self):
        self.root.audit("alpha", line(self.now - 5, "outbound", "beta", "", "file refused (credentials): /x/.env"))
        row = self.root.json()["rows"][0]
        self.assertEqual((row["caller"], row["peer"], row["state"]), ("alpha", "beta", "refused"))
        self.assertIn("file refused", row["request"])

    def test_pending_record_is_open_with_age(self):
        t = self.now - 600
        self.root.audit("beta", line(t + 0.5, "inbound", "alpha", "task-b4", "long job"))
        self.root.record("alpha", "k4.json", {"peer": "beta", "task_id": "task-b4", "context_id": "c4",
                                              "created_at": t + 1, "state": "TASK_STATE_WORKING"})
        doc = self.root.json()
        self.assertEqual(len(doc["rows"]), 1, doc["rows"])
        row = doc["rows"][0]
        self.assertEqual((row["caller"], row["peer"], row["mode"], row["state"], row["request"]),
                         ("alpha", "beta", "async", "open", "long job"))
        [open_task] = doc["summary"]["open"]
        self.assertEqual((open_task["caller"], open_task["peer"], open_task["task_id"]), ("alpha", "beta", "task-b4"))
        self.assertAlmostEqual(open_task["age_s"], 599, delta=30)
        out = self.root.run().stdout
        self.assertIn("Open now (a2a_pending): 1", out)
        self.assertIn("alpha -> beta  age 9m", out)

    def test_delivered_lost_and_undelivered_records(self):
        self.root.record("alpha", "k5.delivered.json", {
            "peer": "beta", "task_id": "t5", "created_at": self.now - 50, "delivered_at": self.now - 40,
            "result": {"state": "lost", "text": "lost: peer unreachable."}})
        self.root.record("alpha", "k6.json.failed", {
            "peer": "beta", "task_id": "t6", "created_at": self.now - 30, "attempts": 20,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "never injected"}})
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual((rows["t5"]["state"], rows["t5"]["error"]), ("lost", "lost: peer unreachable."))
        self.assertAlmostEqual(rows["t5"]["duration_s"], 10, delta=0.01)
        self.assertEqual(rows["t6"]["state"], "undelivered")

    def test_a_reply_the_caller_never_got_is_undelivered_not_the_state_of_the_reply(self):
        t = self.now - 100
        self.root.audit("beta", *(line for tid in ("t7", "t8", "t9") for line in (
            ev(t, "inbound", "alpha", tid, "which site?", "request", message_id=f"m-{tid}", mode="async"),
            ev(t + 5, "outbound", "alpha", tid, "the kitchen", "reply", state="TASK_STATE_COMPLETED"))))
        result = {"state": "TASK_STATE_COMPLETED", "text": "the kitchen"}
        base = {"peer": "beta", "created_at": t, "result": result}
        self.root.record("alpha", "k7.json", {**base, "task_id": "t7", "attempts": 20, "refused_since": t + 5})
        self.root.record("alpha", "k8.json.failed", {**base, "task_id": "t8", "attempts": 20})
        self.root.record("alpha", "k9.json", {**base, "task_id": "t9"})  # not refused: on its way
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual([rows[k]["state"] for k in ("t7", "t8", "t9")], ["undelivered", "undelivered", "completed"])
        self.assertAlmostEqual(rows["t7"]["duration_s"], 5, delta=0.01)

    # ── audit lines with event and join fields ───────────────────────────
    def test_identical_requests_join_exactly_by_message_id(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-1", "status?", "request", message_id="m-1",
                                    mode="blocking", context_id="c-1"),
                        ev(t + 0.5, "outbound", "beta", "rpc-2", "status?", "request", message_id="m-2",
                           mode="blocking", context_id="c-2"))
        self.root.audit("beta", ev(t + 0.6, "inbound", "alpha", "task-2", "status?", "request", message_id="m-2",
                                   mode="blocking", context_id="c-2"),
                        ev(t + 0.7, "inbound", "alpha", "task-1", "status?", "request", message_id="m-1",
                           mode="blocking", context_id="c-1"),
                        ev(t + 3, "outbound", "alpha", "task-1", "one", "reply", state="TASK_STATE_COMPLETED"),
                        ev(t + 4, "outbound", "alpha", "task-2", "two", "reply", state="TASK_STATE_COMPLETED"))
        rows = {r["rpc_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual(len(rows), 2, rows)
        self.assertEqual({k: (r["task_id"], r["message_id"], r["context_id"], r["link"]) for k, r in rows.items()},
                         {"rpc-1": ("task-1", "m-1", "c-1", ["message_id"]),
                          "rpc-2": ("task-2", "m-2", "c-2", ["message_id"])})
        self.assertAlmostEqual(rows["rpc-1"]["duration_s"], 3.0, places=2)
        self.assertEqual({(r["state"], r["mode"]) for r in rows.values()}, {("completed", "blocking")})

    def test_join_through_rpc_id_to_peer_task_id(self):
        t = self.now - 900
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-9", "async job", "request", message_id="m-9",
                                    mode="async", context_id="c-9"),
                        ev(t + 1, "outbound", "beta", "task-9", "", "outcome", rpc_id="rpc-9",
                           state="TASK_STATE_WORKING", mode="async", context_id="c-9"),
                        ev(t + 2, "outbound", "far-peer", "rpc-10", "far job", "request", message_id="m-10",
                           mode="async"),
                        ev(t + 3, "outbound", "far-peer", "t-far", "", "outcome", rpc_id="rpc-10",
                           state="TASK_STATE_SUBMITTED", mode="async"))
        self.root.audit("beta", ev(t + 0.5, "inbound", "alpha", "task-9", "async job", "request",
                                   message_id="other", mode="async", context_id="c-9"),
                        ev(t + 60, "outbound", "alpha", "task-9", "job result", "reply",
                           state="TASK_STATE_COMPLETED", context_id="c-9"))
        self.root.record("alpha", "k9.delivered.json", {
            "peer": "beta", "task_id": "task-9", "context_id": "c-9", "created_at": t + 1, "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "job result"}})
        self.root.record("alpha", "kfar.json", {"peer": "far-peer", "task_id": "t-far", "context_id": "c-far",
                                                "created_at": t + 200, "state": "TASK_STATE_WORKING"})
        rows = {r["rpc_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual(len(rows), 2, rows)
        row = rows["rpc-9"]
        self.assertEqual((row["task_id"], row["state"], row["mode"], row["link"]),
                         ("task-9", "completed", "async", ["rpc_id", "task_id"]))
        self.assertEqual([s["kind"] for s in row["sources"]], ["request", "served", "delivered"])
        self.assertAlmostEqual(row["duration_s"], 60.0, places=2)
        far = rows["rpc-10"]
        self.assertEqual((far["task_id"], far["state"], far["link"], far["context_id"]),
                         ("t-far", "open", ["rpc_id", "task_id"], "c-far"))

    def test_mode_comes_from_the_field(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "far-peer", "rpc-b", "blocking job", "request", mode="blocking"),
                        ev(t + 7, "outbound", "far-peer", "t-b", "", "outcome", rpc_id="rpc-b",
                           state="TASK_STATE_COMPLETED", mode="blocking"),
                        ev(t + 10, "outbound", "far-peer", "rpc-a", "async job", "request", mode="async"),
                        ev(t + 11, "outbound", "far-peer", "t-a", "", "outcome", rpc_id="rpc-a",
                           state="TASK_STATE_WORKING", mode="async"),
                        line(t + 20, "outbound", "far-peer", "rpc-old", "old line"))
        rows = {r["rpc_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual({k: (r["mode"], r["state"]) for k, r in rows.items()},
                         {"rpc-b": ("blocking", "completed"), "rpc-a": ("async", "working"),
                          "rpc-old": ("-", "sent")})
        self.assertAlmostEqual(rows["rpc-b"]["duration_s"], 7.0, places=2)
        self.assertIsNone(rows["rpc-a"]["duration_s"])
        out = self.root.run().stdout
        self.assertIn("  blocking  completed", out)

    def test_state_comes_from_the_reply_field(self):
        t = self.now - 100
        self.root.audit("beta", ev(t, "inbound", "alpha", "t-1", "first", "request", mode="blocking"),
                        ev(t + 1, "outbound", "alpha", "t-1", "done", "reply", state="TASK_STATE_COMPLETED"),
                        ev(t + 2, "inbound", "alpha", "t-2", "second", "request", mode="blocking"),
                        ev(t + 3, "outbound", "alpha", "t-2", "stopped by the operator", "reply",
                           state="TASK_STATE_CANCELED"),
                        ev(t + 4, "inbound", "alpha", "t-3", "third", "request", mode="async"),
                        ev(t + 5, "outbound", "alpha", "t-3", "which file?", "reply",
                           state="TASK_STATE_INPUT_REQUIRED"))
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual({k: (r["state"], r["error"]) for k, r in rows.items()},
                         {"t-1": ("completed", None), "t-2": ("canceled", "stopped by the operator"),
                          "t-3": ("input-required", "which file?")})
        self.assertEqual(self.root.json("--state", "replied")["rows"], [])

    def test_outcome_error_and_refused(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-e", "will fail", "request", mode="blocking"),
                        ev(t + 2, "outbound", "beta", "", "connection refused", "outcome", rpc_id="rpc-e",
                           state="error", mode="blocking"),
                        ev(t + 10, "outbound", "beta", "rpc-r", "odd reply", "request", mode="async"),
                        ev(t + 11, "outbound", "beta", "t-dup", "peer returned a task id that is still pending",
                           "outcome", rpc_id="rpc-r", state="refused", mode="async"))
        rows = {r["rpc_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual(len(rows), 2, rows)
        self.assertEqual((rows["rpc-e"]["state"], rows["rpc-e"]["error"]), ("failed", "connection refused"))
        self.assertAlmostEqual(rows["rpc-e"]["duration_s"], 2.0, places=2)
        self.assertEqual((rows["rpc-r"]["state"], rows["rpc-r"]["error"]),
                         ("refused", "peer returned a task id that is still pending"))
        out = self.root.run().stdout
        self.assertIn("error: connection refused", out)
        self.assertEqual([r["rpc_id"] for r in self.root.json("--problems")["rows"]], ["rpc-r", "rpc-e"])

    def test_resumed_flag_and_failed_not_resumed(self):
        t = self.now - 100
        self.root.audit("beta", ev(t, "inbound", "alpha", "t-r1", "long job", "request", mode="async"),
                        ev(t + 10, "inbound", "alpha", "t-r1", "resumed after a gateway restart", "resume",
                           state="TASK_STATE_WORKING"),
                        ev(t + 20, "outbound", "alpha", "t-r1", "done", "reply", state="TASK_STATE_COMPLETED"),
                        ev(t + 30, "inbound", "alpha", "t-r2", "other job", "request", mode="async"),
                        ev(t + 40, "inbound", "alpha", "t-r2", "not resumed (busy): failed as interrupted",
                           "resume", state="TASK_STATE_FAILED"),
                        ev(t + 50, "inbound", "alpha", "t-r3", "plain job", "request", mode="async"))
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual(len(rows), 3, rows)
        self.assertEqual({k: (r["state"], r["resumed"], r["error"]) for k, r in rows.items()},
                         {"t-r1": ("completed", True, None),
                          "t-r2": ("failed", True, "not resumed (busy): failed as interrupted"),
                          "t-r3": ("no-reply", False, None)})
        out = self.root.run().stdout
        self.assertIn(" completed* ", out)
        self.assertIn(" failed* ", out)
        self.assertIn("Resumed after a gateway restart (state marked *): 2 of the rows shown", out)

    def test_chain_lines_are_notes_not_rows(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-c", "chained job", "request", mode="async"),
                        ev(t + 1, "outbound", "beta", "t-c", "", "outcome", rpc_id="rpc-c",
                           state="TASK_STATE_WORKING", mode="async"),
                        ev(t + 5, "outbound", "beta", "t-c", "the waiting turn ended", "chain", state="canceled"),
                        ev(t + 6, "outbound", "beta", "t-other", "no row for this", "chain", state="canceled"),
                        ev(t + 7, "outbound", "beta", "t-c", "bookkeeping", "chain", state="TASK_STATE_WORKING"))
        self.root.record("alpha", "kc.json", {"peer": "beta", "task_id": "t-c", "created_at": t + 1,
                                              "state": "TASK_STATE_WORKING"})
        rows = self.root.json()["rows"]
        self.assertEqual(len(rows), 1, rows)
        self.assertEqual((rows[0]["task_id"], rows[0]["state"], rows[0]["notes"]),
                         ("t-c", "open", ["canceled: the waiting turn ended"]))
        self.assertIn("note: canceled: the waiting turn ended", self.root.run().stdout)

    def test_agent_field_names_the_peer_of_a_serving_side_row(self):
        t = self.now - 100
        self.root.audit("beta", ev(t, "inbound", "remote", "t-g", "for gamma", "request", agent="gamma"),
                        ev(t + 1, "inbound", "remote", "t-b", "for beta", "request"))
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual({k: (r["caller"], r["peer"]) for k, r in rows.items()},
                         {"t-g": ("remote", "gamma"), "t-b": ("remote", "beta")})
        self.assertEqual([r["task_id"] for r in self.root.json("--peer", "gamma")["rows"]], ["t-g"])

    def test_old_and_new_lines_in_one_log(self):
        t = self.now - 100
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-old", "same text"),
                        ev(t + 40, "outbound", "beta", "rpc-new", "same text", "request", message_id="m-n",
                           mode="blocking"))
        self.root.audit("beta", line(t + 0.1, "inbound", "alpha", "t-old", "same text"),
                        line(t + 2, "outbound", "alpha", "t-old", "old reply"),
                        ev(t + 40.1, "inbound", "alpha", "t-new", "same text", "request", message_id="m-n"),
                        ev(t + 41, "outbound", "alpha", "t-new", "new reply", "reply", state="TASK_STATE_COMPLETED"),
                        line(t + 50, "inbound", "alpha", "t-lone", "same text"),
                        ev(t + 60, "inbound", "alpha", "t-rej", "Empty task — nothing to do.", "refused",
                           state="rejected"))
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertEqual(len(rows), 4, rows)
        self.assertEqual({k: (r["state"], r["link"], r["rpc_id"]) for k, r in rows.items()},
                         {"t-old": ("replied", ["text+time"], "rpc-old"),
                          "t-new": ("completed", ["message_id"], "rpc-new"),
                          "t-lone": ("no-reply", [], None),
                          "t-rej": ("rejected", [], None)})
        self.assertEqual((rows["t-rej"]["request"], rows["t-rej"]["error"]), ("", "Empty task — nothing to do."))
        self.assertEqual(self.root.json()["summary"]["skipped"], 0)

    def test_hostile_join_fields_are_sanitised(self):
        t = self.now - 100
        mid = "m\x1b[31m-1\n"
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-h", "hostile", "request", message_id=mid,
                                    mode="\x1b[5mblink"))
        self.root.audit("beta", ev(t + 0.1, "inbound", "alpha", "t-h", "hostile", "request", message_id=mid,
                                   agent="ga\x1b]0;x\x07mma", context_id="c\x9b2J-h"),
                        ev(t + 1, "outbound", "alpha", "t-h", "boom\x1b[2J", "reply",
                           state="\x1b[2JTASK_STATE_EXPLODED"),
                        ev(t + 2, "inbound", "remote", "t-a", "agent row", "request", agent="de\x1b[1mlta\u202e"),
                        ev(t + 3, "inbound", "alpha", "t-h", "x\x1b[31m", "chain", state="TASK_STATE_FAILED"),
                        ev(t + 4, "inbound", "alpha", "t-x", "x", "\x1b[2Jodd-event"))
        proc = self.root.run()
        self.assertEqual((proc.returncode, proc.stderr), (0, ""))
        for ch in ("\x1b", "\x9b", "\x07", "\u202e"):
            self.assertNotIn(ch, proc.stdout)
        doc = self.root.json()
        rows = {r["task_id"]: r for r in doc["rows"]}
        self.assertEqual(len(rows), 2, rows)
        row = rows["t-h"]
        self.assertEqual((row["message_id"], row["mode"], row["state"], row["error"], row["context_id"], row["link"]),
                         ("m-1", "-", "unknown", "boom", "c-h", ["message_id"]))
        self.assertEqual(row["notes"], ["failed: x"])
        self.assertEqual(rows["t-a"]["peer"], "delta")
        self.assertEqual(doc["summary"]["skipped_by_reason"], {"unknown event": 1})

    def test_json_keys_of_new_and_old_rows(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-j", "new", "request", message_id="m-j",
                                    mode="async", context_id="c-j"))
        self.root.audit("beta", ev(t + 0.1, "inbound", "alpha", "t-j", "new", "request", message_id="m-j",
                                   mode="async", context_id="c-j"),
                        ev(t + 1, "inbound", "alpha", "t-j", "resumed after a gateway restart", "resume",
                           state="TASK_STATE_WORKING"),
                        line(t + 5, "inbound", "alpha", "t-o", "old"))
        rows = {r["task_id"]: r for r in self.root.json()["rows"]}
        self.assertTrue(all(set(r) == ROW_FIELDS for r in rows.values()))
        self.assertEqual({k: (r["message_id"], r["context_id"], r["mode"], r["resumed"], r["notes"])
                          for k, r in rows.items()},
                         {"t-j": ("m-j", "c-j", "async", True, []), "t-o": (None, None, "-", False, [])})

    def test_row_keys_are_unique_and_stable(self):
        t = self.now - 100
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-k", "keyed", "request", mode="blocking"),
                        line(t + 1, "outbound", "beta", "", "file refused (credentials): /x/.env"),
                        line(t + 2, "outbound", "beta", "", "file refused (credentials): /x/.env"))
        self.root.audit("beta", ev(t + 0.5, "inbound", "remote", "t-s", "served only", "request"))
        self.root.record("alpha", "kk.json", {"peer": "far-peer", "task_id": "t-p", "created_at": t + 3})
        first = [r["key"] for r in self.root.json()["rows"]]
        self.assertEqual(sorted(first), ["pending|alpha|t-p", "refused|alpha|1", "refused|alpha|2",
                                         "request|alpha|rpc-k", "served|beta|t-s"])
        self.root.audit("alpha", line(t + 4, "outbound", "beta", "", "file refused (credentials): /y/.env"),
                        ev(t + 5, "outbound", "beta", "rpc-k", "same rpc id", "request"))
        second = [r["key"] for r in self.root.json()["rows"]]
        self.assertEqual(set(second) - set(first), {"refused|alpha|3", "request|alpha|rpc-k#2"})

    def test_task_events_in_order(self):
        sys.path.insert(0, str(SCRIPT.parent))
        try:
            import a2a_tasks
        finally:
            sys.path.remove(str(SCRIPT.parent))
        t = self.now - 900
        self.root.audit("alpha", ev(t, "outbound", "beta", "rpc-9", "async job", "request", mode="async"),
                        ev(t + 1, "outbound", "beta", "task-9", "", "outcome", rpc_id="rpc-9",
                           state="TASK_STATE_WORKING", mode="async"),
                        ev(t + 30, "outbound", "beta", "task-9", "sub-call ended", "chain", state="canceled"))
        self.root.audit("beta", ev(t + 0.5, "inbound", "alpha", "task-9", "async job", "request", mode="async"),
                        ev(t + 20, "inbound", "alpha", "task-9", "resumed after a gateway restart", "resume",
                           state="TASK_STATE_WORKING"),
                        ev(t + 60, "outbound", "alpha", "task-9", "x" * 500, "reply", state="TASK_STATE_FAILED"))
        self.root.record("alpha", "k9.delivered.json", {
            "peer": "beta", "task_id": "task-9", "created_at": t + 1.5, "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_FAILED", "text": "x" * 500}})
        data = a2a_tasks.load(self.root.path)
        a2a_tasks.join(data)
        [(key, req, s, rec)] = a2a_tasks.parts(data)
        self.assertEqual(key, "request|alpha|rpc-9")
        events = a2a_tasks.task_events(req, s, rec, data)
        self.assertEqual([(e["event"], e["side"], e["profile"], e["state"]) for e in events],
                         [("request", "caller", "alpha", None), ("request", "peer", "beta", None),
                          ("outcome", "caller", "alpha", "working"), ("record", "caller", "alpha", "delivered"),
                          ("resume", None, None, "working"), ("chain", None, None, "canceled"),
                          ("reply", "peer", "beta", "failed"), ("delivered", "caller", "alpha", "failed")])
        self.assertEqual(len(events[-1]["text"]), 500)
        short, full = a2a_tasks._row(key, req, s, rec, data), a2a_tasks._row(key, req, s, rec, data, full=True)
        self.assertEqual((len(short["error"]), len(full["error"])), (300, 500))

    # ── filters ──────────────────────────────────────────────────────────
    def _three_tasks(self):
        self.root.audit("beta", line(self.now - 3 * 86400, "inbound", "alpha", "t-old", "old task"),
                        line(self.now - 3 * 86400 + 1, "outbound", "alpha", "t-old", "ok"))
        self.root.audit("beta", line(self.now - 600, "inbound", "gamma", "t-mid", "middle task"),
                        line(self.now - 590, "outbound", "gamma", "t-mid", "[agent processing failed]"))
        self.root.audit("delta", line(self.now - 60, "inbound", "alpha", "t-new", "new task"))

    def test_filters(self):
        self._three_tasks()
        req = lambda *a: [r["request"] for r in self.root.json(*a)["rows"]]
        self.assertEqual(req(), ["new task", "middle task", "old task"])
        self.assertEqual(req("--since", "1h"), ["new task", "middle task"])
        old_day = time.strftime("%Y-%m-%d", time.gmtime(self.now - 2 * 86400))
        self.assertEqual(req("--since", old_day), ["new task", "middle task"])
        self.assertEqual(req("--caller", "alpha"), ["new task", "old task"])
        self.assertEqual(req("--peer", "delta"), ["new task"])
        self.assertEqual(req("--state", "failed", "--state", "no reply"), ["new task", "middle task"])
        self.assertEqual(req("--state", "replied"), ["old task"])
        self.assertEqual(req("--problems"), ["new task", "middle task"])
        doc = self.root.json("--limit", "1")
        self.assertEqual([r["request"] for r in doc["rows"]], ["new task"])
        self.assertEqual((doc["summary"]["shown"], doc["summary"]["matching"]), (1, 3))

    def test_bad_filter_values_fail_cleanly(self):
        for args in (["--state", "bogus"], ["--since", "yesterday"], ["--limit", "-1"]):
            proc = self.root.run(*args)
            self.assertEqual(proc.returncode, 2, args)
            self.assertNotIn("Traceback", proc.stderr)

    def test_json_shape_and_footer(self):
        self._three_tasks()
        doc = self.root.json()
        self.assertEqual(sorted(doc), ["generated_at", "root", "rows", "summary"])
        self.assertTrue(all(set(r) == ROW_FIELDS for r in doc["rows"]))
        s = doc["summary"]
        self.assertEqual(set(s), SUMMARY_FIELDS)
        self.assertEqual(s["states"], {"no-reply": 1, "failed": 1, "replied": 1})
        self.assertEqual(s["problems"], 2)
        self.assertEqual({(p["caller"], p["peer"]): (p["count"], p["problems"]) for p in s["pairs"]},
                         {("alpha", "beta"): (1, 0), ("gamma", "beta"): (1, 1), ("alpha", "delta"): (1, 1)})
        self.assertEqual((s["median_duration_s"], s["max_duration_s"]), (5.5, 10.0))
        out = self.root.run().stdout
        self.assertIn("3 tasks shown of 3 matching", out)
        self.assertIn("gamma -> beta: 1, 1 problems, median 10.0s, max 10.0s", out)
        self.assertIn("Skipped: 0", out)

    # ── robustness ───────────────────────────────────────────────────────
    def test_malformed_lines_are_counted_and_skipped(self):
        self.root.audit("beta", "not json", "[1, 2]", "",
                        {"ts": "yesterday", "direction": "inbound", "peer": "alpha", "task_id": "t", "summary": "x"},
                        {"ts": self.now, "direction": "inbound", "peer": "alpha"},
                        line(self.now - 9, "inbound", "alpha", "t-ok", "fine task"),
                        line(self.now - 8, "outbound", "alpha", "t-ok", "ok"))
        self.root.record("alpha", "old.json", {"peer": "beta", "task": "no task id"})
        self.root.record("alpha", "broken.json", {"x": 1})
        (self.root.home("alpha") / "a2a_pending" / "garbage.json").write_text("{", encoding="utf-8")
        proc = self.root.run()
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stderr, "")
        doc = self.root.json()
        self.assertEqual([r["request"] for r in doc["rows"]], ["fine task"])
        self.assertEqual(doc["summary"]["skipped_by_reason"], {"bad record": 3, "malformed line": 4})
        self.assertIn("Skipped: 7 (bad record 3, malformed line 4)", proc.stdout)

    @unittest.skipIf(hasattr(os, "geteuid") and os.geteuid() == 0, "root reads everything")
    def test_unreadable_audit_file_is_counted(self):
        self.root.audit("beta", line(self.now - 9, "inbound", "alpha", "t1", "hidden"))
        (self.root.home("beta") / "a2a_audit.jsonl").chmod(0)
        proc = self.root.run()
        self.assertEqual((proc.returncode, proc.stderr), (0, ""))
        self.assertIn("Skipped: 1 (unreadable file 1)", proc.stdout)

    def test_escape_sequences_are_stripped(self):
        evil = "evil\x1b[2J\x1b]0;title\x07\nFAKE ROW\r\x9b31m‮red\x00 end"
        self.root.audit("beta", line(self.now - 9, "inbound", "al\x1b[31mpha\n", "t-e", evil),
                        line(self.now - 8, "outbound", "al\x1b[31mpha\n", "t-e", "\x1b[1mboom\x1b[0m"))
        self.root.record("alpha", "k.delivered.json", {
            "peer": "be\x07ta\x1b", "task_id": "t\x07z", "created_at": self.now - 7, "delivered_at": self.now - 6,
            "result": {"state": "\x1b[31mTASK_STATE_FAILED", "text": "bad\x1b]8;;http://x\x07link"}})
        out = self.root.run().stdout
        for ch in ("\x1b", "\x9b", "\x07", "\x00", "\r", "‮"):
            self.assertNotIn(ch, out)
        self.assertIn("evil FAKE ROW red end", out)
        self.assertNotIn("\nFAKE", out)
        doc = self.root.json()
        rows = {r["task_id"]: r for r in doc["rows"]}
        self.assertEqual(rows["t-e"]["caller"], "alpha")
        self.assertEqual(rows["tz"]["peer"], "beta")
        self.assertEqual((rows["tz"]["state"], rows["tz"]["error"]), ("unknown", "badlink"))

    def test_empty_and_missing_root(self):
        proc = self.root.run()
        self.assertEqual((proc.returncode, proc.stderr), (0, ""))
        self.assertIn("0 tasks shown of 0 matching", proc.stdout)
        self.assertIn("Skipped: 0", proc.stdout)
        missing = subprocess.run([sys.executable, str(SCRIPT), "--root", str(self.tmp / "nope")],
                                 capture_output=True, text=True, env=_env(), timeout=60)
        self.assertEqual((missing.returncode, missing.stderr), (0, ""))
        self.assertIn("Skipped: 1 (unreadable home 1)", missing.stdout)

    def test_profile_without_audit_file(self):
        self.root.home("gamma")
        (self.root.home("delta") / "a2a_pending").mkdir()
        self.root.audit("beta", line(self.now - 9, "inbound", "alpha", "t1", "a task"),
                        line(self.now - 8, "outbound", "alpha", "t1", "ok"))
        doc = self.root.json()
        self.assertEqual(len(doc["rows"]), 1)
        self.assertEqual((doc["summary"]["homes_read"], doc["summary"]["skipped"]), (4, 0))

    def test_root_from_environment(self):
        self.root.audit("beta", line(self.now - 9, "inbound", "alpha", "t1", "env task"))
        env = dict(_env(), HERMES_ROOT=str(self.root.path))
        proc = subprocess.run([sys.executable, str(SCRIPT), "--json"], capture_output=True, text=True, env=env,
                              timeout=60)
        self.assertEqual([r["request"] for r in json.loads(proc.stdout)["rows"]], ["env task"])

    def test_large_audit_files_in_one_pass(self):
        n = 20000
        t = self.now - n
        with (self.root.home("alpha") / "a2a_audit.jsonl").open("w") as a, \
                (self.root.home("beta") / "a2a_audit.jsonl").open("w") as b:
            for i in range(n):
                a.write(json.dumps(line(t + i, "outbound", "beta", f"rpc-{i}", f"job {i}")) + "\n")
                b.write(json.dumps(line(t + i + 0.01, "inbound", "alpha", f"task-{i}", f"job {i}")) + "\n")
                b.write(json.dumps(line(t + i + 0.5, "outbound", "alpha", f"task-{i}", "ok")) + "\n")
        started = time.monotonic()
        doc = self.root.json("--limit", "0")
        self.assertLess(time.monotonic() - started, 30)
        self.assertEqual(doc["summary"]["matching"], n)
        self.assertEqual(doc["summary"]["states"], {"replied": n})


if __name__ == "__main__":
    unittest.main(verbosity=1)
