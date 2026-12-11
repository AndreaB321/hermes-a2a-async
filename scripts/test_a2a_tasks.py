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
ROW_FIELDS = {"start", "start_ts", "caller", "peer", "mode", "state", "duration_s", "request", "error",
              "task_id", "rpc_id", "context_id", "link", "sources"}
SUMMARY_FIELDS = {"shown", "matching", "states", "problems", "median_duration_s", "max_duration_s", "pairs",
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

    def test_failure_marker_reply_is_failed_with_error(self):
        t = self.now - 100
        self.root.audit("beta", line(t, "inbound", "alpha", "task-f", "slow job"),
                        line(t + 300, "outbound", "alpha", "task-f", "[agent did not reply in time]"))
        row = self.root.json()["rows"][0]
        self.assertEqual((row["caller"], row["peer"], row["state"]), ("alpha", "beta", "failed"))
        self.assertEqual(row["error"], "[agent did not reply in time]")
        self.assertIn("error: [agent did not reply in time]", self.root.run().stdout)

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
