"""Tests for the a2a-monitor dashboard API: a synthetic Hermes root in a temp dir, the router served by
FastAPI's TestClient.

Run: ~/.hermes/hermes-agent/venv/bin/python -m pytest monitor/tests -q -p no:cacheprovider"""

import importlib.util
import json
import logging
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

API = Path(__file__).resolve().parents[1] / "a2a-monitor" / "dashboard" / "plugin_api.py"


def _load_api():
    spec = importlib.util.spec_from_file_location("a2a_monitor_plugin_api_test", API)
    module = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode, saved = True, sys.dont_write_bytecode
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = saved
    return module


plugin_api = _load_api()


def line(ts, direction, peer, task_id, summary, event=None, **fields):
    rec = {"ts": ts, "direction": direction, "peer": peer, "task_id": task_id, "summary": summary}
    if event:
        rec.update(event=event, **fields)
    return rec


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
            for item in lines:
                fh.write((item if isinstance(item, str) else json.dumps(item)) + "\n")

    def record(self, profile: str, name: str, rec: dict) -> None:
        d = self.home(profile) / "a2a_pending"
        d.mkdir(exist_ok=True)
        (d / name).write_text(json.dumps(rec), encoding="utf-8")

    def listing(self) -> dict:
        return {str(p.relative_to(self.path)): (p.stat().st_mtime_ns, p.stat().st_size)
                for p in sorted(self.path.rglob("*"))}


class MonitorApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="a2a-monitor-test-"))
        self.root = Root(self.tmp)
        self.now = time.time()
        env = {k: v for k, v in os.environ.items() if k not in ("HERMES_ROOT", "HERMES_HOME")}
        env["HERMES_ROOT"] = str(self.root.path)
        patcher = mock.patch.dict(os.environ, env, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        plugin_api._cache.update(signature=None, snapshot=None)
        app = FastAPI()
        app.include_router(plugin_api.router, prefix="/api/plugins/a2a-monitor")
        self.client = TestClient(app)

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def get(self, path: str, **params) -> dict:
        resp = self.client.get("/api/plugins/a2a-monitor" + path, params=params)
        self.assertEqual(resp.status_code, 200, resp.text)
        return resp.json()

    def traffic(self):
        """alpha -> beta: a completed blocking call and an open async task; gamma -> beta: a failure;
        alpha: a refused file; a task three days old."""
        t = self.now - 600
        self.root.audit("alpha",
                        line(t, "outbound", "beta", "rpc-1", "check the disks", "request", message_id="m-1",
                             mode="blocking"),
                        line(t + 100, "outbound", "beta", "rpc-2", "rotate the logs", "request", message_id="m-2",
                             mode="async"),
                        line(t + 101, "outbound", "beta", "task-2", "", "outcome", rpc_id="rpc-2",
                             state="TASK_STATE_WORKING", mode="async"),
                        line(t + 200, "outbound", "beta", "", "file refused (credentials): /x/.env"))
        self.root.audit("beta",
                        line(t + 0.1, "inbound", "alpha", "task-1", "check the disks", "request", message_id="m-1",
                             mode="blocking"),
                        line(t + 5, "outbound", "alpha", "task-1", "all fine", "reply", state="TASK_STATE_COMPLETED"),
                        line(t + 100.2, "inbound", "alpha", "task-2", "rotate the logs", "request", message_id="m-2",
                             mode="async"),
                        line(t + 300, "inbound", "gamma", "task-3", "draft the note", "request", mode="blocking"),
                        line(t + 330, "outbound", "gamma", "task-3", "[agent processing failed]", "reply",
                             state="TASK_STATE_FAILED"),
                        line(self.now - 3 * 86400, "inbound", "gamma", "task-old", "old job", "request"),
                        line(self.now - 3 * 86400 + 2, "outbound", "gamma", "task-old", "done", "reply",
                             state="TASK_STATE_COMPLETED"))
        self.root.record("alpha", "k2.json", {"peer": "beta", "task_id": "task-2", "created_at": t + 101,
                                              "state": "TASK_STATE_WORKING"})
        self.root.home("gamma")

    def test_tasks_payload_shape(self):
        self.traffic()
        doc = self.get("/tasks")
        self.assertEqual(set(doc), {"ok", "generated_at", "generated_ts", "root", "rows", "summary", "agents",
                                    "agent_stats", "edges", "refused_files", "version"})
        self.assertTrue(doc["ok"])
        self.assertEqual(doc["root"], str(self.root.path))
        self.assertEqual(doc["agents"], ["alpha", "beta", "gamma"])
        self.assertEqual([r["state"] for r in doc["rows"]], ["failed", "refused", "open", "completed"])
        self.assertTrue(all(r["key"] for r in doc["rows"]))
        self.assertEqual((doc["summary"]["matching"], doc["summary"]["problems"]), (4, 2))
        self.assertEqual(doc["refused_files"], 1)
        self.assertEqual(len(doc["summary"]["open"]), 1)
        self.assertEqual(len(self.get("/tasks", since="7d")["rows"]), 5)
        self.assertEqual(len(self.get("/tasks", limit="1")["rows"]), 2)  # the newest, and the open task

    def test_edges_and_open_counts(self):
        self.traffic()
        edges = {(e["caller"], e["peer"]): e for e in self.get("/tasks")["edges"]}
        self.assertEqual(set(edges), {("alpha", "beta"), ("gamma", "beta")})
        ab, gb = edges[("alpha", "beta")], edges[("gamma", "beta")]
        self.assertEqual((ab["total"], ab["open"], ab["problems"], ab["last_state"]), (3, 1, 1, "refused"))
        self.assertEqual((gb["total"], gb["open"], gb["problems"], gb["last_state"]), (1, 0, 1, "failed"))
        self.assertAlmostEqual(ab["last_start_ts"], self.now - 400, delta=1)
        self.assertTrue(ab["last_start"])

    def test_sent_counts_as_unknown_not_as_a_problem(self):
        self.traffic()
        t = self.now - 120
        self.root.audit("gamma", line(t, "outbound", "far-peer", "rpc-s1", "no peer line one"),
                        line(t + 1, "outbound", "far-peer", "rpc-s2", "no peer line two"))
        doc = self.get("/tasks")
        self.assertEqual((doc["summary"]["matching"], doc["summary"]["problems"], doc["summary"]["unknown"]), (6, 2, 2))
        edges = {(e["caller"], e["peer"]): e for e in doc["edges"]}
        self.assertEqual({k: (e["total"], e["problems"], e["unknown"]) for k, e in edges.items()},
                         {("alpha", "beta"): (3, 1, 0), ("gamma", "beta"): (1, 1, 0), ("gamma", "far-peer"): (2, 0, 2)})
        problems = self.get("/tasks", problems="1")
        self.assertEqual((problems["summary"]["unknown"], {e["peer"] for e in problems["edges"]}), (0, {"beta"}))

    def test_open_task_older_than_the_window_stays_in_view(self):
        t = self.now - 2 * 86400
        self.root.audit("beta", line(t, "inbound", "alpha", "task-x", "long job", "request", mode="async"))
        self.root.record("alpha", "kx.json", {"peer": "beta", "task_id": "task-x", "created_at": t + 1})
        doc = self.get("/tasks", since="1h")
        self.assertEqual([r["state"] for r in doc["rows"]], ["open"])
        self.assertEqual(doc["summary"]["matching"], 0)
        self.assertEqual([(e["caller"], e["peer"], e["open"], e["total"]) for e in doc["edges"]],
                         [("alpha", "beta", 1, 0)])

    def test_problems_filter(self):
        self.traffic()
        doc = self.get("/tasks", problems="1")
        self.assertEqual([r["state"] for r in doc["rows"]], ["failed", "refused"])
        self.assertEqual({(e["caller"], e["peer"]): e["total"] for e in doc["edges"]},
                         {("alpha", "beta"): 1, ("gamma", "beta"): 1})

    def test_task_detail(self):
        self.traffic()
        rows = {r["state"]: r for r in self.get("/tasks")["rows"]}
        detail = self.get("/task", key=rows["open"]["key"])
        self.assertTrue(detail["ok"])
        self.assertEqual(detail["row"]["key"], rows["open"]["key"])
        self.assertEqual([(e["event"], e["side"]) for e in detail["events"]],
                         [("request", "caller"), ("request", "peer"), ("outcome", "caller"), ("record", "caller")])
        failed = self.get("/task", key=rows["failed"]["key"])
        self.assertEqual([e["event"] for e in failed["events"]], ["request", "reply"])
        self.assertEqual(failed["row"]["error"], "[agent processing failed]")
        self.assertEqual(self.get("/task", key="request|nobody|x"), {"ok": False, "error": "NotFound"})

    def test_root_from_a_profile_home(self):
        self.traffic()
        os.environ.pop("HERMES_ROOT")
        os.environ["HERMES_HOME"] = str(self.root.path / "profiles" / "alpha")
        self.assertEqual(plugin_api.hermes_root(), self.root.path)
        doc = self.get("/tasks")
        self.assertEqual((doc["root"], len(doc["rows"])), (str(self.root.path), 4))
        os.environ["HERMES_HOME"] = str(self.root.path)
        self.assertEqual(plugin_api.hermes_root(), self.root.path)
        os.environ.pop("HERMES_HOME")
        self.assertEqual(plugin_api.hermes_root(), Path("~/.hermes").expanduser())

    def test_corrupt_lines_and_bad_parameters_do_not_fail(self):
        self.traffic()
        self.root.audit("beta", "{not json", '{"ts": "x"}', "\x00\x1b[2J")
        (self.root.home("alpha") / "a2a_pending" / "broken.json").write_text("{", encoding="utf-8")
        doc = self.get("/tasks")
        self.assertTrue(doc["ok"])
        self.assertEqual(len(doc["rows"]), 4)
        self.assertEqual(doc["summary"]["skipped_by_reason"], {"bad record": 1, "malformed line": 3})
        for params in ({"since": "yesterday"}, {"limit": "many"}, {"limit": "-1"}):
            bad = self.get("/tasks", **params)
            self.assertEqual(bad["ok"], False, params)
            self.assertIsInstance(bad["error"], str)

    def test_missing_root_is_empty_data(self):
        os.environ["HERMES_ROOT"] = str(self.tmp / "nope")
        doc = self.get("/tasks")
        self.assertEqual((doc["ok"], doc["rows"], doc["edges"], doc["agents"]), (True, [], [], []))

    def test_new_audit_line_is_seen_on_the_next_request(self):
        self.traffic()
        first = self.get("/tasks")
        self.assertEqual(len(first["rows"]), 4)
        self.root.audit("gamma", line(self.now - 1, "outbound", "alpha", "rpc-new", "a new call", "request",
                                      mode="blocking"))
        second = self.get("/tasks")
        self.assertEqual(second["rows"][0]["request"], "a new call")
        self.assertEqual(len(second["rows"]), 5)

    def test_new_record_is_seen_on_the_next_request(self):
        self.traffic()
        before = self.get("/tasks")["summary"]["open"]
        self.root.record("alpha", "fresh.json", {
            "peer": "beta", "rpc_url": "http://127.0.0.1:1/", "task_id": "task-fresh", "context_id": "ctx-f",
            "created_at": self.now - 2, "state": "TASK_STATE_WORKING"})
        after = self.get("/tasks")["summary"]["open"]
        self.assertEqual(len(after), len(before) + 1)

    def test_agent_stats(self):
        self.traffic()
        stats = {s.pop("name"): s for s in self.get("/tasks")["agent_stats"]}
        self.assertEqual(set(stats), {"alpha", "beta", "gamma"})
        self.assertEqual((stats["alpha"]["made"], stats["alpha"]["received"], stats["alpha"]["median_duration_s"]),
                         (3, 0, None))
        beta = stats["beta"]
        self.assertAlmostEqual(beta.pop("median_duration_s"), 17.5, delta=0.2)  # of 5 s and 30 s
        self.assertEqual(beta, {"made": 0, "received": 4, "problems": 2, "questions": 0, "open": 1})

    def question(self, age: float, ctx: str = "ctx-q", n: str = "q") -> None:
        """alpha asks beta in ``ctx``; beta answers with a question ``age`` seconds ago."""
        t = self.now - age
        self.root.audit("alpha", line(t - 4, "outbound", "beta", f"rpc-{n}", "clean up", "request", message_id=f"m-{n}",
                                      context_id=ctx, mode="blocking", session=f"chat-{n}"))
        self.root.audit("beta", line(t - 3.9, "inbound", "alpha", f"task-{n}", "clean up", "request",
                                     message_id=f"m-{n}", context_id=ctx, mode="blocking"),
                        line(t, "outbound", "alpha", f"task-{n}", "Which disk?", "reply", context_id=ctx,
                             state="TASK_STATE_INPUT_REQUIRED"))

    def test_a_question_counts_apart_from_the_problems(self):
        self.question(600)
        doc = self.get("/tasks")
        self.assertEqual((doc["summary"]["problems"], doc["summary"]["questions"]), (0, 1))
        self.assertEqual([(e["problems"], e["last_problem"]) for e in doc["edges"]], [(0, False)])
        key = doc["rows"][0]["key"]
        self.assertEqual(self.get("/task", key=key)["row"]["question"], "open")
        self.question(60, n="q2")
        self.assertEqual(self.get("/task", key=key)["row"]["question"], "answered")

    def test_the_same_data_is_not_sent_twice(self):
        self.traffic()
        first = self.get("/tasks")
        again = self.get("/tasks", known=first["version"])
        self.assertEqual(set(again), {"ok", "unchanged", "version", "generated_at", "generated_ts"})
        self.assertEqual((again["unchanged"], again["version"]), (True, first["version"]))
        self.assertIn("rows", self.get("/tasks", known=first["version"], problems="1"))  # another question
        self.assertIn("rows", self.get("/tasks", known="other"))
        self.root.audit("gamma", line(self.now - 1, "outbound", "alpha", "rpc-new", "a new call", "request"))
        changed = self.get("/tasks", known=first["version"])
        self.assertEqual(changed["rows"][0]["request"], "a new call")
        self.assertNotEqual(changed["version"], first["version"])

    def test_new_progress_changes_the_answer(self):
        self.traffic()
        first = self.get("/tasks")
        self.root.record("alpha", "k2.json", {"peer": "beta", "task_id": "task-2", "created_at": self.now - 499,
                                              "state": "TASK_STATE_WORKING", "progress": "reading the logs"})
        second = self.get("/tasks", known=first["version"])
        self.assertEqual([r["progress"] for r in second["rows"] if r["state"] == "open"], ["reading the logs"])

    # ── what needs a person ──────────────────────────────────────────────────
    def test_attention_lists_questions_that_wait_and_results_refused(self):
        self.question(600)
        self.question(60, ctx="ctx-new", n="new")  # the calling agent may still answer it itself
        self.question(2 * 86400, ctx="ctx-old", n="old")
        rec = {"peer": "beta", "created_at": self.now - 4000, "state": "TASK_STATE_WORKING", "attempts": 20,
               "origin": {"platform": "local", "chat_id": "chat-r"},
               "result": {"state": "TASK_STATE_COMPLETED", "text": "disk is fine"}}
        self.root.record("alpha", "held.json", {**rec, "task_id": "t-held", "refused_since": self.now - 300})
        self.root.record("alpha", "fresh.json", {**rec, "task_id": "t-fresh", "refused_since": self.now - 10})
        doc = self.get("/attention")
        self.assertEqual((doc["ok"], set(doc)), (True, {"ok", "items"}))
        items = {i["kind"]: i for i in doc["items"]}
        self.assertEqual((len(doc["items"]), set(items)), (2, {"question", "undelivered"}))
        self.assertEqual({k: items["question"][k] for k in ("caller", "peer", "text", "session", "session_profile")},
                         {"caller": "alpha", "peer": "beta", "text": "Which disk?", "session": "chat-q",
                          "session_profile": "alpha"})
        self.assertEqual([items["undelivered"][k] for k in ("key", "session", "chat_delivers")],
                         ["undelivered|alpha|t-held", "chat-r", True])

    def test_an_answered_question_needs_nobody(self):
        self.question(900)
        self.assertEqual(len(self.get("/attention")["items"]), 1)
        self.question(30, n="q2")
        self.assertEqual(self.get("/attention")["items"], [])

    def test_a_delivered_answer_keeps_its_lines_in_the_events(self):
        t = self.now - 300
        self.root.record("alpha", "md.delivered.json", {
            "peer": "beta", "task_id": "task-md", "created_at": t, "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "# Disks\n\n- sda: ok\n- sdb: \x1b[31mfull"}})
        events = self.get("/task", key="delivered|alpha|task-md")["events"]
        self.assertEqual([e["text"] for e in events if e["event"] == "delivered"], ["# Disks\n\n- sda: ok\n- sdb: full"])

    def test_a_very_long_delivered_answer_is_cut_in_the_events(self):
        t = self.now - 300
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-long", "long job"))
        self.root.record("alpha", "long.delivered.json", {
            "peer": "beta", "rpc_url": "http://127.0.0.1:1/", "task_id": "task-long", "context_id": "ctx-l",
            "created_at": t + 0.1, "state": "TASK_STATE_WORKING", "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "x" * 90000}})
        rows = [r for r in self.get("/tasks")["rows"] if r["task_id"] == "task-long"]
        self.assertEqual(len(rows), 1)
        events = self.get("/task", key=rows[0]["key"])["events"]
        delivered = [e for e in events if e["event"] == "delivered"]
        self.assertEqual(len(delivered), 1)
        self.assertEqual(len(delivered[0]["text"]), 20000)

    def test_unchanged_files_are_not_parsed_again(self):
        self.traffic()
        self.get("/tasks")
        with mock.patch.object(plugin_api.tasks, "load", side_effect=AssertionError("parsed again")):
            self.assertTrue(self.get("/tasks")["ok"])
            self.assertTrue(self.get("/task", key=self.get("/tasks")["rows"][0]["key"])["ok"])

    # ── incremental reading ──────────────────────────────────────────────────
    def payloads(self, now: float) -> list:
        """Every payload the page can ask for: three windows, with and without problems, and the detail
        of every task they show."""
        out = [plugin_api.tasks_payload(self.root.path, since, "0", problems, now)
               for since in ("1h", "24h", "7d") for problems in ("0", "1")]
        keys = sorted({r["key"] for doc in out for r in doc["rows"]})
        return out + [{key: plugin_api.task_payload(self.root.path, key) for key in keys}]

    def assert_same_as_a_full_rebuild(self) -> None:
        now = time.time()
        incremental = self.payloads(now)
        full = plugin_api._Snapshot(plugin_api.tasks.load(self.root.path))  # every line read, none dropped
        with mock.patch.object(plugin_api, "snapshot", return_value=full):
            self.assertEqual(incremental, self.payloads(now))

    def spy_parsing(self) -> list:
        """The audit lines parsed from now on."""
        parsed, real = [], plugin_api.tasks.parse_lines

        def spy(lines, *args):
            lines = list(lines)
            parsed.extend(lines)
            return real(lines, *args)
        patcher = mock.patch.object(plugin_api.tasks, "parse_lines", side_effect=spy)
        patcher.start()
        self.addCleanup(patcher.stop)
        return parsed

    def test_only_the_appended_bytes_are_parsed(self):
        self.traffic()
        self.get("/tasks")
        parsed = self.spy_parsing()
        new = [line(self.now - 2, "outbound", "alpha", "rpc-a1", "first new call", "request", mode="blocking"),
               line(self.now - 1, "outbound", "alpha", "rpc-a2", "second new call", "request", mode="blocking")]
        self.root.audit("gamma", *new)
        doc = self.get("/tasks")
        self.assertEqual([json.loads(text) for text in parsed], new)
        self.assertEqual([r["request"] for r in doc["rows"][:2]], ["second new call", "first new call"])
        parsed.clear()
        self.root.audit("beta", line(self.now - 1, "outbound", "alpha", "task-2", "rotated", "reply",
                                     state="TASK_STATE_COMPLETED"))
        self.get("/tasks")
        self.assertEqual(len(parsed), 1)
        self.assert_same_as_a_full_rebuild()

    def test_a_replaced_or_truncated_log_is_read_again(self):
        self.traffic()
        self.assertEqual(len(self.get("/tasks")["rows"]), 4)
        beta = self.root.home("beta") / "a2a_audit.jsonl"
        kept = beta.read_text(encoding="utf-8").splitlines(keepends=True)[:2]  # the completed call only
        rotated = beta.with_name("rotated.tmp")
        rotated.write_text("".join(kept), encoding="utf-8")
        os.replace(rotated, beta)  # another inode, a shorter file
        self.assertEqual({r["state"] for r in self.get("/tasks")["rows"]}, {"completed", "open", "refused"})
        self.assert_same_as_a_full_rebuild()
        alpha = self.root.home("alpha") / "a2a_audit.jsonl"
        bigger = "".join(json.dumps(line(self.now - 50 + i, "outbound", "beta", f"rpc-n{i}", f"call {i}", "request",
                                         message_id=f"m-n{i}", mode="blocking")) + "\n" for i in range(20))
        rotated.write_text(bigger, encoding="utf-8")
        self.assertGreater(len(bigger.encode()), alpha.stat().st_size)
        os.replace(rotated, alpha)  # another inode, a longer file: read from its start all the same
        doc = self.get("/tasks")
        self.assertEqual(sum(r["request"].startswith("call ") for r in doc["rows"]), 20)
        self.assertNotIn("rotate the logs", [r["request"] for r in doc["rows"]])
        self.assert_same_as_a_full_rebuild()
        with beta.open("r+", encoding="utf-8") as fh:  # the same inode, emptied and written again
            fh.truncate(0)
            fh.write(json.dumps(line(self.now - 5, "inbound", "gamma", "task-t", "after truncation", "request",
                                     mode="blocking")) + "\n")
        doc = self.get("/tasks")
        self.assertIn("after truncation", [r["request"] for r in doc["rows"]])
        self.assertNotIn("completed", {r["state"] for r in doc["rows"]})
        self.assert_same_as_a_full_rebuild()

    def test_a_partial_last_line_waits_for_its_end(self):
        self.traffic()
        before = self.get("/tasks")
        parsed = self.spy_parsing()
        text = json.dumps(line(self.now - 1, "outbound", "alpha", "rpc-p", "a late call", "request", mode="blocking"))
        with (self.root.home("gamma") / "a2a_audit.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(text[:25])
        during = self.get("/tasks")
        self.assertEqual(parsed, [])
        self.assertEqual((during["rows"], during["summary"]["skipped"]), (before["rows"], 0))
        with (self.root.home("gamma") / "a2a_audit.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(text[25:] + "\n")
        after = self.get("/tasks")
        self.assertEqual([json.loads(t) for t in parsed], [json.loads(text)])
        self.assertEqual((after["rows"][0]["request"], after["summary"]["skipped"]), ("a late call", 0))
        self.assert_same_as_a_full_rebuild()

    def test_appends_give_the_payload_of_a_full_rebuild(self):
        self.traffic()
        self.get("/tasks")
        self.assert_same_as_a_full_rebuild()
        t = self.now - 60
        steps = [
            ("alpha", [line(t, "outbound", "gamma", "rpc-9", "summarise the week", "request", message_id="m-9",
                            mode="async", context_id="ctx-9")]),
            ("gamma", [line(t + 0.2, "inbound", "alpha", "task-9", "summarise the week", "request",
                            message_id="m-9", mode="async", context_id="ctx-9"), "{not json"]),
            ("alpha", [line(t + 0.3, "outbound", "gamma", "task-9", "", "outcome", rpc_id="rpc-9",
                            state="TASK_STATE_WORKING", mode="async", context_id="ctx-9"),
                       line(t + 1, "outbound", "gamma", "", "file refused (credentials): /y/.env")]),
            ("gamma", [line(t + 20, "outbound", "alpha", "task-9", "the week in short", "reply",
                            state="TASK_STATE_COMPLETED"),
                       line(t + 21, "outbound", "alpha", "task-9", "a second reply", "reply",
                            state="TASK_STATE_COMPLETED"),
                       line(t + 22, "outbound", "beta", "task-3", "[the chain failed]", "chain",
                            state="TASK_STATE_FAILED")]),
            ("beta", [line(t + 30, "inbound", "gamma", "task-3", "draft the note again", "request")]),
        ]
        for profile, lines in steps:
            self.root.audit(profile, *lines)
            self.assert_same_as_a_full_rebuild()
        self.root.record("alpha", "k9.delivered.json", {"peer": "gamma", "task_id": "task-9", "context_id": "ctx-9",
                                                        "created_at": t + 0.4, "delivered_at": t + 25,
                                                        "result": {"state": "TASK_STATE_COMPLETED", "text": "ok"}})
        self.assert_same_as_a_full_rebuild()

    def test_lines_older_than_the_kept_window_are_dropped_unless_their_task_is_open(self):
        self.traffic()
        old = self.now - 10 * 86400
        self.root.audit("alpha",
                        line(old, "outbound", "beta", "", "file refused (credentials): /old/.env"),
                        line(old + 1, "outbound", "beta", "rpc-old", "an old call", "request", message_id="m-old",
                             mode="blocking", context_id="ctx-old"),
                        line(old + 2, "outbound", "beta", "rpc-stuck", "a stuck call", "request",
                             message_id="m-stuck", mode="async", context_id="ctx-stuck"),
                        line(old + 3, "outbound", "beta", "task-stuck", "", "outcome", rpc_id="rpc-stuck",
                             state="TASK_STATE_WORKING", mode="async", context_id="ctx-stuck"))
        self.root.audit("beta",
                        line(old + 1.1, "inbound", "alpha", "task-oldb", "an old call", "request", message_id="m-old",
                             mode="blocking", context_id="ctx-old"),
                        line(old + 9, "outbound", "alpha", "task-oldb", "old answer", "reply",
                             state="TASK_STATE_COMPLETED", context_id="ctx-old"),
                        line(old + 2.1, "inbound", "alpha", "task-stuck", "a stuck call", "request",
                             message_id="m-stuck", mode="async", context_id="ctx-stuck"))
        self.root.record("alpha", "stuck.json", {"peer": "beta", "task_id": "task-stuck", "context_id": "ctx-stuck",
                                                 "created_at": old + 3})
        self.root.audit("alpha", line(self.now - 1, "outbound", "beta", "", "file refused (credentials): /z/.env"))
        doc = self.get("/tasks", since="7d")
        kept = [ln.summary for tail in plugin_api._tails.values() for ln in tail.lines]
        self.assertNotIn("an old call", kept)
        self.assertNotIn("old answer", kept)
        self.assertEqual(kept.count("a stuck call"), 2)  # the caller's and the peer's request lines
        stuck = [r for r in doc["rows"] if r["state"] == "open" and r["task_id"] == "task-stuck"]
        self.assertEqual([(r["key"], r["request"]) for r in stuck], [("request|alpha|rpc-stuck", "a stuck call")])
        self.assertIn("refused|alpha|3", [r["key"] for r in doc["rows"]])  # numbered as by a full read
        self.assert_same_as_a_full_rebuild()

    def test_nothing_under_the_root_is_written(self):
        self.traffic()
        before = self.root.listing()
        doc = self.get("/tasks")
        self.get("/task", key=doc["rows"][0]["key"])
        self.get("/tasks", problems="1", since="7d")
        self.assertEqual(self.root.listing(), before)


def test_a_failing_load_is_logged_and_the_answer_unchanged(tmp_path, monkeypatch, caplog):
    secret = "a request text that must stay out of the log"
    monkeypatch.setenv("HERMES_ROOT", str(tmp_path))
    plugin_api._cache.update(signature=None, snapshot=None)
    plugin_api._load_tasks_module()
    app = FastAPI()
    app.include_router(plugin_api.router, prefix="/api/plugins/a2a-monitor")
    client = TestClient(app)
    monkeypatch.setattr(plugin_api.tasks, "load", mock.Mock(side_effect=OSError(5, "boom")))
    with caplog.at_level(logging.ERROR, logger=plugin_api.__name__):
        answers = [client.get("/api/plugins/a2a-monitor/tasks").json(),
                   client.get("/api/plugins/a2a-monitor/task", params={"key": secret}).json()]
    plugin_api._cache.update(signature=None, snapshot=None)
    assert answers == [{"ok": False, "error": "OSError"}, {"ok": False, "error": "OSError"}]
    records = [r for r in caplog.records if r.name == plugin_api.__name__]
    assert [r.levelno for r in records] == [logging.ERROR, logging.ERROR]
    assert all(r.exc_info and r.exc_info[0] is OSError for r in records)
    assert secret not in caplog.text


if __name__ == "__main__":
    unittest.main()
