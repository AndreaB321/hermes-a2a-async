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
                                    "edges", "refused_files"})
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

    def test_a_long_delivered_answer_is_cut_in_the_events(self):
        t = self.now - 300
        self.root.audit("alpha", line(t, "outbound", "beta", "rpc-long", "long job"))
        self.root.record("alpha", "long.delivered.json", {
            "peer": "beta", "rpc_url": "http://127.0.0.1:1/", "task_id": "task-long", "context_id": "ctx-l",
            "created_at": t + 0.1, "state": "TASK_STATE_WORKING", "delivered_at": t + 61,
            "result": {"state": "TASK_STATE_COMPLETED", "text": "x" * 20000}})
        rows = [r for r in self.get("/tasks")["rows"] if r["task_id"] == "task-long"]
        self.assertEqual(len(rows), 1)
        events = self.get("/task", key=rows[0]["key"])["events"]
        delivered = [e for e in events if e["event"] == "delivered"]
        self.assertEqual(len(delivered), 1)
        self.assertLessEqual(len(delivered[0]["text"]), 520)

    def test_unchanged_files_are_not_parsed_again(self):
        self.traffic()
        self.get("/tasks")
        with mock.patch.object(plugin_api.tasks, "load", side_effect=AssertionError("parsed again")):
            self.assertTrue(self.get("/tasks")["ok"])
            self.assertTrue(self.get("/task", key=self.get("/tasks")["rows"][0]["key"])["ok"])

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
