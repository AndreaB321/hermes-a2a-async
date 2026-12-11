"""A2A task tools (D6): a2a_task_get / a2a_task_cancel / a2a_task_list against a live peer adapter.
get shows the peer's progress, cancel ends the task with no follower injection afterwards, list
shows only this profile's pending calls, and none of them sends a message (anti-loop untouched)."""

from __future__ import annotations

import asyncio
import json
import threading
import time

import pytest

from plugins.platforms.a2a import follower, protocol, tools
from tests.plugins.test_a2a_async import _adapter, _get_task, _no_tokens
from tests.plugins.test_a2a_async_client import FakeCtx, _call, _config, _home, _in_home, _start, _until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")


def test_get_cancel_list_against_a_live_peer(monkeypatch, tmp_path):
    peer, peer_url, _seen = _adapter(monkeypatch, reply=None)  # the peer's turn never ends by itself
    _config(monkeypatch, peer_url, is_async=True)
    ctx = FakeCtx()
    other_home = tmp_path / "other-profile"
    (other_home / "a2a_pending").mkdir(parents=True)
    (other_home / "a2a_pending" / "other-task.json").write_text(json.dumps(
        {"peer": "elsewhere", "rpc_url": "http://127.0.0.1:9/", "task_id": "other-task", "context_id": "c-other",
         "created_at": time.time(), "state": protocol.STATE_WORKING}))

    def flow():
        fol = _start(ctx)
        assert "accepted" in _call({})
        [rec] = follower.list_records()
        tid, context_id = rec["task_id"], rec["context_id"]
        turns_before, sent_before = peer._turns._turns.get(context_id), protocol.metrics.outbound_total
        no_progress = tools.a2a_task_get({"task_id": tid})
        assert peer.note_progress(context_id, "Step 2 of 5: fetching the logs")
        progress = tools.a2a_task_get({"task_id": tid})
        listed, listed_other = tools.a2a_task_list({}), _in_home(other_home, lambda: tools.a2a_task_list({}))
        counters_after_get_list = (peer._turns._turns.get(context_id), protocol.metrics.outbound_total)
        cancelled = tools.a2a_task_cancel({"task_id": tid})
        sent_after_cancel = protocol.metrics.outbound_total
        assert _until(lambda: follower._key(rec) in fol._delivered, timeout=15)
        fol.tick()  # a tick of the follower: an injection would land here
        by_agent = tools.a2a_task_get({"task_id": tid, "agent": "peer"})
        unknown = tools.a2a_task_get({"task_id": tid})
        return (tid, context_id, turns_before, sent_before, no_progress, progress, listed, listed_other,
                counters_after_get_list, cancelled, sent_after_cancel, by_agent, unknown, _get_task(peer_url, tid), rec)

    async def run():
        assert await peer.connect()
        try:
            return await asyncio.to_thread(flow)
        finally:
            await peer.disconnect()

    (tid, context_id, turns_before, sent_before, no_progress, progress, listed, listed_other, counters_after_get_list,
     cancelled, sent_after_cancel, by_agent, unknown, peer_task, rec) = asyncio.run(run())

    assert "· working]" in no_progress and "No progress message yet" in no_progress
    assert f"task {tid}" in progress and "· working]" in progress
    assert "Latest progress:\n" in progress and ">>>\nStep 2 of 5: fetching the logs\n<<<END_A2A_PEER_REPLY>>>" in progress
    assert f"task={tid}" in listed and f"context={context_id}" in listed and "state=working" in listed
    assert "peer=peer" in listed and "other-task" not in listed and "age=" in listed
    assert "task=other-task" in listed_other and tid not in listed_other
    assert counters_after_get_list == (turns_before, sent_before)  # no message sent, anti-loop untouched
    assert sent_after_cancel == sent_before
    assert "· canceled]" in cancelled and "No '[A2A result]' message will follow" in cancelled
    assert peer_task["status"]["state"] == protocol.STATE_CANCELED
    assert ctx.calls == []  # the follower saw CANCELED and injected nothing
    assert not (_home() / "a2a_pending" / f"{follower._key(rec)}.json").exists()
    assert "· canceled]" in by_agent  # no pending record any more: resolved through 'agent'
    assert unknown.startswith("Error:") and "pass 'agent'" in unknown


def test_cancel_of_a_finished_task_is_refused_and_the_result_still_arrives(monkeypatch):
    """A cancel the peer refuses (task already terminal) clears the mark: the result is injected."""
    release = threading.Event()
    peer, peer_url, _seen = _adapter(monkeypatch, release, reply="DONE ALREADY")
    _config(monkeypatch, peer_url, is_async=True)
    ctx = FakeCtx(results=[False])  # the first injection is refused, so the record stays pending

    def flow():
        fol = _start(ctx, poll_interval=60)  # no automatic retry: the test runs the next tick itself
        assert "accepted" in _call({})
        release.set()  # the peer's agent answers only once the call was accepted
        [rec] = follower.list_records()
        assert _until(lambda: len(ctx.calls) == 1, timeout=15)
        out = tools.a2a_task_cancel({"task_id": rec["task_id"]})
        fol.tick()
        return out

    async def run():
        assert await peer.connect()
        try:
            return await asyncio.to_thread(flow)
        finally:
            await peer.disconnect()

    out = asyncio.run(run())
    assert out.startswith("Error:") and "not cancelled" in out
    assert len(ctx.calls) == 2 and "DONE ALREADY" in ctx.calls[1]["content"]


def test_tools_are_declared_and_registered():
    from pathlib import Path
    manifest = (Path(tools.__file__).parent / "plugin.yaml").read_text()
    for name in ("a2a_task_get", "a2a_task_cancel", "a2a_task_list"):
        assert f"\n  - {name}\n" in manifest and name in tools._TOOLS
