"""A force reload of the plugin (the gateway's ``reload-plugins``) executes this package again in new
module objects while the connected adapter and its result follower, objects of the first execution, go
on running (``process_state.py``): the new tools must still route async calls to that follower, and the
results it holds must be delivered once, with the plugin context the reload registered."""

from __future__ import annotations

import asyncio
import contextvars
import json
import socket
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

import plugins.platforms.a2a as a2a_package
from hermes_cli.plugins_loader import PluginLoaderMixin
from tests.plugins.test_a2a_async_client import SESSION_KEY, FakeCtx
from tests.waiting import wait_until

pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")

NAME = "hermes_plugins.a2a_reload_probe"  # a directory plugin's import name, as the loader gives it


class PluginCtx(FakeCtx):
    """What ``register(ctx)`` uses of a PluginContext; the tools it registers are kept by name."""

    def __init__(self):
        super().__init__()
        self.tools: dict = {}

    def register_tool(self, name, handler, **_kw):
        self.tools[name] = handler

    def register_hook(self, *_a, **_kw):
        pass

    def register_platform(self, **_kw):
        pass


@pytest.fixture
def load_plugin():
    """Execute the package under ``NAME`` with the loader's own code, which evicts ``NAME`` and every
    ``NAME.*`` module first: a second call is what a force reload does to a loaded plugin."""
    had_parent = "hermes_plugins" in sys.modules
    manifest = SimpleNamespace(path=str(Path(a2a_package.__file__).parent))

    def load(ctx: PluginCtx) -> dict[str, ModuleType]:
        package = PluginLoaderMixin._load_directory_module(None, manifest, module_name=NAME)  # type: ignore[arg-type]
        package.register(ctx)
        return {sub: sys.modules[f"{NAME}.{sub}"] for sub in ("adapter", "chain", "follower", "protocol", "tools")}

    yield load
    for name in [n for n in sys.modules if n == NAME or n.startswith((f"{NAME}.", f"{NAME}__"))]:
        sys.modules.pop(name, None)
    if not had_parent:
        sys.modules.pop("hermes_plugins", None)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _in_session(fn):
    from gateway.session_context import clear_session_vars, set_session_vars

    def run():
        tokens = set_session_vars(platform="telegram", chat_id="123", chat_type="dm", session_key=SESSION_KEY)
        try:
            return fn()
        finally:
            clear_session_vars(tokens)
    return contextvars.copy_context().run(run)


def test_force_reload_keeps_async_calls_on_the_running_follower(monkeypatch, peer, load_plugin):
    from gateway.config import PlatformConfig
    from hermes_constants import get_hermes_home
    from plugins.platforms.a2a import protocol

    # The profile's config file, read alike by both executions of the package (JSON is YAML).
    (Path(get_hermes_home()) / "config.yaml").write_text(json.dumps({
        "a2a_agents": {"peer": {"url": peer.url, "async": True}},
        "plugins": {"entries": {"platforms/a2a": {"allow_gateway_injection": True}}}}), encoding="utf-8")
    first_ctx, reload_ctx = PluginCtx(), PluginCtx()
    first = load_plugin(first_ctx)
    port = _free_port()
    monkeypatch.setenv("A2A_PORT", str(port))
    adapter = first["adapter"].A2AAdapter(PlatformConfig(enabled=True, extra={"port": port}))

    def scenario():
        answer = _in_session(lambda: first_ctx.tools["a2a_call"]({"agent": "peer", "message": "do the thing"}))
        assert "asynchronously" in answer, answer  # pending at the peer when the reload comes
        fol = adapter._follower

        reloaded = load_plugin(reload_ctx)
        assert reloaded["follower"] is not first["follower"]  # the package really ran again

        assert reloaded["follower"].current_follower() is fol and fol.running
        route, caller, note = _in_session(lambda: reloaded["tools"]._async_route(1))
        assert (route, note) == (fol, "") and caller["session_key"] == SESSION_KEY
        assert reloaded["chain"].adapter_of(fol) is adapter
        assert list(reloaded["follower"]._followers.values()) == [fol]  # no second follower

        peer.state = protocol.STATE_COMPLETED
        fol.tick()
        wait_until(lambda: list(fol.pending_dir.glob("*.delivered.json")), what="the pre-reload task delivered")
        fol.tick()  # a later poll finds nothing left to deliver
        assert [p.name.endswith(".delivered.json") for p in fol.pending_dir.glob("*.json")] == [True]
        assert [c["session_key"] for c in reload_ctx.calls] == [SESSION_KEY]
        assert "FULL REPLY TEXT" in reload_ctx.calls[0]["content"]
        assert first_ctx.calls == []  # delivered with the context the reload registered
        assert reloaded["protocol"].metrics.snapshot()["inbound_total"] >= 1  # a2a_list sees the adapter's counters
        return fol, reloaded

    async def run():
        assert await adapter.connect() is True
        try:
            return await asyncio.to_thread(scenario)
        finally:
            await adapter.disconnect()

    fol, reloaded = asyncio.run(run())
    assert not fol.running and reloaded["follower"].current_follower() is None
    assert adapter not in reloaded["adapter"]._live_adapters
