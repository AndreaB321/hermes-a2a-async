"""Fixtures shared by the A2A plugin tests (``test_a2a_*.py``). Only ``_a2a_card_cache_isolation`` is
autouse; for the others a module opts in with ``pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")``
or by naming a fixture."""

from __future__ import annotations

import sys

import pytest


@pytest.fixture(autouse=True)
def _a2a_card_cache_isolation():
    """The A2A tools keep fetched Agent Cards per base URL for minutes: a card one test served (or
    failed to serve) must not answer for the same URL, or a reused loopback port, in the next. A no-op
    for a test that never imported the tools."""
    tools = sys.modules.get("plugins.platforms.a2a.tools")
    if tools is not None:
        tools._CARD_CACHE.clear()
    yield
    tools = sys.modules.get("plugins.platforms.a2a.tools")
    if tools is not None:
        tools._CARD_CACHE.clear()


@pytest.fixture
def a2a_follower_cleanup(monkeypatch):
    """No A2A token or host env from the runner; every async result follower a test started is
    stopped and the registered plugin contexts are cleared afterwards."""
    from plugins.platforms.a2a import follower

    for var in ("A2A_BEARER_TOKEN", "A2A_PEER_TOKENS", "A2A_HOST", "A2A_TRUSTED_PEERS"):
        monkeypatch.delenv(var, raising=False)
    yield
    for fol in list(follower._followers.values()):
        follower.stop_follower(fol)
    follower._contexts.clear()


@pytest.fixture
def peer():
    """A loopback A2A peer (``FakePeer``) whose task stays WORKING until the test changes its state."""
    from tests.plugins.test_a2a_async_client import FakePeer

    p = FakePeer()
    yield p
    p.close()
