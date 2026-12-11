"""Fixtures shared by the A2A plugin tests (``test_a2a_*.py``). Nothing here is autouse: a module opts
in with ``pytestmark = pytest.mark.usefixtures("a2a_follower_cleanup")`` or by naming a fixture."""

from __future__ import annotations

import pytest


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
