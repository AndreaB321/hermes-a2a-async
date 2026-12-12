"""Module-level state of this package that must outlive a force reload of its modules.

The gateway's ``reload-plugins`` (``discover_plugins(force=True)``) evicts this package's modules from
``sys.modules`` and executes them again, so ``register(ctx)`` and every tool call afterwards run in new
module objects, while the connected ``A2AAdapter`` and its ``ResultFollower`` (objects of the old modules)
go on running: core keeps the adapter and only re-wires it. A registry both generations read (the
follower registry, the live adapters, the metrics) would otherwise be two: the new tools would find no
follower and run every ``a2a_call`` blocking until a restart.

Each such registry is created through ``survive_reload``: the first execution of the package creates it
and keeps it in one holder module in ``sys.modules``; a re-execution gets the same object back. The
holder is named ``<package>__process_state``, outside the ``<package>.`` prefix the loader evicts, and
per package name, so each profile's copy of the plugin (``hermes_plugins.<slug>__home_<digest>``) keeps
its own state as before. The holder lives as long as the process, as module globals did. A reload does
not replace the code of the adapter and follower already running: that takes a gateway restart.
"""

from __future__ import annotations

import sys
import types
from typing import Callable, TypeVar

_T = TypeVar("_T")
_HOLDER = f"{__name__.rpartition('.')[0]}__process_state"


def survive_reload(name: str, factory: Callable[[], _T]) -> _T:
    """The process-wide value ``name`` of this package, created by ``factory`` on first use."""
    values = vars(sys.modules.setdefault(_HOLDER, types.ModuleType(_HOLDER, __doc__)))
    if name not in values:
        values.setdefault(name, factory())
    return values[name]
