"""A2A monitor plugin package.

The plugin is a dashboard tab (``dashboard/``) with read-only API routes. Hermes' plugin loader imports
an enabled plugin from its root, so this file exposes a no-op ``register()``: there are no tools,
commands or hooks to register."""


def register(ctx):
    """Nothing to register outside the dashboard."""
    return None
