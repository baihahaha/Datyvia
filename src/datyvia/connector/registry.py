"""Finds installed plug-ins through the `datyvia.plugins` entry-point group."""

from __future__ import annotations

from importlib.metadata import entry_points

from ..core.errors import InvalidRequest
from ..core.plugin import CONTRACT_VERSION, Plugin


class PluginRegistry:
    def __init__(self, plugins: dict[str, Plugin] | None = None):
        self._plugins: dict[str, Plugin] = {}
        if plugins is None:
            plugins = {ep.name: ep.load()() for ep in entry_points(group="datyvia.plugins")}
        for plugin in plugins.values():
            m = plugin.manifest
            if m.contract_version != CONTRACT_VERSION:
                raise RuntimeError(f"plug-in {m.name} uses contract {m.contract_version}, expected {CONTRACT_VERSION}")
            self._plugins[m.name] = plugin

    def get(self, name: str) -> Plugin:
        if name not in self._plugins:
            raise InvalidRequest(f"no plug-in named '{name}'. Installed: {', '.join(sorted(self._plugins))}")
        return self._plugins[name]

    def all(self) -> list[Plugin]:
        return list(self._plugins.values())
