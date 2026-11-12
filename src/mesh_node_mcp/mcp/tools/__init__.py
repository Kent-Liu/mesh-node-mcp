from __future__ import annotations

from mesh_node_mcp.config import ConfigError, SafetyConfig
from mesh_node_mcp.mcp.tools import (
    backups,
    channels,
    chat,
    config,
    device,
    diagnostics,
    discovery,
    gateways,
    messages,
    nodes,
    probes,
    remote,
    remote_config,
    security,
    settings,
    watch,
    webhooks,
)
from mesh_node_mcp.mcp.tools.common import ToolSpec

# Order of tools/list; the protocol asks for a stable order.
ALL_SPECS: tuple[ToolSpec, ...] = (
    *gateways.SPECS,
    *nodes.SPECS,
    *channels.SPECS,
    *config.SPECS,
    *messages.SPECS,
    *diagnostics.SPECS,
    *probes.SPECS,
    *watch.SPECS,
    *webhooks.SPECS,
    *chat.SPECS,
    *settings.SPECS,
    *security.SPECS,
    *backups.SPECS,
    *device.SPECS,
    *remote.SPECS,
    *remote_config.SPECS,
    *discovery.SPECS,
)


def validate_disabled_tools(safety: SafetyConfig) -> None:
    known = {spec.name for spec in ALL_SPECS}
    unknown = sorted(set(safety.disabled_tools) - known)
    if unknown:
        raise ConfigError(
            f"safety.disabled_tools contains unknown tool names: {', '.join(unknown)}. "
            f"Known tools: {', '.join(sorted(known))}"
        )
