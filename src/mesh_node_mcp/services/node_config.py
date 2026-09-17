"""Reading and exporting the gateway node's configuration."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import yaml
from meshtastic.protobuf import localonly_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike, read_identity
from mesh_node_mcp.safety.redaction import (
    REDACTED,
    SENSITIVE_CONFIG_FIELDS,
    SENSITIVE_MODULE_FIELDS,
    redact_sections,
)
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.channels import read_channels
from mesh_node_mcp.services.protobuf import field_names, message_to_dict

_VERSION_FIELD = frozenset({"version"})
CONFIG_SECTIONS = field_names(localonly_pb2.LocalConfig(), exclude=_VERSION_FIELD)
MODULE_SECTIONS = field_names(localonly_pb2.LocalModuleConfig(), exclude=_VERSION_FIELD)


class ConfigResult(BaseModel):
    gateway: str
    config: dict[str, dict[str, Any]] = Field(description="Radio config sections")
    module_config: dict[str, dict[str, Any]] = Field(description="Module config sections")
    redacted_fields: list[str] = Field(
        description=f"Fields whose values were replaced with '{REDACTED}'"
    )


class ConfigExportResult(BaseModel):
    gateway: str
    yaml: str
    redacted_fields: list[str]


class NodeConfigService:
    def __init__(self, caller: GatewayCaller) -> None:
        self._caller = caller

    async def get_config(self, gateway: str, sections: list[str] | None) -> ConfigResult:
        wanted_config, wanted_modules = split_sections(sections)
        config, modules = await call_gateway(
            self._caller, gateway, lambda i: read_config(i, wanted_config, wanted_modules)
        )
        redacted = redact_sections(config, SENSITIVE_CONFIG_FIELDS, prefix="config")
        redacted += redact_sections(modules, SENSITIVE_MODULE_FIELDS, prefix="module_config")
        return ConfigResult(
            gateway=gateway, config=config, module_config=modules, redacted_fields=redacted
        )

    async def export_config(
        self, gateway: str, *, now: datetime | None = None
    ) -> ConfigExportResult:
        document, redacted = await call_gateway(
            self._caller, gateway, lambda i: build_export(i, now or datetime.now(UTC))
        )
        return ConfigExportResult(gateway=gateway, yaml=document, redacted_fields=redacted)


def split_sections(sections: list[str] | None) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if not sections:
        return CONFIG_SECTIONS, MODULE_SECTIONS
    unknown = sorted(set(sections) - set(CONFIG_SECTIONS) - set(MODULE_SECTIONS))
    if unknown:
        raise ToolFailure(
            "invalid_argument",
            f"unknown config section: {', '.join(unknown)}",
            hint="Valid sections: " + ", ".join((*CONFIG_SECTIONS, *MODULE_SECTIONS)),
        )
    return (
        tuple(s for s in CONFIG_SECTIONS if s in sections),
        tuple(s for s in MODULE_SECTIONS if s in sections),
    )


def read_config(
    interface: MeshInterfaceLike,
    config_sections: tuple[str, ...],
    module_sections: tuple[str, ...],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    local = interface.localNode
    config = {name: message_to_dict(getattr(local.localConfig, name)) for name in config_sections}
    modules = {name: message_to_dict(getattr(local.moduleConfig, name)) for name in module_sections}
    return config, modules


def build_export(interface: MeshInterfaceLike, now: datetime) -> tuple[str, list[str]]:
    identity = read_identity(interface)
    config, modules = read_config(interface, CONFIG_SECTIONS, MODULE_SECTIONS)
    redacted = redact_sections(config, SENSITIVE_CONFIG_FIELDS, prefix="config")
    redacted += redact_sections(modules, SENSITIVE_MODULE_FIELDS, prefix="module_config")

    document: dict[str, Any] = {
        "owner": identity.long_name,
        "owner_short": identity.short_name,
    }
    position = (interface.getMyNodeInfo() or {}).get("position") or {}
    if interface.localNode.localConfig.position.fixed_position and "latitude" in position:
        document["location"] = {
            "lat": position.get("latitude"),
            "lon": position.get("longitude"),
            "alt": position.get("altitude"),
        }
    document["channels"] = [
        channel.model_dump() for channel in read_channels(interface) if channel.role != "DISABLED"
    ]
    document["config"] = config
    document["module_config"] = modules

    header = "\n".join(
        [
            "# mesh-node-mcp configuration export",
            f"# node: {identity.id} ({identity.long_name or 'unnamed'})",
            f"# firmware: {identity.firmware_version or 'unknown'}",
            f"# exported: {now.isoformat(timespec='seconds')}",
            f"# Secrets and channel keys are not included; redacted values read '{REDACTED}'.",
            "",
        ]
    )
    body = yaml.safe_dump(document, allow_unicode=True, sort_keys=False)
    return header + body, redacted
