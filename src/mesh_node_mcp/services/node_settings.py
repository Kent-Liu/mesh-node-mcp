"""Changing a gateway node's own settings: owner, radio config sections, fixed
position, and the favorite and ignored flags in its NodeDB."""

from __future__ import annotations

from typing import Any

from google.protobuf import json_format
from google.protobuf.message import Message
from meshtastic.protobuf import admin_pb2, localonly_pb2, mesh_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.diff import FieldChange, compute_changes
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.admin import RESTART_WARNING, AdminSender
from mesh_node_mcp.services.nodes import resolve_node, snapshot_nodes
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.protobuf import message_to_dict

WRITABLE_CONFIG_SECTIONS: tuple[str, ...] = (
    "device",
    "position",
    "power",
    "network",
    "display",
    "lora",
    "bluetooth",
    "security",
)

# The key pair is changed only through the dedicated key tools, which check the
# pair, keep the private key out of results and warn about the effect on peers.
PROTECTED_CONFIG_FIELDS = frozenset({"security.private_key", "security.public_key"})

SECRET_CONFIG_FIELDS = frozenset({"network.wifi_psk"})

# Changes that move the node to another radio channel, stop it transmitting,
# or change who may administer it (S-2).
DANGEROUS_CONFIG_FIELDS = frozenset(
    {
        "lora.region",
        "lora.use_preset",
        "lora.modem_preset",
        "lora.bandwidth",
        "lora.spread_factor",
        "lora.coding_rate",
        "lora.frequency_offset",
        "lora.channel_num",
        "lora.override_frequency",
        "lora.tx_enabled",
        "security.admin_key",
        "security.admin_channel_enabled",
        "security.is_managed",
    }
)

# A wrong value here makes the node unreachable over the link the service uses,
# which usually takes physical access to undo.
LINK_CONFIG_FIELDS = {
    "tcp": frozenset(
        {
            "network.wifi_enabled",
            "network.wifi_ssid",
            "network.wifi_psk",
            "network.eth_enabled",
            "network.address_mode",
            "network.ipv4_config",
            "power.is_power_saving",
        }
    ),
    "serial": frozenset({"security.serial_enabled"}),
}

LONG_NAME_MAX_BYTES = 39
SHORT_NAME_MAX_BYTES = 4


class NodeSettingsService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        runner: OperationRunner,
        admin: AdminSender,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._runner = runner
        self._admin = admin

    async def set_config(
        self,
        gateway: str,
        section: str,
        values: dict[str, Any],
        *,
        principal: str | None,
        confirmation_code: str | None = None,
    ) -> OperationResult:
        prepared: dict[str, Message] = {}

        async def plan() -> OperationPlan:
            check_config_values(section, values)
            transport = lookup_status(self._statuses, gateway).transport
            current, updated = await call_gateway(
                self._caller, gateway, lambda i: build_section(i, section, values)
            )
            prepared["section"] = updated
            changes = compute_changes(
                {section: message_to_dict(current)}, {section: message_to_dict(updated)}
            )
            dangerous = DANGEROUS_CONFIG_FIELDS | LINK_CONFIG_FIELDS[transport]
            risky = [c.path for c in changes if _matches(c.path, dangerous)]
            if changes:
                summary = f"set {len(changes)} {section} setting(s) on gateway '{gateway}'"
            else:
                summary = f"the {section} settings of gateway '{gateway}' already have these values"
            if risky:
                summary += (
                    f"; {', '.join(risky)} can disconnect the node from the mesh or from "
                    "this service if wrong"
                )
            return OperationPlan(
                summary=summary,
                changes=[_hide_secret(c) for c in changes],
                risk=Risk.DANGEROUS if risky else Risk.WRITE,
                warnings=[RESTART_WARNING],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            updated = prepared["section"]
            message = admin_pb2.AdminMessage()
            getattr(message.set_config, section).CopyFrom(updated)

            def refresh(interface: MeshInterfaceLike) -> None:
                getattr(interface.localNode.localConfig, section).CopyFrom(updated)

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="config_set",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"section": section, "values": values},
            audit_parameters={"section": section, "values": _redact_values(section, values)},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
        )

    async def set_owner(
        self,
        gateway: str,
        *,
        long_name: str | None,
        short_name: str | None,
        is_unmessagable: bool | None,
        principal: str | None,
    ) -> OperationResult:
        arguments = {
            key: value
            for key, value in (
                ("long_name", long_name),
                ("short_name", short_name),
                ("is_unmessagable", is_unmessagable),
            )
            if value is not None
        }
        requested: dict[str, Any] = {}
        owner: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            requested.update(check_owner(arguments))
            owner.update(await call_gateway(self._caller, gateway, read_owner))
            changes = compute_changes(owner, requested)
            return OperationPlan(
                summary=f"set owner of gateway '{gateway}'",
                changes=[
                    FieldChange(path=f"owner.{c.path}", current=c.current, new=c.new)
                    for c in changes
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            user = mesh_pb2.User(
                long_name=requested.get("long_name", ""),
                short_name=requested.get("short_name", ""),
                # The firmware copies is_licensed from every owner update, so the
                # current value is sent to keep licensed (ham) mode unchanged.
                is_licensed=bool(owner.get("is_licensed")),
            )
            if "is_unmessagable" in requested:
                user.is_unmessagable = requested["is_unmessagable"]
            message = admin_pb2.AdminMessage(set_owner=user)

            def refresh(interface: MeshInterfaceLike) -> None:
                entry = _own_entry(interface)
                if entry is None:
                    return
                user_dict = entry.setdefault("user", {})
                for key, camel in _OWNER_KEYS.items():
                    if key in requested:
                        user_dict[camel] = requested[key]

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="node_set_owner",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters=arguments,
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
        )

    async def set_fixed_position(
        self,
        gateway: str,
        *,
        latitude: float,
        longitude: float,
        altitude: int,
        principal: str | None,
    ) -> OperationResult:
        requested = {
            "fixed_position": True,
            "latitude": round(latitude, 7),
            "longitude": round(longitude, 7),
            "altitude": altitude,
        }

        async def plan() -> OperationPlan:
            current = await call_gateway(self._caller, gateway, read_fixed_position)
            changes = compute_changes(current, requested)
            return OperationPlan(
                summary=f"set a fixed position on gateway '{gateway}'",
                changes=[
                    FieldChange(path=f"position.{c.path}", current=c.current, new=c.new)
                    for c in changes
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            position = mesh_pb2.Position(
                latitude_i=round(latitude * 1e7),
                longitude_i=round(longitude * 1e7),
                altitude=altitude,
            )
            message = admin_pb2.AdminMessage(set_fixed_position=position)

            def refresh(interface: MeshInterfaceLike) -> None:
                interface.localNode.localConfig.position.fixed_position = True
                entry = _own_entry(interface)
                if entry is not None:
                    entry.setdefault("position", {}).update(
                        latitude=requested["latitude"],
                        longitude=requested["longitude"],
                        altitude=altitude,
                        locationSource="LOC_MANUAL",
                    )

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="position_set_fixed",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters=requested,
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
        )

    async def clear_fixed_position(self, gateway: str, *, principal: str | None) -> OperationResult:
        async def plan() -> OperationPlan:
            current = await call_gateway(self._caller, gateway, read_fixed_position)
            changes = []
            if current["fixed_position"]:
                changes.append(FieldChange(path="position.fixed_position", current=True, new=False))
            return OperationPlan(
                summary=(
                    f"remove the fixed position of gateway '{gateway}'; it uses GPS or a "
                    "connected client's location again"
                ),
                changes=changes,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            message = admin_pb2.AdminMessage(remove_fixed_position=True)

            def refresh(interface: MeshInterfaceLike) -> None:
                interface.localNode.localConfig.position.fixed_position = False

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="position_clear_fixed",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
        )

    async def set_node_flag(
        self,
        gateway: str,
        node: str,
        *,
        flag: str,
        value: bool,
        principal: str | None,
    ) -> OperationResult:
        """Set or clear the favorite ('favorite') or ignored ('ignored') flag of a NodeDB entry."""
        key, set_field, remove_field = _NODE_FLAGS[flag]
        target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            num, node_id, current = await call_gateway(
                self._caller, gateway, lambda i: read_node_flag(i, node, key)
            )
            target.update(num=num, id=node_id)
            changes = []
            if current != value:
                changes.append(FieldChange(path=f"{node_id}.{flag}", current=current, new=value))
            verb = "mark" if value else "unmark"
            return OperationPlan(
                summary=f"{verb} {node_id} as {flag} on gateway '{gateway}'", changes=changes
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            message = admin_pb2.AdminMessage(
                **{set_field if value else remove_field: target["num"]}
            )

            def refresh(interface: MeshInterfaceLike) -> None:
                for entry in _node_entries(interface):
                    if int(entry.get("num", -1)) == target["num"]:
                        entry[key] = value

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action=f"node_set_{flag}",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, flag: value},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )


_OWNER_KEYS = {
    "long_name": "longName",
    "short_name": "shortName",
    "is_unmessagable": "isUnmessagable",
}

_NODE_FLAGS = {
    # flag: (NodeDB key, admin field to set, admin field to clear)
    "favorite": ("isFavorite", "set_favorite_node", "remove_favorite_node"),
    "ignored": ("isIgnored", "set_ignored_node", "remove_ignored_node"),
}


def check_config_values(section: str, values: dict[str, Any]) -> None:
    if section not in WRITABLE_CONFIG_SECTIONS:
        raise ToolFailure(
            "invalid_argument",
            f"section '{section}' cannot be written",
            hint="Writable sections: " + ", ".join(WRITABLE_CONFIG_SECTIONS),
        )
    if not values:
        raise ToolFailure("invalid_argument", "values must name at least one field")
    protected = sorted(
        path for key in values if (path := _field_path(section, key)) in PROTECTED_CONFIG_FIELDS
    )
    if protected:
        raise ToolFailure(
            "invalid_argument",
            f"{', '.join(protected)} cannot be changed with config_set",
            hint="Use security_set_keys or security_regenerate_keys.",
        )


def check_owner(arguments: dict[str, Any]) -> dict[str, Any]:
    if not arguments:
        raise ToolFailure(
            "invalid_argument", "give at least one of long_name, short_name, is_unmessagable"
        )
    requested = dict(arguments)
    if "long_name" in requested:
        requested["long_name"] = _checked_name(
            requested["long_name"], "long_name", LONG_NAME_MAX_BYTES
        )
    if "short_name" in requested:
        requested["short_name"] = _checked_name(
            requested["short_name"], "short_name", SHORT_NAME_MAX_BYTES
        )
    return requested


def build_section(
    interface: MeshInterfaceLike, section: str, values: dict[str, Any]
) -> tuple[Message, Message]:
    """Return the current section and a copy with `values` merged in."""
    current = getattr(interface.localNode.localConfig, section)
    snapshot = type(current)()
    snapshot.CopyFrom(current)
    updated = type(current)()
    updated.CopyFrom(current)
    try:
        json_format.ParseDict(values, updated)
    except json_format.ParseError as exc:
        raise ToolFailure(
            "invalid_argument",
            str(exc).split("\n")[0],
            hint=f"Use config_get with sections=['{section}'] to see field names and values.",
        ) from None
    return snapshot, updated


def read_owner(interface: MeshInterfaceLike) -> dict[str, Any]:
    user = (_own_entry(interface) or {}).get("user") or {}
    return {
        "long_name": user.get("longName"),
        "short_name": user.get("shortName"),
        "is_unmessagable": bool(user.get("isUnmessagable", False)),
        "is_licensed": bool(user.get("isLicensed", False)),
    }


def read_fixed_position(interface: MeshInterfaceLike) -> dict[str, Any]:
    fixed = bool(interface.localNode.localConfig.position.fixed_position)
    position = (_own_entry(interface) or {}).get("position") or {}
    current: dict[str, Any] = {"fixed_position": fixed}
    if fixed:
        current.update(
            latitude=_rounded(position.get("latitude")),
            longitude=_rounded(position.get("longitude")),
            altitude=position.get("altitude", 0),
        )
    return current


def read_node_flag(interface: MeshInterfaceLike, ref: str, key: str) -> tuple[int, str, bool]:
    nodes, own_num = snapshot_nodes(interface)
    raw = resolve_node(nodes, ref)
    num = int(raw["num"])
    if num == own_num:
        raise ToolFailure("invalid_argument", "the node is the gateway itself")
    node_id = (raw.get("user") or {}).get("id") or f"!{num:08x}"
    return num, node_id, bool(raw.get(key, False))


def _own_entry(interface: MeshInterfaceLike) -> dict[str, Any] | None:
    own_num = int(interface.myInfo.my_node_num)
    for entry in _node_entries(interface):
        if int(entry.get("num", -1)) == own_num:
            return entry
    return None


def _node_entries(interface: MeshInterfaceLike) -> list[dict[str, Any]]:
    return list((getattr(interface, "nodes", None) or {}).values())


def _checked_name(value: str, field: str, max_bytes: int) -> str:
    text = value.strip()
    if not text:
        raise ToolFailure("invalid_argument", f"{field} must not be empty")
    size = len(text.encode())
    if size > max_bytes:
        raise ToolFailure(
            "invalid_argument",
            f"{field} is {size} bytes; the node allows at most {max_bytes} (UTF-8)",
        )
    return text


def _field_path(section: str, key: str) -> str:
    # ParseDict accepts both proto and JSON (camelCase) names.
    container = localonly_pb2.LocalConfig.DESCRIPTOR.fields_by_name.get(section)
    if container is None or container.message_type is None:
        return f"{section}.{key}"
    for field in container.message_type.fields:
        if key in (field.name, field.json_name):
            return f"{section}.{field.name}"
    return f"{section}.{key}"


def _matches(path: str, fields: frozenset[str]) -> bool:
    return any(path == f or path.startswith(f + ".") for f in fields)


def _hide_secret(change: FieldChange) -> FieldChange:
    if change.path not in SECRET_CONFIG_FIELDS:
        return change
    return FieldChange(
        path=change.path,
        current=REDACTED if change.current else change.current,
        new=REDACTED if change.new else change.new,
    )


def _redact_values(section: str, values: dict[str, Any]) -> dict[str, Any]:
    return {
        key: REDACTED if _field_path(section, key) in SECRET_CONFIG_FIELDS and value else value
        for key, value in values.items()
    }


def _rounded(value: Any) -> float | None:
    return round(float(value), 7) if value is not None else None
