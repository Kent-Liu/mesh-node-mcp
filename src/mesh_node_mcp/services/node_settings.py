"""Changing a gateway node's own settings: owner, radio config sections, fixed
position, and its NodeDB (favorite and ignored flags, adding and removing nodes)."""

from __future__ import annotations

import base64
import binascii
import re
import time
from dataclasses import dataclass
from typing import Any

from google.protobuf import json_format
from google.protobuf.message import DecodeError, Message
from meshtastic.protobuf import admin_pb2, config_pb2, localonly_pb2, mesh_pb2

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
from mesh_node_mcp.services.security_keys import KEY_BYTES, decode_key, encode_key
from mesh_node_mcp.services.watch import WatchSet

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

# AdminModule::handleSetOwner saves with a restart whenever the owner changed
# (firmware 2.7.26).
OWNER_RESTART_WARNING = (
    "The node restarts to apply a new owner. The service reconnects automatically; the "
    "gateway can show as disconnected for up to a minute."
)

_HEX_ID = re.compile(r"^!?([0-9a-fA-F]{8})$")

LONG_NAME_MAX_BYTES = 39
SHORT_NAME_MAX_BYTES = 4


class NodeSettingsService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        runner: OperationRunner,
        admin: AdminSender,
        watched: WatchSet | None = None,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._runner = runner
        self._admin = admin
        self._watched = watched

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
                warnings=[OWNER_RESTART_WARNING],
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

    async def remove_node(
        self, gateway: str, node: str, *, principal: str | None
    ) -> OperationResult:
        """Delete one entry from the gateway's NodeDB (`remove_by_nodenum`)."""
        target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            num, node_id, raw = await call_gateway(
                self._caller, gateway, lambda i: read_removable_node(i, node)
            )
            target.update(num=num, id=node_id)
            name = (raw.get("user") or {}).get("longName")
            label = f"{node_id} ({name})" if name else node_id
            return OperationPlan(
                summary=(
                    f"remove {label} from the NodeDB of gateway '{gateway}'; it is added "
                    "again when the gateway next hears it"
                ),
                changes=[FieldChange(path=f"{node_id}.in_nodedb", current=True, new=False)],
                warnings=_removal_warnings(
                    raw, watched=self._watched is not None and (gateway, num) in self._watched
                ),
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            message = admin_pb2.AdminMessage(remove_by_nodenum=target["num"])

            def refresh(interface: MeshInterfaceLike) -> None:
                drop_entry(interface, target["num"])

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="node_remove",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def add_node(
        self,
        gateway: str,
        *,
        node_id: str | None = None,
        contact_url: str | None = None,
        long_name: str | None = None,
        short_name: str | None = None,
        public_key: str | None = None,
        hw_model: str | None = None,
        role: str | None = None,
        ignored: bool = False,
        manually_verified: bool = False,
        principal: str | None,
        confirmation_code: str | None = None,
    ) -> OperationResult:
        """Add a node to the gateway's NodeDB, or update one, with `add_contact`."""
        user_fields, arguments = contact_arguments(
            node_id=node_id,
            contact_url=contact_url,
            long_name=long_name,
            short_name=short_name,
            public_key=public_key,
            hw_model=hw_model,
            role=role,
            ignored=ignored,
            manually_verified=manually_verified,
        )
        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            request = parse_contact_request(
                node_id=node_id,
                contact_url=contact_url,
                user_fields=user_fields,
                ignored=ignored,
                manually_verified=manually_verified,
            )
            contact, outcome = await call_gateway(
                self._caller, gateway, lambda i: plan_contact(i, request)
            )
            prepared.update(contact=contact, outcome=outcome)
            return outcome.plan(gateway)

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            contact: admin_pb2.SharedContact = prepared["contact"]
            outcome: ContactOutcome = prepared["outcome"]
            message = admin_pb2.AdminMessage(add_contact=contact)

            def refresh(interface: MeshInterfaceLike) -> None:
                _store_contact(interface, contact, outcome)

            report = await self._admin.send(gateway, [message], after=refresh)
            return report.as_detail()

        return await self._runner.run(
            action="node_add",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters=arguments,
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node_id or "contact_url",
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


def read_removable_node(interface: MeshInterfaceLike, ref: str) -> tuple[int, str, dict[str, Any]]:
    nodes, own_num = snapshot_nodes(interface)
    raw = resolve_node(nodes, ref)
    num = int(raw["num"])
    if num == own_num:
        raise ToolFailure("invalid_argument", "the gateway's own node cannot be removed")
    return num, (raw.get("user") or {}).get("id") or f"!{num:08x}", raw


def _removal_warnings(raw: dict[str, Any], *, watched: bool) -> list[str]:
    warnings = []
    if raw.get("isFavorite"):
        warnings.append("It is a favorite; the mark is lost and not restored when it returns.")
    if raw.get("isIgnored"):
        warnings.append(
            "It is ignored; the mark is kept in this entry, so the gateway stops ignoring it."
        )
    if raw.get("isKeyManuallyVerified"):
        warnings.append("Its public key was manually verified; that mark is lost.")
    if (raw.get("user") or {}).get("publicKey"):
        warnings.append(
            "Its public key is forgotten; encrypted direct messages to it work again once "
            "the gateway hears its NodeInfo."
        )
    if watched:
        warnings.append(
            "It stays on the watch list; samples resume when the gateway hears it again."
        )
    return warnings


def _entry_by_num(interface: MeshInterfaceLike, num: int) -> dict[str, Any] | None:
    for source in (getattr(interface, "nodesByNum", None), getattr(interface, "nodes", None)):
        for entry in (source or {}).values():
            if int(entry.get("num", -1)) == num:
                return entry
    return None


def drop_entry(interface: MeshInterfaceLike, num: int) -> None:
    for source in (getattr(interface, "nodesByNum", None), getattr(interface, "nodes", None)):
        if source is None:
            continue
        for key, entry in list(source.items()):
            if int(entry.get("num", -1)) == num:
                del source[key]


# Every User field add_contact carries. The firmware replaces the stored user as a
# whole, so fields the caller leaves out are filled from the current entry.
_CONTACT_USER_FIELDS = (
    "long_name",
    "short_name",
    "public_key",
    "hw_model",
    "role",
    "is_licensed",
    "is_unmessagable",
)
_NODENUM_BROADCAST = 0xFFFFFFFF
_ROLE = config_pb2.Config.DeviceConfig.Role


@dataclass(frozen=True, slots=True)
class ContactRequest:
    contact: admin_pb2.SharedContact
    # User fields the caller set; the rest come from the current NodeDB entry.
    given: frozenset[str]


@dataclass(slots=True)
class ContactOutcome:
    """What the firmware's NodeDB::addFromContact (2.7.15) will make of a contact."""

    node_id: str
    label: str
    is_new: bool
    ignored: bool
    favorite: bool
    client_base: bool
    changes: list[FieldChange]
    risk: Risk
    warnings: list[str]

    def plan(self, gateway: str) -> OperationPlan:
        if not self.changes:
            summary = f"the NodeDB of gateway '{gateway}' already holds {self.label} this way"
        elif self.is_new:
            summary = f"add {self.label} to the NodeDB of gateway '{gateway}'"
        else:
            summary = f"update {self.label} in the NodeDB of gateway '{gateway}'"
        if self.changes and self.ignored:
            summary += " as an ignored node"
        return OperationPlan(
            summary=summary, changes=self.changes, risk=self.risk, warnings=self.warnings
        )


def contact_arguments(
    *,
    node_id: str | None,
    contact_url: str | None,
    long_name: str | None,
    short_name: str | None,
    public_key: str | None,
    hw_model: str | None,
    role: str | None,
    ignored: bool,
    manually_verified: bool,
) -> tuple[dict[str, str], dict[str, Any]]:
    """The user fields the caller gave, and every argument given, for the audit
    log and the confirmation binding."""
    user_fields = {
        key: value
        for key, value in (
            ("long_name", long_name),
            ("short_name", short_name),
            ("public_key", public_key),
            ("hw_model", hw_model),
            ("role", role),
        )
        if value is not None
    }
    arguments: dict[str, Any] = {
        key: value
        for key, value in (("node_id", node_id), ("contact_url", contact_url))
        if value is not None
    }
    arguments.update(user_fields)
    if ignored:
        arguments["ignored"] = True
    if manually_verified:
        arguments["manually_verified"] = True
    return user_fields, arguments


def parse_contact_request(
    *,
    node_id: str | None,
    contact_url: str | None,
    user_fields: dict[str, str],
    ignored: bool,
    manually_verified: bool,
) -> ContactRequest:
    if (node_id is None) == (contact_url is None):
        raise ToolFailure("invalid_argument", "give either node_id or contact_url")
    if contact_url is not None:
        if user_fields or ignored or manually_verified:
            raise ToolFailure(
                "invalid_argument",
                "contact_url already holds the whole contact; give no other fields with it",
            )
        return ContactRequest(decode_contact_url(contact_url), frozenset(_CONTACT_USER_FIELDS))

    contact = admin_pb2.SharedContact(
        node_num=parse_node_num(node_id or "", "node_id"),
        should_ignore=ignored,
        manually_verified=manually_verified,
    )
    user = contact.user
    if "long_name" in user_fields:
        user.long_name = _checked_name(user_fields["long_name"], "long_name", LONG_NAME_MAX_BYTES)
    if "short_name" in user_fields:
        user.short_name = _checked_name(
            user_fields["short_name"], "short_name", SHORT_NAME_MAX_BYTES
        )
    if "public_key" in user_fields:
        if ignored:
            raise ToolFailure(
                "invalid_argument",
                "the firmware drops the public key of an ignored node; omit public_key or ignored",
            )
        user.public_key = decode_key(user_fields["public_key"], "public_key")
    if "hw_model" in user_fields:
        user.hw_model = _enum_value(mesh_pb2.HardwareModel, user_fields["hw_model"], "hw_model")
    if "role" in user_fields:
        user.role = _enum_value(_ROLE, user_fields["role"], "role")
    return ContactRequest(contact, frozenset(user_fields))


def decode_contact_url(url: str) -> admin_pb2.SharedContact:
    """Decode a contact link (https://meshtastic.org/v/#...) the way the official CLI does."""
    hint = "A contact link looks like https://meshtastic.org/v/#<base64>."
    _, mark, encoded = url.strip().rpartition("/#")
    if not mark or not encoded:
        raise ToolFailure("invalid_argument", "contact_url is not a contact link", hint=hint)
    contact = admin_pb2.SharedContact()
    try:
        contact.ParseFromString(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
    except (binascii.Error, ValueError, DecodeError):
        raise ToolFailure(
            "invalid_argument", "contact_url does not hold a valid contact", hint=hint
        ) from None
    if not contact.HasField("user") or contact.node_num in (0, _NODENUM_BROADCAST):
        raise ToolFailure("invalid_argument", "contact_url names no node or no user", hint=hint)
    return contact


def parse_node_num(text: str, name: str) -> int:
    value = text.strip()
    match = _HEX_ID.match(value)
    if match is not None:
        num = int(match.group(1), 16)
    elif value.isdigit():
        num = int(value)
    else:
        raise ToolFailure(
            "invalid_argument",
            f"{name} must be a node id such as !a1b2c3d4, 8 hex digits or a decimal node number",
        )
    if num in (0, _NODENUM_BROADCAST) or num > _NODENUM_BROADCAST:
        raise ToolFailure("invalid_argument", f"{name} is not a usable node number")
    return num


def plan_contact(
    interface: MeshInterfaceLike, request: ContactRequest
) -> tuple[admin_pb2.SharedContact, ContactOutcome]:
    """Fill the contact from the current entry and predict the firmware's result."""
    nodes, own_num = snapshot_nodes(interface)
    num = request.contact.node_num
    if num == own_num:
        raise ToolFailure("invalid_argument", "the node is the gateway itself")
    node_id = f"!{num:08x}"
    raw = next((n for n in nodes.values() if int(n.get("num", -1)) == num), None)
    current_user = _user_message((raw or {}).get("user"))

    contact = merge_contact(request, current_user)
    user = contact.user

    verified = bool((raw or {}).get("isKeyManuallyVerified"))
    if verified and not contact.manually_verified and user.public_key != current_user.public_key:
        raise ToolFailure(
            "invalid_argument",
            f"the gateway holds a manually verified key for {node_id}; the firmware keeps it",
            hint="Set manually_verified to true to replace a verified key.",
        )

    client_base = interface.localNode.localConfig.device.role == _ROLE.CLIENT_BASE
    was_favorite = bool((raw or {}).get("isFavorite"))
    was_ignored = bool((raw or {}).get("isIgnored"))
    ignored = contact.should_ignore
    if ignored:
        favorite = False
        after = _contact_view(user, favorite=False, ignored=True, verified=verified, key=False)
    else:
        # The firmware favorites the node so a full NodeDB does not evict it,
        # except on CLIENT_BASE, where favorites decide what gets relayed.
        favorite = was_favorite if client_base else True
        after = _contact_view(
            user,
            favorite=favorite,
            ignored=was_ignored,
            verified=verified or contact.manually_verified,
        )
    before = (
        _contact_view(current_user, favorite=was_favorite, ignored=was_ignored, verified=verified)
        if raw is not None
        else {"favorite": False, "ignored": False, "key_manually_verified": False}
    )
    changes = compute_changes(before, after, prefix=node_id)
    if raw is None:
        changes.insert(0, FieldChange(path=f"{node_id}.in_nodedb", current=False, new=True))

    old_key, new_key = current_user.public_key, after.get("public_key")
    replaces_key = (
        len(old_key) == KEY_BYTES and new_key is not None and new_key != encode_key(old_key)
    )
    name = user.long_name or current_user.long_name
    outcome = ContactOutcome(
        node_id=node_id,
        label=f"{node_id} ({name})" if name else node_id,
        is_new=raw is None,
        ignored=ignored,
        favorite=favorite,
        client_base=client_base,
        changes=changes,
        risk=Risk.DANGEROUS if replaces_key else Risk.WRITE,
        warnings=[],
    )
    if changes and not ignored and favorite and not was_favorite:
        outcome.warnings.append(
            "The firmware marks a node added this way as favorite so a full NodeDB keeps "
            "it; unmark it with node_set_favorite if needed."
        )
    if changes and raw is None:
        outcome.warnings.append(
            "When the NodeDB is full, the node makes room by dropping its oldest entry "
            "that is not a favorite, ignored or manually verified."
        )
    if replaces_key:
        outcome.warnings.append(
            f"The gateway encrypts direct messages to {node_id} with the new key. The "
            "NodeDB keeps this key and drops NodeInfo carrying another one, so a wrong key "
            f"stays until the entry is removed with node_remove, and {node_id} cannot read "
            "the gateway's direct messages meanwhile."
        )
    return contact, outcome


def merge_contact(request: ContactRequest, current: mesh_pb2.User) -> admin_pb2.SharedContact:
    """The contact to send: the caller's fields over the stored user, which the
    firmware replaces as a whole."""
    contact = admin_pb2.SharedContact()
    contact.CopyFrom(request.contact)
    user = mesh_pb2.User()
    user.CopyFrom(current)
    for name in request.given:
        setattr(user, name, getattr(request.contact.user, name))
    user.id = f"!{contact.node_num:08x}"
    contact.user.CopyFrom(user)
    return contact


def read_stored_user(interface: MeshInterfaceLike, num: int) -> mesh_pb2.User:
    nodes, _ = snapshot_nodes(interface)
    raw = next((n for n in nodes.values() if int(n.get("num", -1)) == num), None)
    return _user_message((raw or {}).get("user"))


def _contact_view(
    user: mesh_pb2.User, *, favorite: bool, ignored: bool, verified: bool, key: bool = True
) -> dict[str, Any]:
    return {
        "long_name": user.long_name or None,
        "short_name": user.short_name or None,
        "hw_model": mesh_pb2.HardwareModel.Name(user.hw_model) if user.hw_model else None,
        "role": _ROLE.Name(user.role),
        "public_key": encode_key(user.public_key) if key and user.public_key else None,
        "favorite": favorite,
        "ignored": ignored,
        "key_manually_verified": verified,
    }


def _user_message(raw: dict[str, Any] | None) -> mesh_pb2.User:
    user = mesh_pb2.User()
    if raw:
        json_format.ParseDict(raw, user, ignore_unknown_fields=True)
    return user


def _store_contact(
    interface: MeshInterfaceLike, contact: admin_pb2.SharedContact, outcome: ContactOutcome
) -> None:
    num = contact.node_num
    entry = _entry_by_num(interface, num)
    if entry is None:
        added: dict[str, Any] = {"num": num}
        by_num = getattr(interface, "nodesByNum", None)
        if by_num is not None:
            by_num[num] = added
        entry = added
    user = json_format.MessageToDict(contact.user)
    entry["user"] = user
    nodes = getattr(interface, "nodes", None)
    if nodes is not None:
        nodes[outcome.node_id] = entry
    if outcome.ignored:
        user.pop("publicKey", None)
        entry.pop("deviceMetrics", None)
        entry.pop("position", None)
        entry.update(isIgnored=True, isFavorite=False)
        return
    if outcome.client_base:
        entry["lastHeard"] = int(time.time())
    else:
        entry["isFavorite"] = True
    if contact.manually_verified:
        entry["isKeyManuallyVerified"] = True


def _enum_value(enum: Any, value: str, name: str) -> Any:
    try:
        return enum.Value(value.strip().upper())
    except ValueError:
        raise ToolFailure(
            "invalid_argument",
            f"{name} '{value}' is not a known value",
            hint=f"Use a Meshtastic enum name such as {enum.Name(1)}.",
        ) from None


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
