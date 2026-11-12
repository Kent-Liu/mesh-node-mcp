"""Remote configuration through a gateway: config and module config sections,
owner, fixed position, ignored nodes, channels, key regeneration and reboot
(F-37).

The firmware replaces a whole section with each write (AdminModule in firmware
2.7.26), so every write first reads the node's current values and merges the
requested fields into them. Remote nodes never acknowledge a command they
carried out (remote_admin), so writes are read back: right away when the node
keeps running, or by a background job once it is back when the write restarts
it. Each command is sent on its own; edit transactions are not used, because a
commit lost on the mesh would leave the node postponing its save and restart.
"""

from __future__ import annotations

import base64
import hashlib
import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from google.protobuf import json_format
from google.protobuf.message import Message
from meshtastic.protobuf import admin_pb2, channel_pb2, config_pb2, mesh_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.diff import FieldChange, compute_changes
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.admin import AdminSender
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.backups import MODULE_TYPES
from mesh_node_mcp.services.channel_admin import (
    MAX_CHANNELS,
    URL_RADIO_FIELDS,
    ChannelSettingsInput,
    apply_settings,
    changes_key,
    channel_view,
    check_unique_name,
    diff_channels,
    redact_psk,
)
from mesh_node_mcp.services.channels import Encryption
from mesh_node_mcp.services.diagnostics import DiagnosticsService
from mesh_node_mcp.services.node_settings import (
    WRITABLE_CONFIG_SECTIONS,
    check_owner,
    drop_entry,
)
from mesh_node_mcp.services.nodes import snake_case
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.probes import ProbeJobService, ReadbackAttempt, ReadbackPlan
from mesh_node_mcp.services.protobuf import message_to_dict
from mesh_node_mcp.services.remote import RemoteService, config_request, resolve_favorite
from mesh_node_mcp.services.remote_admin import RemoteTarget

WRITABLE_MODULE_SECTIONS: tuple[str, ...] = tuple(MODULE_TYPES)

# The first read of a background read-back waits this long after the command,
# so the node has restarted and rejoined the mesh; later reads are spaced out.
READBACK_DELAY_SECONDS = 60.0
READBACK_SPACING_SECONDS = 30.0
READBACK_ATTEMPTS = 3

# A channel list read this recently stands in for reading every slot again
# when a channel is added; the slot written is always read again first.
CHANNEL_LIST_REUSE_SECONDS = 600.0

# AdminModule::handleSetConfig restarts the node after a write unless none of
# these fields changed; position, network and bluetooth always restart it.
_RESTART_FIELDS: dict[str, frozenset[str]] = {
    "device": frozenset({"role", "rebroadcast_mode", "button_gpio", "buzzer_gpio"}),
    "power": frozenset(
        {
            "is_power_saving",
            "ls_secs",
            "min_wake_secs",
            "sds_secs",
            "wait_bluetooth_secs",
            "on_battery_shutdown_after_secs",
            "device_battery_ina_address",
        }
    ),
    "display": frozenset({"screen_on_secs", "flip_screen", "oled", "displaymode"}),
    "lora": frozenset(
        {
            *URL_RADIO_FIELDS,
            "tx_power",
            "sx126x_rx_boosted_gain",
        }
    ),
    "security": frozenset({"serial_enabled", "debug_log_api_enabled"}),
}
# AdminModule::handleSetModuleConfig restarts the node for every module but these.
_NO_RESTART_MODULES = frozenset({"statusmessage"})

# Changes that can leave a remote node unreachable or unmanageable, which usually
# takes a visit to fix: radio settings, transmitting, sleeping (a sleeping node
# does not hear admin commands) and who may administer it.
REMOTE_DANGEROUS_FIELDS = frozenset(
    {
        *(f"lora.{name}" for name in URL_RADIO_FIELDS),
        "lora.tx_enabled",
        "lora.tx_power",
        "device.role",
        "power.is_power_saving",
        "power.ls_secs",
        "power.sds_secs",
        "power.min_wake_secs",
        "power.on_battery_shutdown_after_secs",
        "security.admin_key",
        "security.is_managed",
        "security.admin_channel_enabled",
        "security.serial_enabled",
    }
)
# Only remote_security_regenerate_keys changes the key pair. Setting a private
# key remotely is not offered: it would send the key over the mesh.
PROTECTED_FIELDS = frozenset({"security.private_key", "security.public_key"})
SECRET_FIELDS = frozenset({"security.private_key", "network.wifi_psk", "mqtt.password"})
# Answers that will not change by asking again.
_FINAL_FAILURES = frozenset({"remote_not_trusted", "node_rejected"})

READBACK_NOTE = (
    "The node restarts to apply this change and is off the mesh for a minute or so. A "
    "background job reads the values back once it is up again; follow it with "
    "probe_status job_id={job}."
)
NOT_VERIFIED_WARNING = (
    "The values could not be read back ({reason}); check them later with remote_config_get."
)
MISMATCH_WARNING = (
    "After the write the node holds other values for: {fields}. It may have refused or "
    "adjusted them; remote nodes do not report errors in commands."
)
NETWORK_NOTE = (
    "Network settings only affect the node's own Wi-Fi or Ethernet link, for example its "
    "MQTT uplink, not its LoRa link to this gateway."
)
LEAVES_RADIO_WARNING = (
    "After this change the node no longer shares this gateway's radio settings, so this "
    "gateway cannot reach or manage it until the gateway moves to the same settings."
)
POSITION_NOTE = (
    "The node does not report its stored coordinates through admin requests; only whether "
    "a fixed position is set is read back. position_request shows the position it shares."
)
IGNORE_NOTE = (
    "Ignoring a node drops its public key, position and metrics on the remote node. The "
    "command only acts when the node is in the remote NodeDB, which cannot be read back, "
    "so nothing confirms it."
)
CHANNEL_SHIFT_NOTE = (
    "Later channels move down one slot, as the Meshtastic app and CLI do: both stop "
    "reading at the first unused slot, so a gap would hide the channels after it."
)
PRIMARY_CHANNEL_WARNING = (
    "Nodes still using the old primary channel name or key, this gateway included, no "
    "longer hear the node's broadcasts or the refusals it sends unencrypted."
)
REGENERATE_WARNINGS = (
    "Nodes holding the old public key cannot exchange encrypted direct messages with the "
    "node until they drop that key, for example with node_remove or remote_node_remove.",
    "Nodes that list the old public key as an admin key no longer accept the node's admin "
    "commands.",
    "This gateway keeps the old key, so the service removes the node from the gateway's "
    "NodeDB right after the command and asks it for its NodeInfo to learn the new key. "
    "Remote admin of the node fails until the gateway has the new key.",
)
KEY_PENDING_WARNING = (
    "The new public key has not arrived yet ({reason}). The gateway learns it from the "
    "node's next NodeInfo broadcast, or from nodeinfo_request; remote admin of the node "
    "fails until then."
)
SAME_KEY_WARNING = (
    "The node still reports its old public key; it may not have carried out the command."
)
REBOOT_NOTE = (
    "The node is off the mesh while it restarts. A background job checks that it answers "
    "again; follow it with probe_status job_id={job}."
)


class RemoteOwnerResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    owner: dict[str, Any] = Field(
        description="Long and short name, hardware model, role, public key and flags"
    )
    elapsed_seconds: float
    warnings: list[str] = Field(default_factory=list)


class RemoteChannel(BaseModel):
    index: int
    role: str = Field(description="PRIMARY, SECONDARY or DISABLED")
    name: str | None = None
    encryption: Encryption | None = None
    uplink_enabled: bool | None = None
    downlink_enabled: bool | None = None
    position_precision: int | None = None
    muted: bool | None = None


class RemoteChannelListResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    channels: list[RemoteChannel]
    unread: list[int] = Field(
        default_factory=list, description="Channel indexes not read because a request failed"
    )
    elapsed_seconds: float
    warnings: list[str] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Check:
    """A get request that shows whether a write took effect."""

    request: admin_pb2.AdminMessage
    reads: str
    expected: dict[str, Any]
    """Dotted paths and the values they should hold, secrets as fingerprints."""
    extract: Callable[[admin_pb2.AdminMessage], dict[str, Any]]


@dataclass(frozen=True, slots=True)
class _Write:
    target: RemoteTarget
    message: admin_pb2.AdminMessage
    check: _Check | None
    restart: bool
    delay_seconds: float = 0.0
    """Time before the node restarts, added to the read-back delay."""


@dataclass(slots=True)
class _ChannelList:
    """All slots of a remote node's channels as last read or written.

    Slots after the first unused one are not read; like the Meshtastic app,
    the service takes them to be unused too.
    """

    channels: list[channel_pb2.Channel]
    read_at: float


class RemoteConfigService:
    def __init__(
        self,
        caller: GatewayCaller,
        remote: RemoteService,
        runner: OperationRunner,
        admin: AdminSender,
        diagnostics: DiagnosticsService,
        jobs: ProbeJobService,
        audit: AuditLog,
        *,
        readback_delay_seconds: float = READBACK_DELAY_SECONDS,
        readback_spacing_seconds: float = READBACK_SPACING_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._caller = caller
        self._remote = remote
        self._runner = runner
        self._admin = admin
        self._diagnostics = diagnostics
        self._jobs = jobs
        self._audit = audit
        self._readback_delay = readback_delay_seconds
        self._readback_spacing = readback_spacing_seconds
        self._clock = clock
        self._now = now
        self._channel_lists: dict[tuple[str, int], _ChannelList] = {}

    # --- config sections -------------------------------------------------------

    async def set_config(
        self,
        gateway: str,
        node: str,
        section: str,
        values: dict[str, Any],
        *,
        leave_gateway_radio: bool = False,
        principal: str | None,
        confirmation_code: str | None = None,
    ) -> OperationResult:
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            check_section(section, values)
            target = await self._remote.sender.resolve(gateway, node)
            request, answer_field, prefix = config_request(section)
            answer, warnings = await self._remote.read(target, request, before_write=True)
            container = getattr(answer, answer_field)
            if not container.HasField(section):
                raise ToolFailure(
                    "remote_section_missing",
                    f"remote node {target.id} returned no {section} section",
                    hint="Its firmware may not include this module.",
                )
            current = getattr(container, section)
            updated = _merged(current, values, section)
            new_values = message_to_dict(updated)
            changes = compute_changes({section: message_to_dict(current)}, {section: new_values})
            paths = {change.path for change in changes}
            protected = sorted(paths & PROTECTED_FIELDS)
            if protected:
                raise ToolFailure(
                    "invalid_argument",
                    f"{', '.join(protected)} cannot be changed with remote_config_set",
                    hint="Use remote_security_regenerate_keys for a new key pair.",
                )
            if "security.admin_key" in paths:
                check_admin_keys(updated, target)
            if section == "lora":
                gateway_lora = await call_gateway(self._caller, gateway, read_gateway_lora)
                if leaves_radio(current, updated, gateway_lora):
                    if not leave_gateway_radio:
                        raise ToolFailure(
                            "leaves_gateway_radio",
                            f"remote node {target.id} would no longer share this gateway's "
                            "radio settings, so the gateway could not reach or manage it",
                            hint=(
                                "When the whole mesh moves to new settings, change the "
                                "nodes farthest away first and call again with "
                                "leave_gateway_radio=true."
                            ),
                        )
                    warnings.append(LEAVES_RADIO_WARNING)
            restart = expects_restart(prefix, section, {p.split(".", 1)[1] for p in paths})
            if section == "network" and changes:
                warnings.append(NETWORK_NOTE)
            message = admin_pb2.AdminMessage()
            getattr(getattr(message, f"set_{prefix}"), section).CopyFrom(updated)
            flat = comparable(flatten(new_values, section))
            prepared["write"] = _Write(
                target=target,
                message=message,
                check=_Check(
                    request=request,
                    reads=f"{prefix}.{section}",
                    expected={path: flat[path] for path in sorted(paths)},
                    extract=lambda m: comparable(
                        flatten(
                            message_to_dict(getattr(getattr(m, answer_field), section)), section
                        )
                    ),
                ),
                restart=restart,
            )
            risky = sorted(p for p in paths if _matches(p, REMOTE_DANGEROUS_FIELDS))
            if changes:
                summary = (
                    f"set {len(changes)} {section} setting(s) on remote node {target.id} "
                    f"through gateway '{gateway}'"
                )
            else:
                summary = f"the {section} settings of remote node {target.id} already match"
            if risky:
                summary += (
                    f"; {', '.join(risky)} can cut the node off from the mesh or from this "
                    "gateway if wrong, which usually takes a visit to fix"
                )
            return OperationPlan(
                summary=summary,
                changes=[_hide_secret(change) for change in changes],
                risk=Risk.DANGEROUS if risky else Risk.WRITE,
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(prepared["write"], planned, principal)

        return await self._runner.run(
            action="remote_config_set",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={
                "node": node,
                "section": section,
                "values": values,
                "leave_gateway_radio": leave_gateway_radio,
            },
            audit_parameters={
                "node": node,
                "section": section,
                "values": _audit_values(section, values),
                "leave_gateway_radio": leave_gateway_radio,
            },
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- owner -----------------------------------------------------------------

    async def get_owner(
        self, gateway: str, node: str, *, principal: str | None
    ) -> RemoteOwnerResult:
        action = "remote_node_get_owner"
        parameters = {"node": node}
        queried = await self._remote.query(
            action,
            gateway,
            node,
            parameters,
            principal,
            admin_pb2.AdminMessage(get_owner_request=True),
        )
        owner = message_to_dict(queried.message.get_owner_response)
        owner.pop("macaddr", None)
        await self._remote.record_read(
            action, gateway, queried.target, parameters, principal, "read owner"
        )
        return RemoteOwnerResult(
            gateway=gateway,
            node=queried.target.id,
            node_name=queried.target.long_name,
            owner=owner,
            elapsed_seconds=round(self._clock() - queried.started, 1),
            warnings=queried.warnings,
        )

    async def set_owner(
        self,
        gateway: str,
        node: str,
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
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            requested = check_owner(arguments)
            target = await self._remote.sender.resolve(gateway, node)
            request = admin_pb2.AdminMessage(get_owner_request=True)
            answer, warnings = await self._remote.read(target, request, before_write=True)
            user = answer.get_owner_response
            current = owner_view(user)
            changes = [
                FieldChange(path=f"owner.{c.path}", current=c.current, new=c.new)
                for c in compute_changes(current, requested)
            ]
            updated = mesh_pb2.User(
                long_name=requested.get("long_name", user.long_name),
                short_name=requested.get("short_name", user.short_name),
                # The firmware copies is_licensed from every owner update, and
                # licensed mode turns encryption and so remote admin off; the
                # value read is sent back unchanged.
                is_licensed=user.is_licensed,
            )
            if "is_unmessagable" in requested:
                updated.is_unmessagable = requested["is_unmessagable"]
            new = flatten({**current, **requested}, "owner")
            prepared["write"] = _Write(
                target=target,
                message=admin_pb2.AdminMessage(set_owner=updated),
                check=_Check(
                    request=request,
                    reads="owner",
                    expected={c.path: new[c.path] for c in changes},
                    extract=lambda m: flatten(owner_view(m.get_owner_response), "owner"),
                ),
                # AdminModule::handleSetOwner saves with a restart whenever something changed.
                restart=True,
            )
            return OperationPlan(
                summary=f"set owner of remote node {target.id} through gateway '{gateway}'",
                changes=changes,
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(prepared["write"], planned, principal)

        return await self._runner.run(
            action="remote_node_set_owner",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, **arguments},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- fixed position --------------------------------------------------------

    async def set_fixed_position(
        self,
        gateway: str,
        node: str,
        *,
        latitude: float,
        longitude: float,
        altitude: int,
        principal: str | None,
    ) -> OperationResult:
        requested = {
            "latitude": round(latitude, 7),
            "longitude": round(longitude, 7),
            "altitude": altitude,
        }
        position = mesh_pb2.Position(
            latitude_i=round(latitude * 1e7),
            longitude_i=round(longitude * 1e7),
            altitude=altitude,
        )
        return await self._fixed_position(
            "remote_position_set_fixed",
            gateway,
            node,
            {"node": node, **requested},
            admin_pb2.AdminMessage(set_fixed_position=position),
            fixed=True,
            coordinates=requested,
            principal=principal,
        )

    async def clear_fixed_position(
        self, gateway: str, node: str, *, principal: str | None
    ) -> OperationResult:
        return await self._fixed_position(
            "remote_position_clear_fixed",
            gateway,
            node,
            {"node": node},
            admin_pb2.AdminMessage(remove_fixed_position=True),
            fixed=False,
            coordinates=None,
            principal=principal,
        )

    async def _fixed_position(
        self,
        action: str,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        message: admin_pb2.AdminMessage,
        *,
        fixed: bool,
        coordinates: dict[str, Any] | None,
        principal: str | None,
    ) -> OperationResult:
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            target = await self._remote.sender.resolve(gateway, node)
            request, answer_field, _ = config_request("position")
            answer, warnings = await self._remote.read(target, request, before_write=True)
            current = bool(getattr(answer, answer_field).position.fixed_position)
            changes = []
            if current != fixed:
                changes.append(
                    FieldChange(path="position.fixed_position", current=current, new=fixed)
                )
            # Stored coordinates cannot be read, so new ones are always sent.
            for key, value in (coordinates or {}).items():
                changes.append(FieldChange(path=f"position.{key}", current=None, new=value))
            prepared["write"] = _Write(
                target=target,
                message=message,
                check=_Check(
                    request=request,
                    reads="config.position",
                    expected={"position.fixed_position": fixed},
                    extract=lambda m: {
                        "position.fixed_position": bool(
                            getattr(m, answer_field).position.fixed_position
                        )
                    },
                ),
                restart=False,
            )
            if fixed:
                summary = f"set a fixed position on remote node {target.id}"
                warnings.append(POSITION_NOTE)
            else:
                summary = (
                    f"remove the fixed position of remote node {target.id}; it uses GPS or a "
                    "connected client's location again"
                )
            return OperationPlan(
                summary=f"{summary} through gateway '{gateway}'",
                changes=changes,
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(prepared["write"], planned, principal)

        return await self._runner.run(
            action=action,
            risk=Risk.WRITE,
            gateway=gateway,
            parameters=parameters,
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- ignored nodes ---------------------------------------------------------

    async def set_ignored(
        self,
        gateway: str,
        node: str,
        ignored_node: str,
        *,
        ignored: bool,
        principal: str | None,
    ) -> OperationResult:
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            target = await self._remote.sender.resolve(gateway, node)
            num, ignored_id = await call_gateway(
                self._caller, gateway, lambda i: resolve_favorite(i, ignored_node)
            )
            if ignored and num == target.num:
                raise ToolFailure("invalid_argument", "a node cannot ignore itself")
            if ignored and num == target.gateway_num:
                raise ToolFailure(
                    "invalid_argument",
                    "ignoring this gateway drops its public key on the remote node, which then "
                    "cannot read further admin commands",
                )
            if ignored:
                message = admin_pb2.AdminMessage(set_ignored_node=num)
            else:
                message = admin_pb2.AdminMessage(remove_ignored_node=num)
            prepared["write"] = _Write(target=target, message=message, check=None, restart=False)
            verb = "ignore" if ignored else "stop ignoring"
            return OperationPlan(
                summary=(
                    f"{verb} {ignored_id} on remote node {target.id} through gateway '{gateway}'"
                ),
                changes=[
                    FieldChange(path=f"{target.id}.ignored.{ignored_id}", current=None, new=ignored)
                ],
                # The remote NodeDB cannot be read, so the command is always sent.
                is_action=True,
                warnings=[IGNORE_NOTE] if ignored else [],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(prepared["write"], planned, principal)

        return await self._runner.run(
            action="remote_node_set_ignored",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, "ignored_node": ignored_node, "ignored": ignored},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- channels --------------------------------------------------------------

    async def list_channels(
        self, gateway: str, node: str, *, index: int | None, principal: str | None
    ) -> RemoteChannelListResult:
        action = "remote_channel_list"
        parameters: dict[str, Any] = {"node": node, "index": index}
        indexes = list(range(MAX_CHANNELS)) if index is None else [_checked_index(index)]
        started = self._clock()
        read: list[channel_pb2.Channel] = []
        warnings: list[str] = []
        unread: list[int] = []
        try:
            target = await self._remote.prepare(gateway, node)
            read_at = self._clock()
            for position, number in enumerate(indexes):
                try:
                    channel, read_warnings = await self._read_channel(
                        target, number, before_write=False
                    )
                except ToolFailure as failure:
                    if not read:
                        raise
                    unread = indexes[position:]
                    warnings.append(
                        f"Reading channel {number} failed ({failure.code}); channels "
                        f"{', '.join(map(str, unread))} were not read. Read them later with "
                        "the index argument."
                    )
                    break
                warnings.extend(read_warnings)
                read.append(channel)
                if index is None and channel.role == channel_pb2.Channel.DISABLED:
                    break
            if index is None and not unread:
                self._remember_channels(target, read, read_at)
        except ToolFailure as failure:
            await self._remote.record_failure(action, gateway, node, parameters, principal, failure)
            raise
        await self._remote.record_read(
            action, gateway, target, parameters, principal, f"read {len(read)} channel(s)"
        )
        return RemoteChannelListResult(
            gateway=gateway,
            node=target.id,
            node_name=target.long_name,
            channels=[RemoteChannel(index=c.index, **channel_view(c)) for c in read],
            unread=unread,
            elapsed_seconds=round(self._clock() - started, 1),
            warnings=warnings,
        )

    async def add_channel(
        self,
        gateway: str,
        node: str,
        settings: ChannelSettingsInput,
        *,
        principal: str | None,
    ) -> OperationResult:
        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            if not settings.name or not settings.psk:
                raise ToolFailure("invalid_argument", "a new channel needs a name and a psk")
            target = await self._remote.sender.resolve(gateway, node)
            current, read_at, warnings = await self._channels_for_add(target)
            check_unique_name(current, settings.name, index=None)
            slot = _first_unused(current)
            if slot is None:
                raise ToolFailure(
                    "no_free_channel",
                    f"all {MAX_CHANNELS} channel slots of remote node {target.id} are in use",
                    hint="Delete an unused secondary channel with remote_channel_delete first.",
                )
            new = channel_pb2.Channel(index=slot.index, role=channel_pb2.Channel.SECONDARY)
            apply_settings(new, settings)
            prepared["write"] = self._channel_write(target, new)
            prepared["list"] = _ChannelList(_replaced(current, [new]), read_at)
            return OperationPlan(
                summary=(
                    f"add channel '{settings.name}' at index {slot.index} on remote node "
                    f"{target.id} through gateway '{gateway}'"
                ),
                changes=diff_channels([slot], [new]),
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            write: _Write = prepared["write"]
            detail = await self._write(write, planned, principal)
            written: _ChannelList = prepared["list"]
            if detail.get("verified"):
                self._remember_channels(write.target, written.channels, written.read_at)
            else:
                self._forget_channels(write.target)
            return detail

        arguments = settings.model_dump(exclude_none=True)
        return await self._runner.run(
            action="remote_channel_add",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, **arguments},
            audit_parameters={"node": node, **redact_psk(arguments)},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def update_channel(
        self,
        gateway: str,
        node: str,
        index: int,
        settings: ChannelSettingsInput,
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            _checked_index(index)
            target = await self._remote.sender.resolve(gateway, node)
            current, warnings = await self._read_channel(target, index)
            if current.role == channel_pb2.Channel.DISABLED:
                raise ToolFailure(
                    "channel_not_found",
                    f"channel {index} of remote node {target.id} is not in use",
                    hint="Use remote_channel_add to create a channel.",
                )
            if (
                settings.name is not None
                and not settings.name
                and current.role == channel_pb2.Channel.SECONDARY
            ):
                raise ToolFailure("invalid_argument", "a secondary channel needs a name")
            new = channel_pb2.Channel()
            new.CopyFrom(current)
            apply_settings(new, settings)
            changes = diff_channels([current], [new])
            dangerous = changes_key(changes)
            summary = (
                f"change channel {index} on remote node {target.id} through gateway '{gateway}'"
            )
            if dangerous:
                summary += (
                    "; nodes still using the old name or key can no longer talk with this "
                    "node on that channel"
                )
                if index == 0:
                    warnings.append(PRIMARY_CHANNEL_WARNING)
            prepared["write"] = self._channel_write(target, new)
            return OperationPlan(
                summary=summary,
                changes=changes,
                risk=Risk.DANGEROUS if dangerous else Risk.WRITE,
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            write = prepared["write"]
            detail = await self._write(write, planned, principal)
            self._update_channels(write.target, [write.message.set_channel], detail.get("verified"))
            return detail

        arguments = {"index": index, **settings.model_dump(exclude_none=True)}
        return await self._runner.run(
            action="remote_channel_set",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"node": node, **arguments},
            audit_parameters={"node": node, **redact_psk(arguments)},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def delete_channel(
        self,
        gateway: str,
        node: str,
        index: int,
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        prepared: dict[str, list[_Write]] = {}

        async def plan() -> OperationPlan:
            if _checked_index(index) == 0:
                raise ToolFailure(
                    "invalid_argument",
                    "the primary channel cannot be deleted",
                    hint="Change it with remote_channel_set instead.",
                )
            target = await self._remote.sender.resolve(gateway, node)
            # This slot up to the first unused one; the later channels move down.
            current, warnings = await self._read_channels(target, index)
            used = [c for c in current if c.role != channel_pb2.Channel.DISABLED]
            updated = [_moved(channel, channel.index - 1) for channel in used[1:]]
            if used:
                updated.append(
                    channel_pb2.Channel(index=used[-1].index, role=channel_pb2.Channel.DISABLED)
                )
            prepared["writes"] = [self._channel_write(target, channel) for channel in updated]
            if len(updated) > 1:
                warnings.append(CHANNEL_SHIFT_NOTE)
            return OperationPlan(
                summary=(
                    f"delete channel {index} on remote node {target.id} through gateway "
                    f"'{gateway}'; its key is lost unless shared elsewhere"
                ),
                changes=diff_channels(used, updated),
                warnings=warnings,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write_channels(prepared["writes"], planned, principal)

        return await self._runner.run(
            action="remote_channel_delete",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"node": node, "index": index},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- keys and reboot -------------------------------------------------------

    async def regenerate_keys(
        self,
        gateway: str,
        node: str,
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            target = await self._remote.sender.resolve(gateway, node)
            request, answer_field, _ = config_request("security")
            answer, warnings = await self._remote.read(target, request, before_write=True)
            security = getattr(answer, answer_field).security
            updated = config_pb2.Config.SecurityConfig()
            updated.CopyFrom(security)
            # A private key that is not 32 bytes makes AdminModule generate a new pair.
            updated.private_key = b""
            updated.public_key = b""
            message = admin_pb2.AdminMessage()
            message.set_config.security.CopyFrom(updated)
            old_key = base64.b64encode(bytes(security.public_key)).decode() or None
            prepared.update(
                write=_Write(target=target, message=message, check=None, restart=False),
                old_key=old_key,
            )
            return OperationPlan(
                summary=(
                    f"make remote node {target.id} generate a new key pair through gateway "
                    f"'{gateway}'"
                ),
                changes=[
                    FieldChange(
                        path="security.public_key", current=old_key, new="(generated by the node)"
                    )
                ],
                is_action=True,
                warnings=[*warnings, *REGENERATE_WARNINGS],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            write: _Write = prepared["write"]
            target = write.target
            detail = await self._write(write, planned, principal)
            detail["new_public_key"] = None
            try:
                await self._admin.send(
                    gateway,
                    [admin_pb2.AdminMessage(remove_by_nodenum=target.num)],
                    after=lambda i: drop_entry(i, target.num),
                )
                result = await self._diagnostics.request_nodeinfo(
                    gateway,
                    target.id,
                    timeout_seconds=self._remote.sender.reply_timeout_seconds,
                    principal=principal,
                )
            except ToolFailure as failure:
                planned.warnings.append(KEY_PENDING_WARNING.format(reason=failure.code))
                return detail
            detail["nodeinfo_outcome"] = result.outcome
            key = (result.user or {}).get("public_key")
            if not key:
                planned.warnings.append(
                    KEY_PENDING_WARNING.format(reason=result.error_reason or result.outcome)
                )
            elif key == prepared["old_key"]:
                planned.warnings.append(SAME_KEY_WARNING)
            else:
                detail["new_public_key"] = key
            return detail

        return await self._runner.run(
            action="remote_security_regenerate_keys",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"node": node},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def reboot(
        self,
        gateway: str,
        node: str,
        *,
        delay_seconds: int,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        prepared: dict[str, _Write] = {}

        async def plan() -> OperationPlan:
            target = await self._remote.sender.resolve(gateway, node)
            prepared["write"] = _Write(
                target=target,
                message=admin_pb2.AdminMessage(reboot_seconds=delay_seconds),
                check=_Check(
                    request=admin_pb2.AdminMessage(get_device_metadata_request=True),
                    reads="device_metadata",
                    expected={},
                    extract=lambda m: {},
                ),
                restart=True,
                delay_seconds=delay_seconds,
            )
            return OperationPlan(
                summary=(
                    f"restart remote node {target.id} in {delay_seconds} s through gateway "
                    f"'{gateway}'"
                ),
                is_action=True,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(prepared["write"], planned, principal, note=REBOOT_NOTE)

        return await self._runner.run(
            action="remote_device_reboot",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"node": node, "delay_seconds": delay_seconds},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
            target=node,
        )

    # --- shared ----------------------------------------------------------------

    async def _write(
        self,
        write: _Write,
        planned: OperationPlan,
        principal: str | None,
        *,
        note: str = READBACK_NOTE,
    ) -> dict[str, Any]:
        """Send the command, then read back right away or start a read-back job.

        The command waits for airtime: it follows the reads that planned it or
        precedes a read-back, so failing on the rate limit here would leave a
        half-done call that cannot succeed under the default limits.
        """
        target = write.target
        sent = await self._remote.send_command(target, write.message, wait_for_airtime=True)
        self._remote.watch_command(sent)
        planned.warnings.extend(self._remote.command_warnings(sent, shadow=False))
        detail: dict[str, Any] = {
            "remote_acknowledged": sent.acknowledged,
            "firmware_version": sent.record.firmware,
            "expect_restart": write.restart,
        }
        check = write.check
        if check is None:
            return detail
        if write.restart:
            # The node makes a new passkey after the restart.
            self._remote.sender.forget_session(target)
            job_id = await self._jobs.start_readback(
                ReadbackPlan(
                    gateway=target.gateway,
                    node_num=target.num,
                    node_id=target.id,
                    node_name=target.long_name,
                    reads=check.reads,
                    expected=check.expected,
                    attempt=lambda: self._read_back(target, check, principal),
                    delay_seconds=self._readback_delay + write.delay_seconds,
                    attempts=READBACK_ATTEMPTS,
                    spacing_seconds=self._readback_spacing,
                    timeout_seconds=round(self._remote.sender.reply_timeout_seconds),
                    principal=principal,
                )
            )
            detail["readback_job_id"] = job_id
            planned.warnings.append(note.format(job=job_id))
            return detail
        attempt = await self._read_back(target, check, principal)
        detail["verified"] = attempt.verified
        if attempt.mismatched_fields:
            detail["mismatched_fields"] = attempt.mismatched_fields
            planned.warnings.append(
                MISMATCH_WARNING.format(fields=", ".join(attempt.mismatched_fields))
            )
        if attempt.verified is None:
            planned.warnings.append(NOT_VERIFIED_WARNING.format(reason=attempt.error_reason))
        return detail

    async def _read_back(
        self, target: RemoteTarget, check: _Check, principal: str | None
    ) -> ReadbackAttempt:
        started = self._clock()
        sent_at = int(self._now())
        parameters = {"node": target.id, "reads": check.reads}

        def elapsed() -> float:
            return round(self._clock() - started, 1)

        try:
            answer, _ = await self._remote.read(target, check.request, wait_for_airtime=True)
        except ToolFailure as failure:
            await self._audit.record(
                action="remote_readback",
                principal=principal,
                gateway_id=target.gateway,
                target=target.id,
                parameters=parameters,
                outcome="failure",
                detail=str(failure),
            )
            return ReadbackAttempt(
                outcome="no_response" if failure.code == "remote_no_response" else "failed",
                sent_at=sent_at,
                elapsed_seconds=elapsed(),
                error_reason=failure.code,
                final=failure.code in _FINAL_FAILURES,
            )
        actual = check.extract(answer)
        mismatched = sorted(p for p, v in check.expected.items() if actual.get(p) != v)
        await self._audit.record(
            action="remote_readback",
            principal=principal,
            gateway_id=target.gateway,
            target=target.id,
            parameters=parameters,
            outcome="success",
            detail=f"read back {check.reads}"
            + (f"; differs: {', '.join(mismatched)}" if mismatched else ""),
        )
        return ReadbackAttempt(
            outcome="received",
            sent_at=sent_at,
            elapsed_seconds=elapsed(),
            verified=not mismatched,
            mismatched_fields=mismatched,
        )

    async def _read_channel(
        self, target: RemoteTarget, index: int, *, before_write: bool = True
    ) -> tuple[channel_pb2.Channel, list[str]]:
        # The request carries index + 1, because 0 would read as not set.
        answer, warnings = await self._remote.read(
            target,
            admin_pb2.AdminMessage(get_channel_request=index + 1),
            wait_for_airtime=True,
            before_write=before_write,
        )
        channel = channel_pb2.Channel()
        channel.CopyFrom(answer.get_channel_response)
        channel.index = index
        return channel, warnings

    async def _read_channels(
        self, target: RemoteTarget, start: int
    ) -> tuple[list[channel_pb2.Channel], list[str]]:
        """Read from `start` up to and including the first unused slot."""
        channels: list[channel_pb2.Channel] = []
        warnings: list[str] = []
        for number in range(start, MAX_CHANNELS):
            channel, read_warnings = await self._read_channel(target, number)
            channels.append(channel)
            warnings.extend(read_warnings)
            if channel.role == channel_pb2.Channel.DISABLED:
                break
        return channels, warnings

    async def _channels_for_add(
        self, target: RemoteTarget
    ) -> tuple[list[channel_pb2.Channel], float, list[str]]:
        """All slots, from a recent list when there is one, and when they were read.

        A recent list still gets its first unused slot read again, so a channel
        another admin added since is never overwritten.
        """
        known = self._recent_channels(target)
        slot = _first_unused(known.channels) if known is not None else None
        if known is not None and slot is not None:
            channel, warnings = await self._read_channel(target, slot.index)
            if channel.role == channel_pb2.Channel.DISABLED:
                return known.channels, known.read_at, warnings
            self._forget_channels(target)
        read_at = self._clock()
        read, warnings = await self._read_channels(target, 0)
        return _all_slots(read), read_at, warnings

    def _recent_channels(self, target: RemoteTarget) -> _ChannelList | None:
        known = self._channel_lists.get((target.gateway, target.num))
        if known is None or self._clock() - known.read_at > CHANNEL_LIST_REUSE_SECONDS:
            return None
        return _ChannelList(list(known.channels), known.read_at)

    def _remember_channels(
        self, target: RemoteTarget, read: list[channel_pb2.Channel], read_at: float
    ) -> None:
        self._channel_lists[(target.gateway, target.num)] = _ChannelList(_all_slots(read), read_at)

    def _forget_channels(self, target: RemoteTarget) -> None:
        self._channel_lists.pop((target.gateway, target.num), None)

    def _update_channels(
        self, target: RemoteTarget, written: list[channel_pb2.Channel], verified: bool | None
    ) -> None:
        """Keep a known list in step with channels written; drop it when unsure."""
        known = self._channel_lists.get((target.gateway, target.num))
        if known is None:
            return
        if not verified:
            self._forget_channels(target)
            return
        known.channels = _replaced(known.channels, written)

    async def _write_channels(
        self, writes: list[_Write], planned: OperationPlan, principal: str | None
    ) -> dict[str, Any]:
        """Send channel writes in index order and stop at the first failure.

        A failure after the first write leaves the list partly moved: the moved
        channel then sits in two slots, and no channel is lost.
        """
        results: list[dict[str, Any]] = []
        for position, write in enumerate(writes):
            try:
                detail = await self._write(write, planned, principal)
            except ToolFailure as failure:
                self._forget_channels(write.target)
                if not results:
                    raise
                done = ", ".join(str(w.message.set_channel.index) for w in writes[:position])
                rest = ", ".join(str(w.message.set_channel.index) for w in writes[position:])
                raise ToolFailure(
                    failure.code,
                    f"{failure.message}; channel slots {done} were already written, "
                    f"{rest} were not",
                    hint=(
                        "Check the list with remote_channel_list; a moved channel may now "
                        "appear twice. Delete the duplicate once the node answers again."
                    ),
                ) from failure
            results.append({"index": write.message.set_channel.index, **detail})
        planned.warnings[:] = list(dict.fromkeys(planned.warnings))
        verified = [r.get("verified") for r in results]
        target = writes[0].target
        overall = None if None in verified else all(verified)
        self._update_channels(target, [w.message.set_channel for w in writes], overall)
        return {
            "remote_acknowledged": all(r["remote_acknowledged"] for r in results),
            "firmware_version": results[-1]["firmware_version"],
            "expect_restart": False,
            "verified": overall,
            "writes": results,
        }

    def _channel_write(self, target: RemoteTarget, channel: channel_pb2.Channel) -> _Write:
        index = channel.index
        return _Write(
            target=target,
            message=admin_pb2.AdminMessage(set_channel=channel),
            check=_Check(
                request=admin_pb2.AdminMessage(get_channel_request=index + 1),
                reads=f"channel[{index}]",
                expected=channel_state(channel),
                extract=lambda m: channel_state(_indexed(m.get_channel_response, index)),
            ),
            restart=False,
        )


def _all_slots(read: list[channel_pb2.Channel]) -> list[channel_pb2.Channel]:
    """Every slot, those after the read ones unused."""
    by_index = {channel.index: channel for channel in read}
    return [
        by_index.get(i, channel_pb2.Channel(index=i, role=channel_pb2.Channel.DISABLED))
        for i in range(MAX_CHANNELS)
    ]


def _replaced(
    channels: list[channel_pb2.Channel], written: list[channel_pb2.Channel]
) -> list[channel_pb2.Channel]:
    by_index = {channel.index: channel for channel in written}
    return [by_index.get(channel.index, channel) for channel in channels]


def _first_unused(channels: list[channel_pb2.Channel]) -> channel_pb2.Channel | None:
    return next((c for c in channels[1:] if c.role == channel_pb2.Channel.DISABLED), None)


def _moved(channel: channel_pb2.Channel, index: int) -> channel_pb2.Channel:
    moved = channel_pb2.Channel()
    moved.CopyFrom(channel)
    moved.index = index
    return moved


def check_section(section: str, values: dict[str, Any]) -> None:
    if section not in WRITABLE_CONFIG_SECTIONS and section not in WRITABLE_MODULE_SECTIONS:
        raise ToolFailure(
            "invalid_argument",
            f"section '{section}' cannot be written",
            hint="Writable sections: "
            + ", ".join((*WRITABLE_CONFIG_SECTIONS, *WRITABLE_MODULE_SECTIONS)),
        )
    if not values:
        raise ToolFailure("invalid_argument", "values must name at least one field")


def check_admin_keys(security: Any, target: RemoteTarget) -> None:
    keys = [bytes(key) for key in security.admin_key]
    if base64.b64decode(target.gateway_key) not in keys:
        raise ToolFailure(
            "remote_lockout",
            f"the new security.admin_key of remote node {target.id} does not hold this "
            "gateway's public key, so the node would stop accepting its admin commands",
            hint=(
                "Keep the gateway's key (remote_admin_key_info) in the list; a node holds up "
                "to three admin keys."
            ),
        )


def read_gateway_lora(interface: MeshInterfaceLike) -> config_pb2.Config.LoRaConfig:
    lora = config_pb2.Config.LoRaConfig()
    lora.CopyFrom(interface.localNode.localConfig.lora)
    return lora


def radio_settings(lora: Any) -> tuple[Any, ...]:
    """The LoRa values that decide which radio channel a node uses."""
    common = (lora.region, lora.frequency_offset, lora.channel_num, lora.override_frequency)
    if lora.use_preset:
        return (*common, True, lora.modem_preset)
    return (*common, False, lora.bandwidth, lora.spread_factor, lora.coding_rate)


def leaves_radio(current: Any, updated: Any, gateway: Any) -> bool:
    """Whether the change moves the node to radio settings the gateway does not use."""
    new = radio_settings(updated)
    return new != radio_settings(current) and new != radio_settings(gateway)


def expects_restart(prefix: str, section: str, fields: set[str]) -> bool:
    if not fields:
        return False
    if prefix == "module_config":
        return section not in _NO_RESTART_MODULES
    watched = _RESTART_FIELDS.get(section)
    return watched is None or bool(fields & watched)


def owner_view(user: mesh_pb2.User) -> dict[str, Any]:
    return {
        "long_name": user.long_name,
        "short_name": user.short_name,
        "is_unmessagable": bool(user.is_unmessagable),
    }


def channel_state(channel: channel_pb2.Channel) -> dict[str, Any]:
    prefix = f"channel[{channel.index}]"
    state = {f"{prefix}.{key}": value for key, value in channel_view(channel).items()}
    if channel.role != channel_pb2.Channel.DISABLED:
        state[f"{prefix}.psk"] = fingerprint(base64.b64encode(bytes(channel.settings.psk)).decode())
    return state


def flatten(values: Mapping[str, Any], prefix: str) -> dict[str, Any]:
    flat: dict[str, Any] = {}
    for key, value in values.items():
        path = f"{prefix}.{key}"
        if isinstance(value, Mapping):
            flat.update(flatten(value, path))
        else:
            flat[path] = value
    return flat


def comparable(flat: dict[str, Any]) -> dict[str, Any]:
    """Secret values replaced by fingerprints, so they can be compared and stored."""
    return {
        path: fingerprint(value) if path in SECRET_FIELDS and value else value
        for path, value in flat.items()
    }


def fingerprint(value: Any) -> str:
    digest = hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()
    return f"sha256:{digest}"


def _merged(current: Message, values: dict[str, Any], section: str) -> Message:
    updated = type(current)()
    updated.CopyFrom(current)
    try:
        json_format.ParseDict(values, updated)
    except json_format.ParseError as exc:
        raise ToolFailure(
            "invalid_argument",
            str(exc).split("\n")[0],
            hint=f"Use remote_config_get with section '{section}' to see field names and values.",
        ) from None
    return updated


def _indexed(channel: channel_pb2.Channel, index: int) -> channel_pb2.Channel:
    copy = channel_pb2.Channel()
    copy.CopyFrom(channel)
    copy.index = index
    return copy


def _checked_index(index: int) -> int:
    if not 0 <= index < MAX_CHANNELS:
        raise ToolFailure(
            "invalid_argument", f"channel index must be 0 to {MAX_CHANNELS - 1}, got {index}"
        )
    return index


def _matches(path: str, fields: frozenset[str]) -> bool:
    return any(path == f or path.startswith(f + ".") for f in fields)


def _hide_secret(change: FieldChange) -> FieldChange:
    if change.path not in SECRET_FIELDS:
        return change
    return FieldChange(
        path=change.path,
        current=REDACTED if change.current else change.current,
        new=REDACTED if change.new else change.new,
    )


def _audit_values(section: str, values: dict[str, Any]) -> dict[str, Any]:
    return {
        key: REDACTED if f"{section}.{snake_case(key)}" in SECRET_FIELDS and value else value
        for key, value in values.items()
    }
