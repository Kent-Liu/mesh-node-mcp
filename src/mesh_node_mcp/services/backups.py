"""Node configuration snapshots kept by the service, and restoring them.

A snapshot covers what the official CLI exports as a device profile (owner
names, channels, config and module config sections, fixed position, ringtone
and canned messages), plus the unmessagable and licensed flags and every
channel slot as it is. Parts are read from the node with admin get requests
rather than from the SDK's copy, which misses changes other clients made after
the service connected. The fixed position is the exception: the firmware has
no request for it, so it comes from the node's own NodeDB entry, as in the CLI.

Snapshots contain secrets (private key, Wi-Fi password, channel and MQTT
keys). They stay in the service database; results and previews never show them.

A restore writes only the parts that differ from the node, in the CLI's order,
inside one edit transaction so the node saves and restarts once. It is refused
for a node other than the one the snapshot came from, because that would copy
the node's identity and key pair.
"""

from __future__ import annotations

import base64
import json
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from google.protobuf.message import Message
from meshtastic.protobuf import (
    admin_pb2,
    channel_pb2,
    config_pb2,
    mesh_pb2,
    module_config_pb2,
)
from pydantic import BaseModel, Field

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
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.channel_admin import MAX_CHANNELS, channel_view, diff_channels
from mesh_node_mcp.services.node_settings import read_fixed_position
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.protobuf import message_to_dict
from mesh_node_mcp.services.security_keys import KEY_CHANGE_WARNINGS
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    BackupRecord,
    delete_backup,
    get_backup,
    insert_backup,
    list_backups,
)

SNAPSHOT_FORMAT = 1

_ConfigType = admin_pb2.AdminMessage.ConfigType
_ModuleType = admin_pb2.AdminMessage.ModuleConfigType

CONFIG_TYPES: dict[str, admin_pb2.AdminMessage.ConfigType.ValueType] = {
    "device": _ConfigType.DEVICE_CONFIG,
    "position": _ConfigType.POSITION_CONFIG,
    "power": _ConfigType.POWER_CONFIG,
    "network": _ConfigType.NETWORK_CONFIG,
    "display": _ConfigType.DISPLAY_CONFIG,
    "lora": _ConfigType.LORA_CONFIG,
    "bluetooth": _ConfigType.BLUETOOTH_CONFIG,
    "security": _ConfigType.SECURITY_CONFIG,
}

MODULE_TYPES: dict[str, admin_pb2.AdminMessage.ModuleConfigType.ValueType] = {
    "mqtt": _ModuleType.MQTT_CONFIG,
    "serial": _ModuleType.SERIAL_CONFIG,
    "external_notification": _ModuleType.EXTNOTIF_CONFIG,
    "store_forward": _ModuleType.STOREFORWARD_CONFIG,
    "range_test": _ModuleType.RANGETEST_CONFIG,
    "telemetry": _ModuleType.TELEMETRY_CONFIG,
    "canned_message": _ModuleType.CANNEDMSG_CONFIG,
    "audio": _ModuleType.AUDIO_CONFIG,
    "remote_hardware": _ModuleType.REMOTEHARDWARE_CONFIG,
    "neighbor_info": _ModuleType.NEIGHBORINFO_CONFIG,
    "ambient_lighting": _ModuleType.AMBIENTLIGHTING_CONFIG,
    "detection_sensor": _ModuleType.DETECTIONSENSOR_CONFIG,
    "paxcounter": _ModuleType.PAXCOUNTER_CONFIG,
    "statusmessage": _ModuleType.STATUSMESSAGE_CONFIG,
    "traffic_management": _ModuleType.TRAFFICMANAGEMENT_CONFIG,
    "tak": _ModuleType.TAK_CONFIG,
}

PLAIN_PARTS = ("owner", "fixed_position", "channels", "canned_messages", "ringtone")
ALL_PARTS: tuple[str, ...] = (
    *PLAIN_PARTS[:2],
    *(f"config.{s}" for s in CONFIG_TYPES),
    *(f"module_config.{s}" for s in MODULE_TYPES),
    *PLAIN_PARTS[2:],
)

# Answered by optional firmware modules, which do not answer at all when left
# out of the build; a short single attempt keeps a backup from stalling.
OPTIONAL_QUERY_SECONDS = 4.0

SECRET_PATHS = frozenset(
    {
        "config.security.private_key",
        "config.network.wifi_psk",
        "module_config.mqtt.password",
    }
)

KEY_PATHS = frozenset({"config.security.private_key", "config.security.public_key"})

RADIO_WARNING = (
    "The node returns to the backed-up radio settings and channels; nodes still using "
    "the current ones stop hearing it."
)
NETWORK_WARNING = (
    "Network settings change; if the backed-up Wi-Fi or address settings do not work "
    "where the node is now, it loses its connection to this service."
)


@dataclass
class Snapshot:
    owner: mesh_pb2.User | None = None
    fixed_position: dict[str, Any] | None = None
    config: dict[str, Message] = field(default_factory=dict)
    module_config: dict[str, Message] = field(default_factory=dict)
    channels: list[channel_pb2.Channel] = field(default_factory=list)
    canned_messages: str | None = None
    ringtone: str | None = None
    # Parts the node could not provide, for example modules its firmware lacks.
    missing: list[str] = field(default_factory=list)

    def parts(self) -> list[str]:
        """Parts this snapshot holds, in the order of ALL_PARTS."""
        present = {
            "owner": self.owner is not None,
            "fixed_position": self.fixed_position is not None,
            "channels": bool(self.channels),
            "canned_messages": self.canned_messages is not None,
            "ringtone": self.ringtone is not None,
            **{f"config.{s}": True for s in self.config},
            **{f"module_config.{s}": True for s in self.module_config},
        }
        return [p for p in ALL_PARTS if present.get(p, False)]

    def to_json(self) -> str:
        def encode(message: Message) -> str:
            return base64.b64encode(message.SerializeToString()).decode()

        return json.dumps(
            {
                "format": SNAPSHOT_FORMAT,
                "owner": encode(self.owner) if self.owner is not None else None,
                "fixed_position": self.fixed_position,
                "config": {k: encode(v) for k, v in self.config.items()},
                "module_config": {k: encode(v) for k, v in self.module_config.items()},
                "channels": [encode(c) for c in self.channels],
                "canned_messages": self.canned_messages,
                "ringtone": self.ringtone,
                "missing": self.missing,
            }
        )

    @classmethod
    def from_json(cls, text: str) -> Snapshot:
        data = json.loads(text)
        if data.get("format") != SNAPSHOT_FORMAT:
            raise ToolFailure(
                "invalid_argument",
                f"backup format {data.get('format')} is not supported by this version",
            )

        def decode[M: Message](message: M, value: str) -> M:
            message.ParseFromString(base64.b64decode(value))
            return message

        config_type = config_pb2.Config
        module_type = module_config_pb2.ModuleConfig
        return cls(
            owner=decode(mesh_pb2.User(), data["owner"]) if data.get("owner") else None,
            fixed_position=data.get("fixed_position"),
            config={
                k: decode(getattr(config_type(), k).__class__(), v)
                for k, v in data.get("config", {}).items()
            },
            module_config={
                k: decode(getattr(module_type(), k).__class__(), v)
                for k, v in data.get("module_config", {}).items()
            },
            channels=[decode(channel_pb2.Channel(), c) for c in data.get("channels", [])],
            canned_messages=data.get("canned_messages"),
            ringtone=data.get("ringtone"),
            missing=list(data.get("missing", [])),
        )


class BackupInfo(BaseModel):
    id: int
    created_at: datetime
    gateway: str = Field(description="Gateway the backup was taken through")
    node_id: str
    long_name: str | None
    firmware: str | None
    note: str | None


class ChannelSummary(BaseModel):
    index: int
    role: str
    name: str | None = None


class BackupCreated(BaseModel):
    backup: BackupInfo
    parts: list[str] = Field(description="Parts stored in the backup")
    channels: list[ChannelSummary] = Field(description="Enabled channel slots in the backup")
    secrets_stored: list[str] = Field(
        description="Secret fields kept in the service database; their values are never shown"
    )
    missing: list[str] = Field(
        description="Parts the node did not provide, for example modules its firmware lacks"
    )
    elapsed_seconds: float


class BackupListResult(BaseModel):
    backups: list[BackupInfo]


@dataclass(frozen=True, slots=True)
class NodeIdentity:
    num: int
    id: str
    long_name: str | None
    firmware: str | None


class BackupService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        runner: OperationRunner,
        admin: AdminSender,
        database: Database,
        audit: AuditLog,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._runner = runner
        self._admin = admin
        self._database = database
        self._audit = audit

    async def create(
        self, gateway: str, *, note: str | None = None, principal: str | None
    ) -> BackupCreated:
        started = time.monotonic()
        identity = await call_gateway(self._caller, gateway, read_identity)
        snapshot = await self.capture(gateway, set(ALL_PARTS))
        record = BackupRecord(
            created_at=int(time.time()),
            gateway_id=gateway,
            node_num=identity.num,
            node_id=identity.id,
            long_name=identity.long_name,
            firmware=identity.firmware,
            note=note,
            principal=principal,
            data=snapshot.to_json(),
        )
        backup_id = await self._database.run(lambda conn: insert_backup(conn, record))
        await self._audit.record(
            action="config_backup",
            principal=principal,
            gateway_id=gateway,
            target=identity.id,
            parameters={"note": note} if note else None,
            outcome="success",
            detail=f"backup {backup_id}",
        )
        return BackupCreated(
            backup=_info(record, backup_id),
            parts=snapshot.parts(),
            channels=[
                ChannelSummary(index=c.index, role=view["role"], name=view.get("name"))
                for c in snapshot.channels
                if (view := channel_view(c))["role"] != "DISABLED"
            ],
            secrets_stored=stored_secrets(snapshot),
            missing=snapshot.missing,
            elapsed_seconds=round(time.monotonic() - started, 1),
        )

    async def list_stored(self, *, node: str | None = None, limit: int = 50) -> BackupListResult:
        node_num = parse_node_num(node) if node else None
        records = await self._database.run(
            lambda conn: list_backups(conn, node_num=node_num, limit=limit)
        )
        return BackupListResult(backups=[_info(r, r.id or 0) for r in records])

    async def delete(self, backup_id: int, *, principal: str | None) -> OperationResult:
        record = await self._load(backup_id)

        async def plan() -> OperationPlan:
            return OperationPlan(
                summary=f"delete backup {backup_id} of {record.node_id} from the service",
                changes=[FieldChange(path=f"backup[{backup_id}]", current="stored", new="deleted")],
            )

        async def apply(planned: OperationPlan) -> None:
            await self._database.run(lambda conn: delete_backup(conn, backup_id))

        return await self._runner.run(
            action="config_backup_delete",
            risk=Risk.WRITE,
            gateway=record.gateway_id,
            parameters={"backup_id": backup_id},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=record.node_id,
            check_writable=False,
        )

    async def restore(
        self,
        gateway: str,
        backup_id: int,
        *,
        parts: list[str] | None = None,
        principal: str | None,
        confirmation_code: str | None = None,
    ) -> OperationResult:
        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            selected = select_parts(parts)
            record = await self._load(backup_id)
            identity = await call_gateway(self._caller, gateway, read_identity)
            if record.node_num != identity.num:
                raise ToolFailure(
                    "invalid_argument",
                    f"backup {backup_id} belongs to {record.node_id}, not to {identity.id} "
                    f"on gateway '{gateway}'",
                    hint="Restoring onto another node would copy that node's identity and "
                    "key pair; use config_backup_list to find this node's backups.",
                )
            backup = Snapshot.from_json(record.data)
            wanted = selected & set(backup.parts())
            if not wanted:
                raise ToolFailure(
                    "invalid_argument",
                    "the backup contains none of the requested parts",
                    hint="Available parts: " + ", ".join(backup.parts()),
                )
            current = await self.capture(gateway, wanted)
            restore = plan_restore(current, backup, wanted)
            prepared.update(restore=restore, backup=backup)
            transport = lookup_status(self._statuses, gateway).transport
            return OperationPlan(
                summary=_restore_summary(backup_id, record, restore),
                changes=restore.changes,
                warnings=restore.warnings(transport),
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            restore: RestorePlan = prepared["restore"]
            report = await self._admin.send(
                gateway, restore.messages(), after=lambda i: restore.refresh(i)
            )
            detail = report.as_detail()
            if restore.skipped:
                detail["not_restored"] = restore.skipped
            return detail

        return await self._runner.run(
            action="config_restore",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"backup_id": backup_id, "parts": sorted(parts) if parts else None},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
        )

    async def capture(self, gateway: str, parts: set[str]) -> Snapshot:
        """Read the requested parts from the node."""
        snapshot = Snapshot()
        query = self._admin.query
        if "owner" in parts:
            answer = await query(
                gateway,
                admin_pb2.AdminMessage(get_owner_request=True),
                answer="get_owner_response",
            )
            snapshot.owner = answer.get_owner_response
        if "fixed_position" in parts:
            snapshot.fixed_position = await call_gateway(self._caller, gateway, read_fixed_position)
        for section, config_type in CONFIG_TYPES.items():
            if f"config.{section}" not in parts:
                continue
            answer = await query(
                gateway,
                admin_pb2.AdminMessage(get_config_request=config_type),
                answer="get_config_response",
            )
            response = answer.get_config_response
            if response.WhichOneof("payload_variant") == section:
                snapshot.config[section] = getattr(response, section)
            else:
                snapshot.missing.append(f"config.{section}")
        for section, module_type in MODULE_TYPES.items():
            if f"module_config.{section}" not in parts:
                continue
            answer = await query(
                gateway,
                admin_pb2.AdminMessage(get_module_config_request=module_type),
                answer="get_module_config_response",
            )
            response = answer.get_module_config_response
            # Firmware older than the module answers with an empty section.
            if response.WhichOneof("payload_variant") == section:
                snapshot.module_config[section] = getattr(response, section)
            else:
                snapshot.missing.append(f"module_config.{section}")
        if "channels" in parts:
            for index in range(MAX_CHANNELS):
                # The request carries the index plus one, so that 0 means unset.
                answer = await query(
                    gateway,
                    admin_pb2.AdminMessage(get_channel_request=index + 1),
                    answer="get_channel_response",
                )
                snapshot.channels.append(answer.get_channel_response)
        if "canned_messages" in parts:
            answer = await self._optional_query(
                gateway,
                admin_pb2.AdminMessage(get_canned_message_module_messages_request=True),
                "get_canned_message_module_messages_response",
            )
            if answer is None:
                snapshot.missing.append("canned_messages")
            else:
                snapshot.canned_messages = answer.get_canned_message_module_messages_response
        if "ringtone" in parts:
            answer = await self._optional_query(
                gateway, admin_pb2.AdminMessage(get_ringtone_request=True), "get_ringtone_response"
            )
            if answer is None:
                snapshot.missing.append("ringtone")
            else:
                snapshot.ringtone = answer.get_ringtone_response
        return snapshot

    async def _optional_query(
        self, gateway: str, request: admin_pb2.AdminMessage, answer: str
    ) -> admin_pb2.AdminMessage | None:
        try:
            return await self._admin.query(
                gateway,
                request,
                answer=answer,
                attempts=1,
                timeout_seconds=OPTIONAL_QUERY_SECONDS,
            )
        except ToolFailure as failure:
            if failure.code == "gateway_timeout":
                return None
            raise

    async def _load(self, backup_id: int) -> BackupRecord:
        record = await self._database.run(lambda conn: get_backup(conn, backup_id))
        if record is None:
            raise ToolFailure(
                "invalid_argument",
                f"no backup with id {backup_id}",
                hint="Call config_backup_list to see the stored backups.",
            )
        return record


@dataclass
class RestorePlan:
    backup: Snapshot
    owner: bool = False
    fixed_position: str | None = None  # "set" or "remove"
    config: list[str] = field(default_factory=list)
    module_config: list[str] = field(default_factory=list)
    channels: list[int] = field(default_factory=list)
    canned_messages: bool = False
    ringtone: bool = False
    changes: list[FieldChange] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)

    def warnings(self, transport: str) -> list[str]:
        result = []
        if self.config or self.module_config:
            result.append(RESTART_WARNING)
        if "lora" in self.config or self.channels:
            result.append(RADIO_WARNING)
        if transport == "tcp" and "network" in self.config:
            result.append(NETWORK_WARNING)
        if any(c.path in KEY_PATHS for c in self.changes):
            result.extend(KEY_CHANGE_WARNINGS)
        return result

    def messages(self) -> list[admin_pb2.AdminMessage]:
        """Admin messages in the order the official CLI applies a profile."""
        backup = self.backup
        result: list[admin_pb2.AdminMessage] = []
        if self.owner and backup.owner is not None:
            owner = mesh_pb2.User(
                long_name=backup.owner.long_name,
                short_name=backup.owner.short_name,
                is_licensed=backup.owner.is_licensed,
            )
            if backup.owner.HasField("is_unmessagable"):
                owner.is_unmessagable = backup.owner.is_unmessagable
            result.append(admin_pb2.AdminMessage(set_owner=owner))
        result += [admin_pb2.AdminMessage(set_channel=backup.channels[i]) for i in self.channels]
        if self.canned_messages and backup.canned_messages is not None:
            result.append(
                admin_pb2.AdminMessage(set_canned_message_module_messages=backup.canned_messages)
            )
        if self.ringtone and backup.ringtone is not None:
            result.append(admin_pb2.AdminMessage(set_ringtone_message=backup.ringtone))
        position = backup.fixed_position or {}
        if self.fixed_position == "set":
            result.append(
                admin_pb2.AdminMessage(
                    set_fixed_position=mesh_pb2.Position(
                        latitude_i=round(position["latitude"] * 1e7),
                        longitude_i=round(position["longitude"] * 1e7),
                        altitude=int(position.get("altitude") or 0),
                    )
                )
            )
        elif self.fixed_position == "remove":
            result.append(admin_pb2.AdminMessage(remove_fixed_position=True))
        for section in self.config:
            message = admin_pb2.AdminMessage()
            getattr(message.set_config, section).CopyFrom(backup.config[section])
            result.append(message)
        for section in self.module_config:
            message = admin_pb2.AdminMessage()
            getattr(message.set_module_config, section).CopyFrom(backup.module_config[section])
            result.append(message)
        return result

    def refresh(self, interface: MeshInterfaceLike) -> None:
        """Bring the SDK's copy in line with what was written."""
        backup = self.backup
        local = interface.localNode
        for section in self.config:
            getattr(local.localConfig, section).CopyFrom(backup.config[section])
        for section in self.module_config:
            getattr(local.moduleConfig, section).CopyFrom(backup.module_config[section])
        for index in self.channels:
            local.channels[index].CopyFrom(backup.channels[index])
        own = _own_entry(interface)
        if own is None:
            return
        if self.owner and backup.owner is not None:
            user = own.setdefault("user", {})
            user.update(
                longName=backup.owner.long_name,
                shortName=backup.owner.short_name,
                isLicensed=backup.owner.is_licensed,
                isUnmessagable=backup.owner.is_unmessagable,
            )
        if "security" in self.config:
            own.setdefault("user", {})["publicKey"] = base64.b64encode(
                backup.config["security"].public_key  # type: ignore[attr-defined]
            ).decode()
        position = backup.fixed_position or {}
        if self.fixed_position == "set":
            own.setdefault("position", {}).update(
                latitude=position["latitude"],
                longitude=position["longitude"],
                altitude=position.get("altitude") or 0,
                locationSource="LOC_MANUAL",
            )


def plan_restore(current: Snapshot, backup: Snapshot, parts: set[str]) -> RestorePlan:
    """Work out which parts differ and describe the changes without secrets."""
    plan = RestorePlan(backup=backup)
    changes = plan.changes
    if "owner" in parts and backup.owner is not None and current.owner is not None:
        before, after = _owner_view(current.owner), _owner_view(backup.owner)
        if before != after:
            plan.owner = True
            changes += compute_changes(before, after, prefix="owner")
    if "fixed_position" in parts and backup.fixed_position is not None:
        before = current.fixed_position or {"fixed_position": False}
        after = backup.fixed_position
        if after.get("fixed_position"):
            diff = compute_changes(before, after, prefix="position")
            if diff:
                plan.fixed_position = "set"
                changes += diff
        elif before.get("fixed_position"):
            plan.fixed_position = "remove"
            changes.append(FieldChange(path="position.fixed_position", current=True, new=False))
    for section, wanted in backup.config.items():
        if f"config.{section}" not in parts:
            continue
        have = current.config.get(section)
        if have is None:
            plan.skipped.append(f"config.{section}")
        elif have != wanted:
            plan.config.append(section)
            changes += _section_changes(f"config.{section}", have, wanted)
    for section, wanted in backup.module_config.items():
        if f"module_config.{section}" not in parts:
            continue
        have = current.module_config.get(section)
        if have is None:
            plan.skipped.append(f"module_config.{section}")
        elif have != wanted:
            plan.module_config.append(section)
            changes += _section_changes(f"module_config.{section}", have, wanted)
    if "channels" in parts and backup.channels:
        for old, new in zip(current.channels, backup.channels, strict=False):
            if old != new:
                plan.channels.append(new.index)
                shown = diff_channels([old], [new])
                changes += shown or [
                    FieldChange(
                        path=f"channel[{new.index}].settings",
                        current="current settings",
                        new="settings from the backup",
                    )
                ]
    for name in ("canned_messages", "ringtone"):
        wanted_text = getattr(backup, name)
        if name in parts and wanted_text is not None:
            have_text = getattr(current, name)
            if have_text is None:
                plan.skipped.append(name)
            elif have_text != wanted_text:
                setattr(plan, name, True)
                changes.append(FieldChange(path=name, current=have_text, new=wanted_text))
    return plan


def _section_changes(prefix: str, current: Message, wanted: Message) -> list[FieldChange]:
    changes = compute_changes(message_to_dict(current), message_to_dict(wanted), prefix=prefix)
    shown = [_hide_secret(c) for c in changes]
    # Unknown or unset-versus-default differences can leave nothing to show.
    return shown or [
        FieldChange(path=prefix, current="current settings", new="settings from the backup")
    ]


def _hide_secret(change: FieldChange) -> FieldChange:
    if change.path not in SECRET_PATHS:
        return change
    return FieldChange(
        path=change.path,
        current=REDACTED if change.current else change.current,
        new=REDACTED if change.new else change.new,
    )


def _owner_view(user: mesh_pb2.User) -> dict[str, Any]:
    return {
        "long_name": user.long_name,
        "short_name": user.short_name,
        "is_unmessagable": bool(user.is_unmessagable),
        "is_licensed": bool(user.is_licensed),
    }


def select_parts(parts: list[str] | None) -> set[str]:
    """Expand 'config' and 'module_config' and check the names."""
    if not parts:
        return set(ALL_PARTS)
    selected: set[str] = set()
    for part in parts:
        if part in ("config", "module_config"):
            selected |= {p for p in ALL_PARTS if p.startswith(part + ".")}
        elif part in ALL_PARTS:
            selected.add(part)
        else:
            raise ToolFailure(
                "invalid_argument",
                f"unknown part '{part}'",
                hint="Parts: config, module_config, " + ", ".join(ALL_PARTS),
            )
    return selected


def stored_secrets(snapshot: Snapshot) -> list[str]:
    secrets = []
    security = snapshot.config.get("security")
    if security is not None and security.private_key:  # type: ignore[attr-defined]
        secrets.append("config.security.private_key")
    network = snapshot.config.get("network")
    if network is not None and network.wifi_psk:  # type: ignore[attr-defined]
        secrets.append("config.network.wifi_psk")
    mqtt = snapshot.module_config.get("mqtt")
    if mqtt is not None and mqtt.password:  # type: ignore[attr-defined]
        secrets.append("module_config.mqtt.password")
    secrets += [
        f"channel[{c.index}].psk"
        for c in snapshot.channels
        if c.role != channel_pb2.Channel.DISABLED and len(c.settings.psk) > 1
    ]
    return secrets


def read_identity(interface: MeshInterfaceLike) -> NodeIdentity:
    num = int(interface.myInfo.my_node_num)
    user = (_own_entry(interface) or {}).get("user") or {}
    metadata = getattr(interface, "metadata", None)
    firmware = getattr(metadata, "firmware_version", None) or None
    return NodeIdentity(
        num=num,
        id=user.get("id") or f"!{num:08x}",
        long_name=user.get("longName"),
        firmware=firmware,
    )


def parse_node_num(ref: str) -> int:
    text = ref.strip().lower().removeprefix("!")
    try:
        return int(text, 16) if len(text) == 8 else int(text)
    except ValueError:
        raise ToolFailure(
            "invalid_argument",
            f"'{ref}' is not a node id",
            hint="Use a node id such as !a1b2c3d4 or a decimal node number.",
        ) from None


def _restore_summary(backup_id: int, record: BackupRecord, plan: RestorePlan) -> str:
    taken = datetime.fromtimestamp(record.created_at, UTC).isoformat(timespec="seconds")
    if not plan.changes:
        return f"the node already matches backup {backup_id} ({taken}) in the requested parts"
    return f"restore {len(plan.changes)} setting(s) from backup {backup_id} taken {taken}"


def _info(record: BackupRecord, backup_id: int) -> BackupInfo:
    return BackupInfo(
        id=backup_id,
        created_at=datetime.fromtimestamp(record.created_at, UTC),
        gateway=record.gateway_id,
        node_id=record.node_id,
        long_name=record.long_name,
        firmware=record.firmware,
        note=record.note,
    )


def _own_entry(interface: MeshInterfaceLike) -> dict[str, Any] | None:
    own_num = int(interface.myInfo.my_node_num)
    for entry in (getattr(interface, "nodes", None) or {}).values():
        if int(entry.get("num", -1)) == own_num:
            return entry
    return None
