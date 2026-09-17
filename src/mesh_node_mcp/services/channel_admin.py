"""Adding, changing and deleting a gateway node's channels, and channel URLs.

A channel is identified on air by a hash of its name and key, so changing
either one on an existing channel cuts the node off from everyone still using
the old values; those changes need confirmation. Keys never appear in results:
changes describe the kind of key and whether it is a different key.
"""

from __future__ import annotations

import base64
import binascii
import secrets
from typing import Any, Literal

from google.protobuf.message import DecodeError
from meshtastic.protobuf import admin_pb2, apponly_pb2, channel_pb2, config_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.diff import FieldChange
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.admin import RESTART_WARNING, AdminSender
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.channels import classify_psk
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.protobuf import enum_name

MAX_CHANNELS = 8
CHANNEL_NAME_MAX_BYTES = 11
URL_PREFIX = "https://meshtastic.org/e/#"

PSK_DESCRIPTION = (
    "'random' for a new AES-256 key, 'default' for the publicly known default key, "
    "'none' for no encryption, or 'base64:<key>' with a 16 or 32 byte key"
)

# LoRa fields a channel URL carries that decide which radio channel the mesh uses.
# Hop limit, transmit power and the rest of the LoRa settings stay as they are.
URL_RADIO_FIELDS = (
    "region",
    "use_preset",
    "modem_preset",
    "bandwidth",
    "spread_factor",
    "coding_rate",
    "frequency_offset",
    "channel_num",
    "override_frequency",
)


class ChannelSettingsInput(BaseModel):
    name: str | None = None
    psk: str | None = None
    uplink_enabled: bool | None = None
    downlink_enabled: bool | None = None
    position_precision: int | None = Field(default=None, ge=0, le=32)
    muted: bool | None = None


class ChannelUrlResult(BaseModel):
    gateway: str
    url: str = Field(description="Channel URL; contains the channel keys, treat it as a secret")
    channels: int = Field(description="Number of channels in the URL")


class ChannelAdminService:
    def __init__(
        self,
        caller: GatewayCaller,
        runner: OperationRunner,
        admin: AdminSender,
        audit: AuditLog,
    ) -> None:
        self._caller = caller
        self._runner = runner
        self._admin = admin
        self._audit = audit

    async def add_channel(
        self,
        gateway: str,
        settings: ChannelSettingsInput,
        *,
        principal: str | None,
    ) -> OperationResult:
        arguments = settings.model_dump(exclude_none=True)

        def build(interface: MeshInterfaceLike) -> tuple[list[Any], list[Any]]:
            current = copy_channels(interface)
            if not settings.name:
                raise ToolFailure("invalid_argument", "a new channel needs a name")
            _check_unique_name(current, settings.name, index=None)
            slot = next((c for c in current if c.role == channel_pb2.Channel.DISABLED), None)
            if slot is None:
                raise ToolFailure(
                    "no_free_channel",
                    f"all {MAX_CHANNELS} channel slots are in use",
                    hint="Delete an unused secondary channel with channel_delete first.",
                )
            updated = copy_list(current)
            channel = updated[slot.index]
            channel.role = channel_pb2.Channel.SECONDARY
            channel.settings.CopyFrom(channel_pb2.ChannelSettings())
            _apply_settings(channel, settings.model_copy(update={"psk": settings.psk or "random"}))
            return current, updated

        return await self._change(
            "channel_add",
            gateway,
            arguments,
            principal,
            None,
            build,
            summary=f"add channel '{settings.name}' on gateway '{gateway}'",
            declared=Risk.WRITE,
        )

    async def update_channel(
        self,
        gateway: str,
        index: int,
        settings: ChannelSettingsInput,
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        arguments = {"index": index, **settings.model_dump(exclude_none=True)}

        def build(interface: MeshInterfaceLike) -> tuple[list[Any], list[Any]]:
            current = copy_channels(interface)
            channel = _enabled_channel(current, index)
            if settings.name is not None:
                if channel.role == channel_pb2.Channel.SECONDARY and not settings.name:
                    raise ToolFailure("invalid_argument", "a secondary channel needs a name")
                _check_unique_name(current, settings.name, index=index)
            updated = copy_list(current)
            _apply_settings(updated[index], settings)
            return current, updated

        return await self._change(
            "channel_set",
            gateway,
            arguments,
            principal,
            confirmation_code,
            build,
            summary=f"change channel {index} on gateway '{gateway}'",
            declared=Risk.DANGEROUS,
        )

    async def delete_channel(
        self,
        gateway: str,
        index: int,
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        def build(interface: MeshInterfaceLike) -> tuple[list[Any], list[Any]]:
            current = copy_channels(interface)
            channel = _enabled_channel(current, index)
            if channel.role == channel_pb2.Channel.PRIMARY:
                raise ToolFailure(
                    "invalid_argument",
                    "the primary channel cannot be deleted",
                    hint="Change it with channel_set instead.",
                )
            # Later channels move up one slot, as the Meshtastic apps do, so the
            # enabled channels stay contiguous.
            remaining = [c for c in copy_list(current) if c.index != index]
            return current, pad_channels(remaining)

        return await self._change(
            "channel_delete",
            gateway,
            {"index": index},
            principal,
            confirmation_code,
            build,
            summary=(
                f"delete channel {index} on gateway '{gateway}'; its key is lost unless "
                "shared elsewhere, and later channels move up one index"
            ),
            declared=Risk.DANGEROUS,
            always_dangerous=True,
        )

    async def import_url(
        self,
        gateway: str,
        url: str,
        mode: Literal["add", "replace"],
        *,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        parsed: dict[str, Any] = {}
        skipped: list[str] = []

        def build(
            interface: MeshInterfaceLike,
        ) -> tuple[list[Any], list[Any], Any, Any]:
            channel_set = parsed["channel_set"]
            skipped.clear()
            current = copy_channels(interface)
            lora = config_pb2.Config.LoRaConfig()
            lora.CopyFrom(interface.localNode.localConfig.lora)
            new_lora = config_pb2.Config.LoRaConfig()
            new_lora.CopyFrom(lora)
            if mode == "replace":
                updated = pad_channels(
                    [
                        channel_pb2.Channel(
                            index=i,
                            role=channel_pb2.Channel.PRIMARY
                            if i == 0
                            else channel_pb2.Channel.SECONDARY,
                            settings=s,
                        )
                        for i, s in enumerate(channel_set.settings)
                    ]
                )
                if channel_set.HasField("lora_config"):
                    merge_radio_fields(new_lora, channel_set.lora_config)
            else:
                updated = copy_list(current)
                names = {c.settings.name for c in updated if c.role != channel_pb2.Channel.DISABLED}
                for settings in channel_set.settings:
                    if not settings.name or settings.name in names:
                        skipped.append(settings.name or "(unnamed primary)")
                        continue
                    slot = next(
                        (c for c in updated if c.role == channel_pb2.Channel.DISABLED), None
                    )
                    if slot is None:
                        raise ToolFailure(
                            "no_free_channel",
                            f"no free channel slot for '{settings.name}'",
                            hint="Delete unused channels first, or import with mode 'replace'.",
                        )
                    slot.role = channel_pb2.Channel.SECONDARY
                    slot.settings.CopyFrom(settings)
                    names.add(settings.name)
            return current, updated, lora, new_lora

        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            parsed["channel_set"] = parse_channel_url(url)
            current, updated, lora, new_lora = await call_gateway(self._caller, gateway, build)
            prepared.update(channels=updated, lora=new_lora)
            changes = diff_channels(current, updated)
            lora_changes = [
                FieldChange(
                    path=f"lora.{name}",
                    current=_lora_value(lora, name),
                    new=_lora_value(new_lora, name),
                )
                for name in URL_RADIO_FIELDS
                if getattr(lora, name) != getattr(new_lora, name)
            ]
            summary = f"import channel URL into gateway '{gateway}' ({mode})"
            if skipped:
                summary += f"; skipped existing or unnamed channels: {', '.join(skipped)}"
            dangerous = mode == "replace" or bool(lora_changes) or _changes_key(changes)
            return OperationPlan(
                summary=summary,
                changes=changes + lora_changes,
                risk=Risk.DANGEROUS if dangerous else Risk.WRITE,
                warnings=[RESTART_WARNING] if lora_changes else [],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(
                gateway, prepared["channels"], planned.changes, lora=prepared["lora"]
            )

        return await self._runner.run(
            action="channel_url_import",
            risk=Risk.DANGEROUS,
            gateway=gateway,
            parameters={"url": url, "mode": mode},
            audit_parameters={"url": REDACTED, "mode": mode},
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
        )

    async def export_url(
        self, gateway: str, *, include_secondary: bool, principal: str | None
    ) -> ChannelUrlResult:
        url, count = await call_gateway(
            self._caller, gateway, lambda i: build_channel_url(i, include_secondary)
        )
        await self._audit.record(
            action="channel_url_export",
            principal=principal,
            gateway_id=gateway,
            parameters={"include_secondary": include_secondary},
            outcome="success",
            detail=f"exported {count} channel(s)",
        )
        return ChannelUrlResult(gateway=gateway, url=url, channels=count)

    async def _change(
        self,
        action: str,
        gateway: str,
        arguments: dict[str, Any],
        principal: str | None,
        confirmation_code: str | None,
        build: Any,
        *,
        summary: str,
        declared: Risk,
        always_dangerous: bool = False,
    ) -> OperationResult:
        prepared: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            current, updated = await call_gateway(self._caller, gateway, build)
            prepared["channels"] = updated
            changes = diff_channels(current, updated)
            dangerous = always_dangerous or _changes_key(changes)
            text = summary
            if dangerous and not always_dangerous:
                text += (
                    "; nodes still using the old name or key can no longer talk with this "
                    "node on that channel"
                )
            return OperationPlan(
                summary=text,
                changes=changes,
                risk=Risk.DANGEROUS if dangerous and declared is Risk.DANGEROUS else Risk.WRITE,
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            return await self._write(gateway, prepared["channels"], planned.changes)

        return await self._runner.run(
            action=action,
            risk=declared,
            gateway=gateway,
            parameters=arguments,
            audit_parameters=_redact_psk(arguments),
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
        )

    async def _write(
        self,
        gateway: str,
        channels: list[Any],
        changes: list[FieldChange],
        *,
        lora: Any | None = None,
    ) -> dict[str, Any]:
        changed = sorted({_index_of(c.path) for c in changes if c.path.startswith("channel[")})
        messages = [admin_pb2.AdminMessage(set_channel=channels[i]) for i in changed]
        if lora is not None and any(c.path.startswith("lora.") for c in changes):
            message = admin_pb2.AdminMessage()
            message.set_config.lora.CopyFrom(lora)
            messages.append(message)

        def refresh(interface: MeshInterfaceLike) -> None:
            local = interface.localNode
            for i in changed:
                local.channels[i].CopyFrom(channels[i])
            if lora is not None:
                local.localConfig.lora.CopyFrom(lora)

        report = await self._admin.send(gateway, messages, after=refresh)
        return report.as_detail()


def copy_channels(interface: MeshInterfaceLike) -> list[Any]:
    return pad_channels(copy_list(list(interface.localNode.channels or [])))


def copy_list(channels: list[Any]) -> list[Any]:
    result = []
    for channel in channels:
        copy = channel_pb2.Channel()
        copy.CopyFrom(channel)
        result.append(copy)
    return result


def pad_channels(channels: list[Any]) -> list[Any]:
    """Renumber channels in order and fill the remaining slots with disabled ones."""
    result = list(channels)[:MAX_CHANNELS]
    for index, channel in enumerate(result):
        channel.index = index
    while len(result) < MAX_CHANNELS:
        result.append(channel_pb2.Channel(index=len(result), role=channel_pb2.Channel.DISABLED))
    return result


def channel_view(channel: Any) -> dict[str, Any]:
    if channel.role == channel_pb2.Channel.DISABLED:
        return {"role": "DISABLED"}
    settings = channel.settings
    return {
        "role": enum_name(channel, "role"),
        "name": settings.name,
        "encryption": classify_psk(bytes(settings.psk)),
        "uplink_enabled": settings.uplink_enabled,
        "downlink_enabled": settings.downlink_enabled,
        "position_precision": settings.module_settings.position_precision,
        "muted": settings.module_settings.is_muted,
    }


def diff_channels(current: list[Any], updated: list[Any]) -> list[FieldChange]:
    changes: list[FieldChange] = []
    for old, new in zip(current, updated, strict=True):
        before, after = channel_view(old), channel_view(new)
        prefix = f"channel[{old.index}]"
        for key in dict.fromkeys([*before, *after]):
            if before.get(key) != after.get(key):
                changes.append(
                    FieldChange(path=f"{prefix}.{key}", current=before.get(key), new=after.get(key))
                )
        both_enabled = channel_pb2.Channel.DISABLED not in (old.role, new.role)
        if (
            both_enabled
            and before["encryption"] == after["encryption"]
            and bytes(old.settings.psk) != bytes(new.settings.psk)
        ):
            changes.append(
                FieldChange(
                    path=f"{prefix}.encryption",
                    current=before["encryption"],
                    new=f"{after['encryption']} (different key)",
                )
            )
    return changes


def parse_psk(value: str) -> bytes:
    text = value.strip()
    lowered = text.lower()
    if lowered == "random":
        return secrets.token_bytes(32)
    if lowered == "default":
        return b"\x01"
    if lowered == "none":
        return b"\x00"
    if lowered.startswith("base64:"):
        try:
            key = base64.b64decode(text[len("base64:") :], validate=True)
        except (binascii.Error, ValueError):
            raise ToolFailure("invalid_argument", "psk is not valid base64") from None
        if len(key) not in (16, 32):
            raise ToolFailure("invalid_argument", f"psk must be 16 or 32 bytes, got {len(key)}")
        return key
    raise ToolFailure("invalid_argument", "unrecognised psk", hint=f"Use {PSK_DESCRIPTION}.")


def parse_channel_url(url: str) -> Any:
    text = url.strip()
    if "#" not in text or "meshtastic.org/e/" not in text:
        raise ToolFailure(
            "invalid_argument",
            "not a Meshtastic channel URL",
            hint=f"Channel URLs look like {URL_PREFIX}CgMSAQ...",
        )
    encoded = text.split("#", 1)[1]
    encoded += "=" * (-len(encoded) % 4)
    channel_set = apponly_pb2.ChannelSet()
    try:
        channel_set.ParseFromString(base64.urlsafe_b64decode(encoded))
    except (binascii.Error, ValueError, DecodeError):
        raise ToolFailure("invalid_argument", "the channel URL could not be decoded") from None
    if not channel_set.settings:
        raise ToolFailure("invalid_argument", "the channel URL contains no channels")
    if len(channel_set.settings) > MAX_CHANNELS:
        raise ToolFailure("invalid_argument", f"the URL has more than {MAX_CHANNELS} channels")
    return channel_set


def build_channel_url(interface: MeshInterfaceLike, include_secondary: bool) -> tuple[str, int]:
    local = interface.localNode
    channel_set = apponly_pb2.ChannelSet()
    for channel in local.channels or []:
        if channel.role == channel_pb2.Channel.PRIMARY or (
            include_secondary and channel.role == channel_pb2.Channel.SECONDARY
        ):
            channel_set.settings.append(channel.settings)
    channel_set.lora_config.CopyFrom(local.localConfig.lora)
    encoded = base64.urlsafe_b64encode(channel_set.SerializeToString()).decode().rstrip("=")
    return URL_PREFIX + encoded, len(channel_set.settings)


def merge_radio_fields(target: Any, source: Any) -> None:
    for name in URL_RADIO_FIELDS:
        if name == "region" and source.region == config_pb2.Config.LoRaConfig.UNSET:
            continue
        setattr(target, name, getattr(source, name))


def _apply_settings(channel: Any, settings: ChannelSettingsInput) -> None:
    target = channel.settings
    if settings.name is not None:
        size = len(settings.name.encode())
        if size > CHANNEL_NAME_MAX_BYTES:
            raise ToolFailure(
                "invalid_argument",
                f"channel name is {size} bytes; at most {CHANNEL_NAME_MAX_BYTES} are allowed",
            )
        target.name = settings.name
    if settings.psk is not None:
        target.psk = parse_psk(settings.psk)
    if settings.uplink_enabled is not None:
        target.uplink_enabled = settings.uplink_enabled
    if settings.downlink_enabled is not None:
        target.downlink_enabled = settings.downlink_enabled
    if settings.position_precision is not None:
        target.module_settings.position_precision = settings.position_precision
    if settings.muted is not None:
        target.module_settings.is_muted = settings.muted


def _enabled_channel(channels: list[Any], index: int) -> Any:
    if not 0 <= index < MAX_CHANNELS or channels[index].role == channel_pb2.Channel.DISABLED:
        raise ToolFailure(
            "channel_not_found",
            f"channel {index} is not in use",
            hint="Use channel_list to see the channels, or channel_add to create one.",
        )
    return channels[index]


def _check_unique_name(channels: list[Any], name: str, *, index: int | None) -> None:
    if not name:
        return
    for channel in channels:
        if (
            channel.role != channel_pb2.Channel.DISABLED
            and channel.index != index
            and channel.settings.name == name
        ):
            raise ToolFailure(
                "invalid_argument", f"channel {channel.index} is already named '{name}'"
            )


def _changes_key(changes: list[FieldChange]) -> bool:
    # A disabled slot becoming a channel, or the reverse, does not affect other
    # channels; only name or key changes on a channel that stays enabled do.
    touched_roles = {_index_of(c.path) for c in changes if c.path.endswith(".role")}
    return any(
        c.path.endswith((".name", ".encryption")) and _index_of(c.path) not in touched_roles
        for c in changes
    )


def _index_of(path: str) -> int:
    return int(path[len("channel[") : path.index("]")])


def _lora_value(lora: Any, name: str) -> Any:
    if name in ("region", "modem_preset"):
        return enum_name(lora, name)
    return getattr(lora, name)


def _redact_psk(arguments: dict[str, Any]) -> dict[str, Any]:
    psk = arguments.get("psk")
    if isinstance(psk, str) and psk.lower().startswith("base64:"):
        return {**arguments, "psk": REDACTED}
    return arguments
