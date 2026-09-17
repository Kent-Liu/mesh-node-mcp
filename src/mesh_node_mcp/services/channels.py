from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.services.access import GatewayCaller, call_gateway
from mesh_node_mcp.services.protobuf import enum_name

type Encryption = Literal[
    "none", "default_key", "default_key_variant", "aes128", "aes256", "unknown"
]

ENCRYPTION_DESCRIPTION = (
    "Kind of channel key, never the key itself. 'default_key' and 'default_key_variant' use "
    "publicly known keys, so anyone can read those messages; 'aes128'/'aes256' are private keys."
)


class ChannelInfo(BaseModel):
    index: int
    role: Literal["PRIMARY", "SECONDARY", "DISABLED"]
    name: str = Field(description="Configured name; empty for a primary channel using the preset")
    display_name: str = Field(description="Name shown by Meshtastic apps")
    encryption: Encryption = Field(description=ENCRYPTION_DESCRIPTION)
    uplink_enabled: bool
    downlink_enabled: bool
    position_precision: int = Field(
        description="Bits of location precision shared on this channel; 0 disables position"
    )
    muted: bool


class ChannelListResult(BaseModel):
    gateway: str
    channels: list[ChannelInfo]


class ChannelService:
    def __init__(self, caller: GatewayCaller) -> None:
        self._caller = caller

    async def list_channels(self, gateway: str, *, include_disabled: bool) -> ChannelListResult:
        channels = await call_gateway(self._caller, gateway, read_channels)
        if not include_disabled:
            channels = [c for c in channels if c.role != "DISABLED"]
        return ChannelListResult(gateway=gateway, channels=channels)


def read_channels(interface: MeshInterfaceLike) -> list[ChannelInfo]:
    local = interface.localNode
    preset = enum_name(local.localConfig.lora, "modem_preset")
    result: list[ChannelInfo] = []
    for channel in local.channels or []:
        settings = channel.settings
        role: Any = enum_name(channel, "role")
        result.append(
            ChannelInfo(
                index=channel.index,
                role=role,
                name=settings.name,
                display_name=settings.name or _preset_display_name(preset),
                encryption=classify_psk(bytes(settings.psk)),
                uplink_enabled=settings.uplink_enabled,
                downlink_enabled=settings.downlink_enabled,
                position_precision=settings.module_settings.position_precision,
                muted=settings.module_settings.is_muted,
            )
        )
    return result


def classify_psk(psk: bytes) -> Encryption:
    # A single byte selects a built-in key: 0 disables encryption, 1 is the default
    # key and 2..10 are the default key with its last byte incremented.
    if len(psk) == 0:
        return "none"
    if len(psk) == 1:
        if psk[0] == 0:
            return "none"
        return "default_key" if psk[0] == 1 else "default_key_variant"
    if len(psk) == 16:
        return "aes128"
    if len(psk) == 32:
        return "aes256"
    return "unknown"


def _preset_display_name(preset: str) -> str:
    return "".join(part.capitalize() for part in preset.split("_"))
