from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field


class ConnectionState(StrEnum):
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    STOPPED = "stopped"


class ReadOnlyReason(StrEnum):
    GLOBAL = "global"
    GATEWAY_CONFIG = "gateway_config"
    FIRMWARE_UNSUPPORTED = "firmware_unsupported"
    FIRMWARE_UNKNOWN = "firmware_unknown"


class NodeIdentity(BaseModel):
    num: int = Field(description="Node number")
    id: str = Field(description="Node id in !hex form")
    long_name: str | None = None
    short_name: str | None = None
    hw_model: str | None = None
    role: str | None = None
    firmware_version: str | None = Field(default=None, description="Version reported by the node")


class GatewayStatus(BaseModel):
    id: str
    transport: Literal["tcp", "serial"]
    address: str = Field(description="host:port for TCP, device path for serial")
    source: Literal["config", "dynamic"]
    state: ConnectionState
    read_only: bool
    read_only_reasons: list[ReadOnlyReason]
    node: NodeIdentity | None = Field(
        default=None, description="Identity of the connected node, kept from the last connection"
    )
    connected_since: datetime | None = None
    last_error: str | None = None
    next_retry_at: datetime | None = None
