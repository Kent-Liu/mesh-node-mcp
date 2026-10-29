from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field

from mesh_node_mcp.config import RestartPolicy


class ConnectionState(StrEnum):
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    STOPPED = "stopped"


class StopReason(StrEnum):
    MANUAL = "manual"
    POLICY = "policy"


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
    restart: RestartPolicy = Field(
        description=(
            "unless-stopped: reconnect after an unplanned drop, stay down after a manual stop; "
            "no: connect once when the service starts, stay down after any drop"
        )
    )
    stopped_since: datetime | None = Field(
        default=None, description="When the service stopped connecting to this gateway"
    )
    stopped_reason: StopReason | None = Field(
        default=None,
        description=(
            "manual: stopped with gateway_stop, stays stopped across service restarts; "
            "policy: the connection dropped and the restart policy is 'no'"
        ),
    )
    read_only: bool
    read_only_reasons: list[ReadOnlyReason]
    node: NodeIdentity | None = Field(
        default=None, description="Identity of the connected node, kept from the last connection"
    )
    connected_since: datetime | None = None
    last_error: str | None = None
    next_retry_at: datetime | None = None
