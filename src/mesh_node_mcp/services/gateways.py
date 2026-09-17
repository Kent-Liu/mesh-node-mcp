from __future__ import annotations

from typing import Protocol

from mesh_node_mcp.gateway.models import GatewayStatus


class GatewayStatusSource(Protocol):
    def list_status(self) -> list[GatewayStatus]: ...


class GatewayService:
    def __init__(self, manager: GatewayStatusSource) -> None:
        self._manager = manager

    def list_gateways(self) -> list[GatewayStatus]:
        return sorted(self._manager.list_status(), key=lambda status: status.id)
