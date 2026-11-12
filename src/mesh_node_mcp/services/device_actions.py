"""Restarting, powering off and resetting a gateway node, setting its clock and
reading its connection status.

None of the commands change a setting the service can compare, so each is
planned as an action. Restart, power off and reset always need confirmation;
the preview spells out what is lost and whether the service can still reach
the node afterwards.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, Literal

from meshtastic.protobuf import admin_pb2, connection_status_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.redaction import SENSITIVE_CONNECTION_FIELDS, redact_sections
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.admin import AdminSender
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.protobuf import message_to_dict

type ResetScope = Literal["config", "full"]

RECONNECT_NOTE = "The gateway disconnects while the node restarts and reconnects on its own."
# AdminModule applies set_time_only through perhapsSetRTC with NTP quality and
# answers NONE whether or not the clock was changed.
SET_TIME_NOTE = (
    "The node takes the time unless its clock already has NTP or GPS quality and was set "
    "within the last 30 minutes, and never takes a time before its firmware build date; "
    "it accepts the command either way, so this does not confirm that the clock changed."
)
CONNECTION_INTERFACES = ("wifi", "ethernet", "bluetooth", "serial")


class ConnectionStatusResult(BaseModel):
    gateway: str
    node: str | None = Field(
        default=None, description="The remote node; absent for the gateway's own node"
    )
    node_name: str | None = None
    interfaces: dict[str, dict[str, Any]] = Field(
        description=(
            "Only the interfaces the node's hardware has: wifi, ethernet, bluetooth, serial. "
            "ip_address is dotted; is_mqtt_connected tells whether the node itself is "
            "connected to an MQTT server"
        )
    )
    redacted_fields: list[str]
    elapsed_seconds: float | None = None
    warnings: list[str] = Field(default_factory=list)


class DeviceActionService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        runner: OperationRunner,
        admin: AdminSender,
        *,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._runner = runner
        self._admin = admin
        self._now = now

    async def reboot(
        self,
        gateway: str,
        *,
        delay_seconds: int,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        return await self._action(
            "device_reboot",
            gateway,
            {"delay_seconds": delay_seconds},
            admin_pb2.AdminMessage(reboot_seconds=delay_seconds),
            summary=lambda _: (
                f"reboot the node of gateway '{gateway}' in {delay_seconds} seconds; it is off "
                "the mesh for about a minute"
            ),
            warnings=[RECONNECT_NOTE],
            principal=principal,
            confirmation_code=confirmation_code,
        )

    async def shutdown(
        self,
        gateway: str,
        *,
        delay_seconds: int,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        def summary(transport: str) -> str:
            return (
                f"power off the node of gateway '{gateway}' in {delay_seconds} seconds; it stays "
                "off the mesh and unreachable for this service until someone turns it on "
                "again by hand"
            )

        async def check() -> None:
            can_shutdown = await call_gateway(self._caller, gateway, _can_shutdown)
            if can_shutdown is False:
                raise ToolFailure(
                    "unsupported",
                    "this hardware reports that it cannot power itself off",
                    hint="Use device_reboot, or remove power from the node.",
                )

        return await self._action(
            "device_shutdown",
            gateway,
            {"delay_seconds": delay_seconds},
            admin_pb2.AdminMessage(shutdown_seconds=delay_seconds),
            summary=summary,
            warnings=[],
            principal=principal,
            confirmation_code=confirmation_code,
            check=check,
        )

    async def factory_reset(
        self,
        gateway: str,
        *,
        scope: ResetScope,
        principal: str | None,
        confirmation_code: str | None,
    ) -> OperationResult:
        def summary(transport: str) -> str:
            text = (
                f"factory reset the node of gateway '{gateway}': all settings and channels "
                "return to defaults and the region becomes unset, so it stops transmitting "
                "until configured again"
            )
            if scope == "full":
                text += "; its key pair, NodeDB and Bluetooth pairings are erased as well"
            if transport == "tcp":
                text += (
                    "; its Wi-Fi settings are erased, so this service loses the node until it "
                    "is set up again over USB or Bluetooth"
                )
            return text

        message = (
            admin_pb2.AdminMessage(factory_reset_device=1)
            if scope == "full"
            else admin_pb2.AdminMessage(factory_reset_config=1)
        )
        return await self._action(
            "device_factory_reset",
            gateway,
            {"scope": scope},
            message,
            summary=summary,
            warnings=[RECONNECT_NOTE],
            principal=principal,
            confirmation_code=confirmation_code,
        )

    async def reset_nodedb(
        self, gateway: str, *, principal: str | None, confirmation_code: str | None
    ) -> OperationResult:
        return await self._action(
            "device_nodedb_reset",
            gateway,
            {},
            admin_pb2.AdminMessage(nodedb_reset=True),
            summary=lambda _: (
                f"clear the NodeDB of gateway '{gateway}': known nodes and their public keys "
                "are forgotten and relearned as nodes are heard again"
            ),
            warnings=[RECONNECT_NOTE],
            principal=principal,
            confirmation_code=confirmation_code,
        )

    async def set_time(self, gateway: str, *, principal: str | None) -> OperationResult:
        seconds = int(self._now())
        return await self._action(
            "node_set_time",
            gateway,
            {},
            admin_pb2.AdminMessage(set_time_only=seconds),
            summary=lambda _: (
                f"set the clock of the node of gateway '{gateway}' to {seconds} "
                "(Unix seconds, the service's clock)"
            ),
            warnings=[SET_TIME_NOTE],
            principal=principal,
            confirmation_code=None,
            risk=Risk.WRITE,
        )

    async def connection_status(self, gateway: str) -> ConnectionStatusResult:
        answer = await self._admin.query(
            gateway,
            admin_pb2.AdminMessage(get_device_connection_status_request=True),
            answer="get_device_connection_status_response",
        )
        interfaces, redacted = read_connection_status(answer.get_device_connection_status_response)
        return ConnectionStatusResult(
            gateway=gateway, interfaces=interfaces, redacted_fields=redacted
        )

    async def _action(
        self,
        action: str,
        gateway: str,
        parameters: dict[str, Any],
        message: admin_pb2.AdminMessage,
        *,
        summary: Any,
        warnings: list[str],
        principal: str | None,
        confirmation_code: str | None,
        check: Any = None,
        risk: Risk = Risk.DANGEROUS,
    ) -> OperationResult:
        async def plan() -> OperationPlan:
            transport = lookup_status(self._statuses, gateway).transport
            if check is not None:
                await check()
            return OperationPlan(summary=summary(transport), is_action=True, warnings=warnings)

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            report = await self._admin.send(gateway, [message])
            return report.as_detail()

        return await self._runner.run(
            action=action,
            risk=risk,
            gateway=gateway,
            parameters=parameters,
            principal=principal,
            confirmation_code=confirmation_code,
            plan=plan,
            apply=apply,
        )


def _can_shutdown(interface: MeshInterfaceLike) -> bool | None:
    metadata = interface.metadata
    return bool(metadata.canShutdown) if metadata is not None else None


def read_connection_status(
    status: connection_status_pb2.DeviceConnectionStatus,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """The interfaces a node reported, with readable addresses and the pairing PIN hidden."""
    interfaces = {
        name: message_to_dict(getattr(status, name))
        for name in CONNECTION_INTERFACES
        if status.HasField(name)
    }
    for values in interfaces.values():
        network = values.get("status")
        if isinstance(network, dict) and "ip_address" in network:
            network["ip_address"] = format_ipv4(int(network["ip_address"]))
    redacted = redact_sections(interfaces, SENSITIVE_CONNECTION_FIELDS, prefix="connection")
    return interfaces, redacted


def format_ipv4(value: int) -> str | None:
    """The firmware copies the address bytes as they are in memory, first octet lowest."""
    if value == 0:
        return None
    return ".".join(str((value >> shift) & 0xFF) for shift in (0, 8, 16, 24))
