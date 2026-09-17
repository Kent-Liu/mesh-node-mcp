"""Restarting, powering off and resetting a gateway node.

None of these change a setting the service can compare, so each is planned as
an action and always needs confirmation. The preview spells out what is lost
and whether the service can still reach the node afterwards.
"""

from __future__ import annotations

from typing import Any, Literal

from meshtastic.protobuf import admin_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.admin import AdminSender
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner

type ResetScope = Literal["config", "full"]

RECONNECT_NOTE = "The gateway disconnects while the node restarts and reconnects on its own."


class DeviceActionService:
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
            risk=Risk.DANGEROUS,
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
