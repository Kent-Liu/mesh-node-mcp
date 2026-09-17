"""Adding and removing gateways through MCP (C-3).

Added gateways are stored in the database and restored at startup, so they
survive restarts and image upgrades. Gateways from the configuration file are
managed by the operator and cannot be removed here. These operations change
the service, not a node, so a read-only gateway can still be removed.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Protocol

import anyio
from pydantic import TypeAdapter, ValidationError

from mesh_node_mcp.config import GatewayConfig, TcpGatewayConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import GatewayEndpoint
from mesh_node_mcp.gateway.manager import (
    GatewayConflictError,
    GatewayNotFoundError,
    GatewayNotRemovableError,
)
from mesh_node_mcp.gateway.models import ConnectionState, GatewayStatus
from mesh_node_mcp.safety.diff import FieldChange
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import delete_gateway, insert_gateway, list_gateways

logger = logging.getLogger(__name__)

_GATEWAY_ADAPTER: TypeAdapter[GatewayEndpoint] = TypeAdapter(GatewayConfig)
POLL_INTERVAL_SECONDS = 0.5


class GatewayRegistry(Protocol):
    def check_new_gateway(self, endpoint: GatewayEndpoint) -> None: ...

    def add_gateway(self, endpoint: GatewayEndpoint, *, source: str = "dynamic") -> None: ...

    async def remove_gateway(self, gateway_id: str) -> None: ...

    def get_status(self, gateway_id: str) -> GatewayStatus: ...


class GatewayAdminService:
    def __init__(
        self, registry: GatewayRegistry, database: Database, runner: OperationRunner
    ) -> None:
        self._registry = registry
        self._database = database
        self._runner = runner

    async def restore(self) -> None:
        """Register the gateways stored by earlier add operations."""
        for entry in await self._database.run(list_gateways):
            try:
                self._registry.add_gateway(_GATEWAY_ADAPTER.validate_python(entry))
            except (GatewayConflictError, ValidationError) as exc:
                logger.warning("stored gateway %s not restored: %s", entry.get("id"), exc)

    async def add(
        self,
        entry: dict[str, Any],
        *,
        wait_seconds: float,
        principal: str | None,
    ) -> OperationResult:
        arguments = {key: value for key, value in entry.items() if value is not None}
        gateway_id = str(arguments.get("id", ""))
        endpoint_holder: dict[str, GatewayEndpoint] = {}

        async def plan() -> OperationPlan:
            endpoint = _parse(arguments)
            try:
                self._registry.check_new_gateway(endpoint)
            except GatewayConflictError as exc:
                raise ToolFailure(
                    "gateway_conflict",
                    str(exc),
                    hint="Call gateway_list to see existing gateways; choose another id.",
                ) from None
            endpoint_holder["endpoint"] = endpoint
            stored = endpoint.model_dump()
            return OperationPlan(
                summary=f"add gateway '{endpoint.id}' ({_address(endpoint)}) and connect to it",
                changes=[FieldChange(path=f"gateways.{endpoint.id}", current=None, new=stored)],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            endpoint = endpoint_holder["endpoint"]
            now = int(time.time())
            await self._database.run(
                lambda conn: insert_gateway(
                    conn, endpoint.model_dump(), created_at=now, principal=principal
                )
            )
            try:
                self._registry.add_gateway(endpoint)
            except GatewayConflictError as exc:
                # Another request added the same gateway between plan and apply.
                await self._database.run(lambda conn: delete_gateway(conn, endpoint.id))
                raise ToolFailure("gateway_conflict", str(exc)) from None
            status = await self._wait_for_first_attempt(endpoint.id, wait_seconds)
            return {"gateway_status": status.model_dump(mode="json")}

        return await self._runner.run(
            action="gateway_add",
            risk=Risk.WRITE,
            gateway=gateway_id,
            parameters=arguments,
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            check_writable=False,
        )

    async def remove(self, gateway_id: str, *, principal: str | None) -> OperationResult:
        async def plan() -> OperationPlan:
            try:
                status = self._registry.get_status(gateway_id)
            except GatewayNotFoundError:
                raise ToolFailure(
                    "gateway_not_found",
                    f"no gateway with id '{gateway_id}'",
                    hint="Call gateway_list to see the available gateway ids.",
                ) from None
            if status.source == "config":
                raise ToolFailure(
                    "gateway_not_removable",
                    f"gateway '{gateway_id}' is defined in the configuration file",
                    hint="The operator removes it by editing the configuration and restarting.",
                )
            return OperationPlan(
                summary=f"disconnect and remove gateway '{gateway_id}' ({status.address})",
                changes=[
                    FieldChange(
                        path=f"gateways.{gateway_id}",
                        current={"transport": status.transport, "address": status.address},
                        new=None,
                    )
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any] | None:
            try:
                await self._registry.remove_gateway(gateway_id)
            except (GatewayNotFoundError, GatewayNotRemovableError) as exc:
                raise ToolFailure("gateway_not_found", str(exc)) from None
            await self._database.run(lambda conn: delete_gateway(conn, gateway_id))
            return None

        return await self._runner.run(
            action="gateway_remove",
            risk=Risk.WRITE,
            gateway=gateway_id,
            parameters={"id": gateway_id},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            check_writable=False,
        )

    async def _wait_for_first_attempt(self, gateway_id: str, wait_seconds: float) -> GatewayStatus:
        """Wait until the first connection attempt succeeded or failed, or the time is up."""
        deadline = time.monotonic() + wait_seconds
        while True:
            status = self._registry.get_status(gateway_id)
            settled = status.state is ConnectionState.CONNECTED or status.last_error is not None
            if settled or time.monotonic() >= deadline:
                return status
            await anyio.sleep(POLL_INTERVAL_SECONDS)


def _parse(arguments: dict[str, Any]) -> GatewayEndpoint:
    try:
        return _GATEWAY_ADAPTER.validate_python(arguments)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in err['loc'][1:]) or 'gateway'}: {err['msg']}"
            for err in exc.errors()
        )
        raise ToolFailure(
            "invalid_argument",
            problems,
            hint=(
                "TCP gateways need host (and optionally port); serial gateways need device. "
                "Ids use lowercase letters, digits, '-' and '_', up to 32 characters."
            ),
        ) from None


def _address(endpoint: GatewayEndpoint) -> str:
    if isinstance(endpoint, TcpGatewayConfig):
        return f"{endpoint.host}:{endpoint.port}"
    return endpoint.device
