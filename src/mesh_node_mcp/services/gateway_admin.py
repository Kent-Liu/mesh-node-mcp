"""Managing the service's gateway list through MCP (C-3, C-10).

Added gateways are stored in the database and restored at startup, so they
survive restarts and image upgrades. Gateways from the configuration file are
managed by the operator and cannot be removed here, but they can be stopped and
started, which changes no configuration. All of these operations change the
service, not a node, so a read-only gateway is not refused.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from datetime import UTC, datetime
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
from mesh_node_mcp.services.access import lookup_status
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    delete_gateway,
    delete_gateway_stop,
    insert_gateway,
    insert_gateway_stop,
    list_gateway_stops,
    list_gateways,
)

logger = logging.getLogger(__name__)

_GATEWAY_ADAPTER: TypeAdapter[GatewayEndpoint] = TypeAdapter(GatewayConfig)
POLL_INTERVAL_SECONDS = 0.5


class GatewayRegistry(Protocol):
    def check_new_gateway(self, endpoint: GatewayEndpoint) -> None: ...

    def add_gateway(self, endpoint: GatewayEndpoint, *, source: str = "dynamic") -> None: ...

    async def remove_gateway(self, gateway_id: str) -> None: ...

    def get_status(self, gateway_id: str) -> GatewayStatus: ...

    def mark_stopped(self, gateway_id: str, *, at: datetime) -> None: ...

    async def stop_gateway(self, gateway_id: str) -> bool: ...

    def start_gateway(self, gateway_id: str) -> bool: ...


class GatewayCleanup(Protocol):
    """State that belongs to a gateway and goes when the gateway is removed."""

    async def forget_gateway(self, gateway_id: str) -> None: ...


class GatewayAdminService:
    def __init__(
        self,
        registry: GatewayRegistry,
        database: Database,
        runner: OperationRunner,
        cleanups: Sequence[GatewayCleanup] = (),
    ) -> None:
        self._registry = registry
        self._database = database
        self._runner = runner
        self._cleanups = tuple(cleanups)

    async def restore(self) -> None:
        """Register the stored gateways and the stops made before this process started."""
        for entry in await self._database.run(list_gateways):
            try:
                self._registry.add_gateway(_GATEWAY_ADAPTER.validate_python(entry))
            except (GatewayConflictError, ValidationError) as exc:
                logger.warning("stored gateway %s not restored: %s", entry.get("id"), exc)
        for gateway_id, stopped_at in (await self._database.run(list_gateway_stops)).items():
            try:
                self._registry.mark_stopped(gateway_id, at=datetime.fromtimestamp(stopped_at, UTC))
            except GatewayNotFoundError:
                # The gateway is no longer configured; keep the row in case it returns.
                logger.info("stopped gateway %s does not exist any more", gateway_id)
            else:
                logger.info("gateway %s stays stopped", gateway_id)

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

            def forget(conn: Any) -> None:
                delete_gateway(conn, gateway_id)
                delete_gateway_stop(conn, gateway_id)

            await self._database.run(forget)
            for cleanup in self._cleanups:
                await cleanup.forget_gateway(gateway_id)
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

    async def stop(self, gateway_id: str, *, principal: str | None) -> OperationResult:
        async def plan() -> OperationPlan:
            status = lookup_status(self._registry, gateway_id)
            if status.stopped_reason is not None:
                return OperationPlan(
                    summary=f"gateway '{gateway_id}' is already stopped ({status.stopped_reason})"
                )
            return OperationPlan(
                summary=f"stop connecting to gateway '{gateway_id}' ({status.address})",
                changes=[
                    FieldChange(
                        path=f"gateways.{gateway_id}.connection",
                        current=status.state,
                        new=ConnectionState.STOPPED,
                    )
                ],
                warnings=[
                    "Nothing on the node changes, but the service stops receiving from it "
                    "until gateway_start, so messages sent meanwhile are missed."
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            now = int(time.time())
            await self._database.run(
                lambda conn: insert_gateway_stop(
                    conn, gateway_id, stopped_at=now, principal=principal
                )
            )
            try:
                await self._registry.stop_gateway(gateway_id)
            except GatewayNotFoundError:
                await self._database.run(lambda conn: delete_gateway_stop(conn, gateway_id))
                raise ToolFailure(
                    "gateway_not_found", f"no gateway with id '{gateway_id}'"
                ) from None
            return {"gateway_status": self._registry.get_status(gateway_id).model_dump(mode="json")}

        return await self._runner.run(
            action="gateway_stop",
            risk=Risk.WRITE,
            gateway=gateway_id,
            parameters={"id": gateway_id},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            check_writable=False,
        )

    async def start(
        self, gateway_id: str, *, wait_seconds: float, principal: str | None
    ) -> OperationResult:
        async def plan() -> OperationPlan:
            status = lookup_status(self._registry, gateway_id)
            if status.stopped_reason is None:
                return OperationPlan(summary=f"gateway '{gateway_id}' is not stopped")
            return OperationPlan(
                summary=f"connect to gateway '{gateway_id}' ({status.address}) again",
                changes=[
                    FieldChange(
                        path=f"gateways.{gateway_id}.connection",
                        current=ConnectionState.STOPPED,
                        new=ConnectionState.CONNECTING,
                    )
                ],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            await self._database.run(lambda conn: delete_gateway_stop(conn, gateway_id))
            try:
                self._registry.start_gateway(gateway_id)
            except GatewayNotFoundError:
                raise ToolFailure(
                    "gateway_not_found", f"no gateway with id '{gateway_id}'"
                ) from None
            status = await self._wait_for_first_attempt(gateway_id, wait_seconds)
            return {"gateway_status": status.model_dump(mode="json")}

        return await self._runner.run(
            action="gateway_start",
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
