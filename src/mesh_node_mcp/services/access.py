"""Running SDK reads and calls on a gateway, with errors translated for agents."""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.gateway.manager import GatewayNotConnectedError, GatewayNotFoundError
from mesh_node_mcp.gateway.models import ConnectionState, GatewayStatus
from mesh_node_mcp.gateway.worker import WorkerTimeoutError

# Reads of state the SDK already holds in memory; no round trip to the node.
LOCAL_READ_TIMEOUT_SECONDS = 10.0


class GatewayStatusLookup(Protocol):
    def get_status(self, gateway_id: str) -> GatewayStatus: ...


def lookup_status(statuses: GatewayStatusLookup, gateway_id: str) -> GatewayStatus:
    try:
        return statuses.get_status(gateway_id)
    except GatewayNotFoundError:
        raise ToolFailure(
            "gateway_not_found",
            f"no gateway with id '{gateway_id}'",
            hint="Call gateway_list to see the available gateway ids.",
        ) from None


class GatewayCaller(Protocol):
    async def call[T](
        self,
        gateway_id: str,
        fn: Callable[[MeshInterfaceLike], T],
        *,
        timeout_seconds: float,
    ) -> T: ...


async def call_gateway[T](
    caller: GatewayCaller,
    gateway_id: str,
    fn: Callable[[MeshInterfaceLike], T],
    *,
    timeout_seconds: float = LOCAL_READ_TIMEOUT_SECONDS,
) -> T:
    try:
        return await caller.call(gateway_id, fn, timeout_seconds=timeout_seconds)
    except GatewayNotFoundError:
        raise ToolFailure(
            "gateway_not_found",
            f"no gateway with id '{gateway_id}'",
            hint="Call gateway_list to see the available gateway ids.",
        ) from None
    except GatewayNotConnectedError as exc:
        detail = f" (last error: {exc.last_error})" if exc.last_error else ""
        # While stopped nothing reconnects on its own, so waiting would never end.
        hint = (
            "Call gateway_start to connect again, or gateway_list for why it stopped."
            if exc.state is ConnectionState.STOPPED
            else "The service reconnects automatically; check gateway_list for next_retry_at."
        )
        raise ToolFailure(
            "gateway_not_connected",
            f"gateway '{gateway_id}' is {exc.state}{detail}",
            hint=hint,
        ) from None
    except WorkerTimeoutError as exc:
        raise ToolFailure(
            "gateway_timeout",
            str(exc),
            hint="The connection is being re-established; retry in a few seconds.",
        ) from None
