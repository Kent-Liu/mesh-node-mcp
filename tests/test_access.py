import anyio
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.manager import GatewayNotConnectedError
from mesh_node_mcp.gateway.models import ConnectionState
from mesh_node_mcp.gateway.worker import WorkerTimeoutError
from mesh_node_mcp.services.access import call_gateway
from tests.fakes import DirectCaller


def run_call(caller: DirectCaller, gateway: str = "gw") -> object:
    async def scenario() -> object:
        return await call_gateway(caller, gateway, lambda iface: iface)

    return anyio.run(scenario)


def test_success_returns_value() -> None:
    assert run_call(DirectCaller({"gw": "iface"})) == "iface"


@pytest.mark.parametrize(
    ("caller", "code", "fragment"),
    [
        (DirectCaller({}), "gateway_not_found", "gateway_list"),
        (
            DirectCaller(
                {}, GatewayNotConnectedError("gw", ConnectionState.DISCONNECTED, "cannot reach")
            ),
            "gateway_not_connected",
            "disconnected (last error: cannot reach)",
        ),
        (
            DirectCaller({}, WorkerTimeoutError("gateway 'gw' did not respond within 10s")),
            "gateway_timeout",
            "did not respond",
        ),
    ],
)
def test_errors_become_tool_failures(caller: DirectCaller, code: str, fragment: str) -> None:
    with pytest.raises(ToolFailure) as info:
        run_call(caller)
    assert info.value.code == code
    assert fragment in str(info.value)
    assert info.value.hint


def test_stopped_gateway_is_not_described_as_reconnecting() -> None:
    caller = DirectCaller({}, GatewayNotConnectedError("gw", ConnectionState.STOPPED, None))
    with pytest.raises(ToolFailure) as info:
        run_call(caller)
    # Telling an agent to wait for an automatic reconnect would make it wait forever.
    hint = info.value.hint or ""
    assert "gateway_start" in hint
    assert "reconnects automatically" not in hint
