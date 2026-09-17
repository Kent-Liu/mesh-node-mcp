import anyio
from mcp import Client

from mesh_node_mcp import SERVER_NAME
from mesh_node_mcp.mcp.server import create_mcp_server
from tests.fakes import make_services


def test_server_lists_tools_in_memory() -> None:
    async def scenario() -> None:
        async with Client(create_mcp_server(make_services())) as client:
            result = await client.list_tools()
            assert isinstance(result.tools, list)

    anyio.run(scenario)


def test_server_identity() -> None:
    server = create_mcp_server(make_services())
    assert server.name == SERVER_NAME
