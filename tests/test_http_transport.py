"""End-to-end check of the HTTP stack: auth middleware in front of the MCP app."""

import socket
from contextlib import closing
from pathlib import Path

import anyio
import httpx2
import pytest
import uvicorn
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver import Context
from mcp.types import TextContent

from mesh_node_mcp.app import build_asgi_app
from mesh_node_mcp.config import load_config
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.mcp.tools.common import principal_of
from tests.fakes import make_services


def free_port() -> int:
    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TEST_TOKEN", "letmein")
    path = tmp_path / "config.yaml"
    port = free_port()
    path.write_text(
        f"server: {{host: 127.0.0.1, port: {port}}}\n"
        "auth:\n  tokens:\n    - {name: tester, value_env: TEST_TOKEN}\n",
        encoding="utf-8",
    )
    return load_config(path)


def test_http_requires_token_and_serves_mcp(config) -> None:
    async def scenario() -> None:
        mcp_server = create_mcp_server(make_services())

        @mcp_server.tool(name="whoami")
        async def whoami(ctx: Context) -> str:
            return principal_of(ctx) or "unknown"

        app = build_asgi_app(config, mcp_server)
        server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=config.server.port, log_config=None)
        )
        url = f"http://127.0.0.1:{config.server.port}/mcp"
        async with anyio.create_task_group() as tg:
            tg.start_soon(server.serve)
            # uvicorn exposes startup only as a flag, so poll it with an upper bound.
            with anyio.fail_after(10):
                while not server.started:
                    await anyio.sleep(0.05)

            async with httpx2.AsyncClient() as http:
                resp = await http.post(url, json={})
                assert resp.status_code == 401

            authed = httpx2.AsyncClient(headers={"Authorization": "Bearer letmein"})
            transport = streamable_http_client(url, http_client=authed)
            async with authed, Client(transport) as client:
                tools = await client.list_tools()
                assert isinstance(tools.tools, list)
                # The token name reaches tools so audit records can attribute operations.
                who = await client.call_tool("whoami", {})
                content = who.content[0]
                assert isinstance(content, TextContent) and content.text == "tester"

            server.should_exit = True

    anyio.run(scenario)
