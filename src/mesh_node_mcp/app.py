from __future__ import annotations

import logging

import anyio
import uvicorn
from mcp.server import MCPServer
from starlette.types import ASGIApp

from mesh_node_mcp import __version__
from mesh_node_mcp.auth import BearerTokenMiddleware
from mesh_node_mcp.config import AppConfig, resolve_tokens
from mesh_node_mcp.gateway.manager import GatewayManager
from mesh_node_mcp.health import health_file_path, heartbeat_loop
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.services.channels import ChannelService
from mesh_node_mcp.services.gateways import GatewayService
from mesh_node_mcp.services.node_config import NodeConfigService
from mesh_node_mcp.services.nodes import NodeService
from mesh_node_mcp.services.registry import Services

logger = logging.getLogger(__name__)


def build_asgi_app(config: AppConfig, mcp_server: MCPServer) -> ASGIApp:
    tokens = resolve_tokens(config.auth)
    # Cross-call state (confirmation codes, job ids) is passed explicitly as tool
    # arguments, so the transport runs stateless and needs no session affinity.
    starlette_app = mcp_server.streamable_http_app(
        streamable_http_path=config.server.path,
        stateless_http=True,
        host=config.server.host,
    )
    return BearerTokenMiddleware(starlette_app, tokens)


async def serve(config: AppConfig) -> None:
    manager = GatewayManager(config)
    services = Services(
        gateways=GatewayService(manager),
        nodes=NodeService(manager),
        channels=ChannelService(manager),
        node_config=NodeConfigService(manager),
    )
    mcp_server = create_mcp_server(services)
    app = build_asgi_app(config, mcp_server)
    uvicorn_config = uvicorn.Config(
        app,
        host=config.server.host,
        port=config.server.port,
        log_config=None,
        proxy_headers=False,
        server_header=False,
    )
    server = uvicorn.Server(uvicorn_config)

    logger.info(
        "mesh-node-mcp %s listening on %s:%d%s",
        __version__,
        config.server.host,
        config.server.port,
        config.server.path,
    )
    async with anyio.create_task_group() as tg:
        tg.start_soon(heartbeat_loop, health_file_path())
        tg.start_soon(manager.run)
        await server.serve()
        tg.cancel_scope.cancel()
