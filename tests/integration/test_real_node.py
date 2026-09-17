"""Checks against a real node. Skipped unless a node address is provided.

    MESH_NODE_MCP_TEST_TCP_HOST=192.168.1.10 uv run pytest tests/integration

Only reads from the node; no configuration is changed.
"""

import os
import time
from collections.abc import Iterator
from typing import Any

import anyio
import pytest

from mesh_node_mcp.config import AppConfig
from mesh_node_mcp.gateway.connection import open_interface, read_identity
from mesh_node_mcp.gateway.firmware import parse_firmware_version
from mesh_node_mcp.gateway.manager import GatewayManager
from mesh_node_mcp.gateway.models import ConnectionState

HOST = os.environ.get("MESH_NODE_MCP_TEST_TCP_HOST")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not HOST, reason="MESH_NODE_MCP_TEST_TCP_HOST not set"),
]


@pytest.fixture(autouse=True)
def pause_between_connections() -> Iterator[None]:
    # The firmware resets a TCP connection opened right after the previous one closed.
    yield
    time.sleep(2)


def config_for(*gateways: dict[str, Any]) -> AppConfig:
    return AppConfig.model_validate(
        {"auth": {"tokens": [{"name": "t", "value_env": "T"}]}, "gateways": list(gateways)}
    )


def test_open_and_read_identity() -> None:
    config = config_for({"id": "real", "transport": "tcp", "host": HOST})
    interface = open_interface(config.gateways[0])
    try:
        identity = read_identity(interface)
    finally:
        interface.close()
    assert identity.id.startswith("!")
    assert parse_firmware_version(identity.firmware_version) is not None


def test_manager_connects_and_shuts_down_cleanly() -> None:
    config = config_for({"id": "real", "transport": "tcp", "host": HOST})
    manager = GatewayManager(config)

    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(manager.run)
            with anyio.fail_after(90):
                while manager.get_status("real").state != ConnectionState.CONNECTED:
                    await anyio.sleep(0.2)
            tg.cancel_scope.cancel()

    anyio.run(scenario)
    assert manager.get_status("real").state == ConnectionState.STOPPED


def test_unreachable_host_fails_fast() -> None:
    # TEST-NET-1 is never routed, so the probe must time out rather than hang.
    config = config_for({"id": "void", "transport": "tcp", "host": "192.0.2.1"})
    manager = GatewayManager(config, backoff=lambda attempt: 3600)

    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(manager.run)
            with anyio.fail_after(20):
                while manager.get_status("void").last_error is None:
                    await anyio.sleep(0.2)
            tg.cancel_scope.cancel()

    anyio.run(scenario)
    assert "cannot reach 192.0.2.1:4403" in (manager.get_status("void").last_error or "")


def test_query_services_against_real_node() -> None:
    from mesh_node_mcp.safety.redaction import REDACTED
    from mesh_node_mcp.services.channels import ChannelService
    from mesh_node_mcp.services.node_config import NodeConfigService
    from mesh_node_mcp.services.nodes import NodeService

    config = config_for({"id": "real", "transport": "tcp", "host": HOST})
    manager = GatewayManager(config)
    results: dict[str, Any] = {}

    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(manager.run)
            with anyio.fail_after(90):
                while manager.get_status("real").state != ConnectionState.CONNECTED:
                    await anyio.sleep(0.2)
            nodes = NodeService(manager)
            results["info"] = await nodes.gateway_info("real")
            results["nodes"] = await nodes.list_nodes("real", limit=5)
            own_id = results["info"].node.id
            results["telemetry"] = await nodes.telemetry("real", own_id)
            results["channels"] = await ChannelService(manager).list_channels(
                "real", include_disabled=True
            )
            node_config = NodeConfigService(manager)
            results["config"] = await node_config.get_config("real", None)
            results["export"] = await node_config.export_config("real")
            tg.cancel_scope.cancel()

    anyio.run(scenario)

    info = results["info"]
    assert parse_firmware_version(info.node.firmware_version) is not None
    assert info.lora.region
    assert info.nodedb_size >= 1

    listed = results["nodes"]
    assert 1 <= listed.returned <= 5
    assert listed.total_matching >= listed.returned
    heard = [n.last_heard for n in listed.nodes if n.last_heard is not None]
    assert heard == sorted(heard, reverse=True)

    assert results["telemetry"].node.is_gateway

    channels = results["channels"].channels
    assert len(channels) == 8
    assert channels[0].role == "PRIMARY"

    cfg = results["config"]
    assert "lora" in cfg.config and "mqtt" in cfg.module_config
    private_key = cfg.config["security"].get("private_key")
    assert private_key in ("", REDACTED)

    export = results["export"]
    assert export.yaml.startswith("# mesh-node-mcp configuration export")
    assert export.redacted_fields == cfg.redacted_fields
