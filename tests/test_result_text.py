"""The text block of a tool result is what most agents read, so it must be compact JSON."""

import json
from typing import Any

import anyio
from mcp import Client

from mesh_node_mcp.mcp.server import create_mcp_server
from tests.fakes import DirectCaller, FakeInterface, make_services


def call(tool: str, arguments: dict[str, Any]) -> Any:
    server = create_mcp_server(make_services(DirectCaller({"gw": FakeInterface()})))

    async def scenario() -> Any:
        async with Client(server) as client:
            return await client.call_tool(tool, arguments)

    return anyio.run(scenario)


def test_text_is_compact_json_equal_to_structured_content() -> None:
    result = call("node_list", {"gateway": "gw"})
    text = result.content[0].text
    assert "\n" not in text
    assert json.loads(text) == result.structured_content
    assert text == json.dumps(result.structured_content, separators=(",", ":"), ensure_ascii=False)


def test_non_ascii_is_not_escaped() -> None:
    result = call("channel_list", {"gateway": "gw"})
    assert "\\u" not in result.content[0].text


def test_errors_stay_plain_text() -> None:
    result = call("node_get_info", {"gateway": "nope"})
    assert result.is_error
    assert result.content[0].text.startswith(
        "Error executing tool node_get_info: gateway_not_found"
    )
