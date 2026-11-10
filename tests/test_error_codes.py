"""docs/errors.md is the contract for scripts that react to error codes; keep it complete."""

import ast
import re
from pathlib import Path

import anyio
import pytest
from mcp import Client
from mcp.types import TextContent

from mesh_node_mcp.mcp.server import create_mcp_server
from tests.fakes import DirectCaller, FakeInterface, make_services

ROOT = Path(__file__).resolve().parent.parent
DOCS = [ROOT / "docs" / "errors.md", ROOT / "docs" / "errors.zh-TW.md"]
# The pattern docs/errors.md gives to scripts.
CODE_PATTERN = re.compile(r"Error executing tool \S+: ([a-z_]+): ")


def raised_codes() -> set[str]:
    codes: set[str] = set()
    for path in (ROOT / "src").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "ToolFailure"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                codes.add(node.args[0].value)
    return codes


def documented_codes(path: Path) -> set[str]:
    return set(re.findall(r"^\| `([a-z_]+)` \|", path.read_text(encoding="utf-8"), re.MULTILINE))


def test_source_raises_codes() -> None:
    # Guards the scan itself: an empty set would make the comparisons below pass.
    assert {"gateway_not_found", "invalid_argument", "rate_limited"} <= raised_codes()


@pytest.mark.parametrize("doc", DOCS, ids=lambda p: p.name)
def test_every_code_is_documented(doc: Path) -> None:
    assert documented_codes(doc) == raised_codes()


def test_documented_pattern_extracts_the_code() -> None:
    server = create_mcp_server(make_services(DirectCaller({"gw": FakeInterface()})))

    async def scenario() -> tuple[bool, str]:
        async with Client(server) as client:
            result = await client.call_tool("node_get_info", {"gateway": "nope", "node": "x"})
            content = result.content[0]
            assert isinstance(content, TextContent)
            return result.is_error, content.text

    is_error, text = anyio.run(scenario)
    assert is_error
    match = CODE_PATTERN.match(text)
    assert match is not None
    assert match.group(1) == "gateway_not_found"
    assert " Hint: " in text
