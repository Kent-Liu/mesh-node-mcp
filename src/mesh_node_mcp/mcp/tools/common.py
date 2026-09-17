from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Annotated

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from mesh_node_mcp.errors import ToolFailure

GatewayArg = Annotated[str, Field(description="Gateway id, as returned by gateway_list")]

READ_ONLY_LOCAL = ToolAnnotations(read_only_hint=True, idempotent_hint=True, open_world_hint=False)


@contextmanager
def reported_failures() -> Iterator[None]:
    """Turn expected failures into tool errors the agent can act on."""
    try:
        yield
    except ToolFailure as exc:
        raise ToolError(str(exc)) from exc
