from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Annotated

from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from mesh_node_mcp.auth import principal_from_scope
from mesh_node_mcp.errors import ToolFailure

GatewayArg = Annotated[str, Field(description="Gateway id, as returned by gateway_list")]

READ_ONLY_LOCAL = ToolAnnotations(read_only_hint=True, idempotent_hint=True, open_world_hint=False)
MESH_TRANSMIT = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=True
)


@contextmanager
def reported_failures() -> Iterator[None]:
    """Turn expected failures into tool errors the agent can act on."""
    try:
        yield
    except ToolFailure as exc:
        raise ToolError(str(exc)) from exc


def principal_of(ctx: Context) -> str | None:
    """Name of the bearer token that authenticated this request, when served over HTTP."""
    try:
        request = ctx.request_context.request
    except (AttributeError, LookupError, ValueError):
        return None
    scope = getattr(request, "scope", None)
    return principal_from_scope(scope) if isinstance(scope, dict) else None
