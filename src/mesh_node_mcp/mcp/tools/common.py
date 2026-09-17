from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Annotated, Any

from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field

from mesh_node_mcp.auth import principal_from_scope
from mesh_node_mcp.config import SafetyConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.risk import RISK_LABEL, Risk, annotations_for

logger = logging.getLogger(__name__)

GatewayArg = Annotated[str, Field(description="Gateway id, as returned by gateway_list")]

ConfirmationCodeArg = Annotated[
    str | None,
    Field(
        description=(
            "Omit on the first call to get a preview and a code; pass the code on a second "
            "call with identical arguments, after the user approved the preview"
        )
    ),
]


@dataclass(frozen=True)
class ToolSpec:
    name: str
    title: str
    description: str
    risk: Risk
    # Returns channel keys; registered only when safety.expose_channel_keys is set.
    exposes_channel_keys: bool = False


@dataclass
class ToolRegistrar:
    """Registers tools with annotations derived from their risk and applies operator policy.

    Tools listed in safety.disabled_tools are not registered at all, and when the
    whole service is read-only only read tools are registered, so agents never see
    tools they cannot use. Per-gateway read-only is enforced when a tool runs.
    """

    server: MCPServer
    safety: SafetyConfig
    registered: list[str] = field(default_factory=list)
    hidden: list[str] = field(default_factory=list)

    def tool(self, spec: ToolSpec) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        if RISK_LABEL[spec.risk] not in spec.description:
            raise ValueError(f"description of {spec.name} must state '{RISK_LABEL[spec.risk]}'")
        if not self.is_enabled(spec):
            self.hidden.append(spec.name)
            logger.info("tool %s is disabled by configuration", spec.name)
            return lambda fn: fn
        self.registered.append(spec.name)
        return self.server.tool(
            name=spec.name,
            title=spec.title,
            description=spec.description,
            annotations=annotations_for(spec.risk),
        )

    def is_enabled(self, spec: ToolSpec) -> bool:
        if spec.name in self.safety.disabled_tools:
            return False
        if spec.exposes_channel_keys and not self.safety.expose_channel_keys:
            return False
        return not (self.safety.read_only and spec.risk is not Risk.READ)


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
