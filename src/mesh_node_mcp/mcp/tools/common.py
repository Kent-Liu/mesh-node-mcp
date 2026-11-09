from __future__ import annotations

import functools
import inspect
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Annotated, Any, get_type_hints

from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult, TextContent
from pydantic import BaseModel, Field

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
        register = self.server.tool(
            name=spec.name,
            title=spec.title,
            description=spec.description,
            annotations=annotations_for(spec.risk),
        )
        return lambda fn: register(compact_text_result(fn))

    def is_enabled(self, spec: ToolSpec) -> bool:
        if spec.name in self.safety.disabled_tools:
            return False
        if spec.exposes_channel_keys and not self.safety.expose_channel_keys:
            return False
        return not (self.safety.read_only and spec.risk is not Risk.READ)


def compact_text_result(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Make the text block of a model result compact JSON instead of the SDK's indented dump.

    Agents read the text block and ignore structuredContent, so the text must carry
    the full result; indentation only adds tokens. Both blocks hold the same data.
    """
    hints = get_type_hints(fn, include_extras=True)
    returned = hints.get("return")
    if not (isinstance(returned, type) and issubclass(returned, BaseModel)):
        return fn

    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> CallToolResult:
        model = await fn(*args, **kwargs)
        return CallToolResult(
            content=[TextContent(type="text", text=model.model_dump_json(by_alias=True))],
            structured_content=model.model_dump(mode="json", by_alias=True),
        )

    # The SDK reads the signature to build the argument and output schemas; the
    # annotations are resolved here because the wrapper lives in another module.
    signature = inspect.signature(fn)
    parameters = [
        p.replace(annotation=hints.get(p.name, p.annotation)) for p in signature.parameters.values()
    ]
    wrapper.__signature__ = signature.replace(  # pyright: ignore[reportAttributeAccessIssue]
        parameters=parameters, return_annotation=Annotated[CallToolResult, returned]
    )
    return wrapper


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
