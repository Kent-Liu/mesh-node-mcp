"""Static bearer token authentication for the HTTP transport.

The MCP SDK's built-in auth expects an OAuth authorization server, which is
out of scope for a self-hosted appliance; a fixed set of named tokens is
enough and keeps setup simple. The matched token name is recorded in the ASGI
scope so that audit records can attribute each operation.
"""

from __future__ import annotations

import hmac
import json
from collections.abc import Mapping

from pydantic import SecretStr
from starlette.types import ASGIApp, Receive, Scope, Send

PRINCIPAL_SCOPE_KEY = "mesh_node_mcp.principal"


class BearerTokenMiddleware:
    def __init__(self, app: ASGIApp, tokens: Mapping[str, SecretStr]) -> None:
        if not tokens:
            raise ValueError("at least one token is required")
        self._app = app
        self._tokens = [
            (name, secret.get_secret_value().encode()) for name, secret in tokens.items()
        ]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        principal = self._authenticate(scope)
        if principal is None:
            await _send_unauthorized(send)
            return

        scope[PRINCIPAL_SCOPE_KEY] = principal
        await self._app(scope, receive, send)

    def _authenticate(self, scope: Scope) -> str | None:
        header = _get_header(scope, b"authorization")
        if header is None:
            return None
        scheme, _, credential = header.partition(b" ")
        if scheme.lower() != b"bearer" or not credential:
            return None
        credential = credential.strip()
        # Compare against every token without short-circuiting so response time
        # does not reveal which token, if any, was close to matching.
        matched: str | None = None
        for name, expected in self._tokens:
            if hmac.compare_digest(credential, expected) and matched is None:
                matched = name
        return matched


def principal_from_scope(scope: Mapping[str, object]) -> str | None:
    value = scope.get(PRINCIPAL_SCOPE_KEY)
    return value if isinstance(value, str) else None


def _get_header(scope: Scope, name: bytes) -> bytes | None:
    for key, value in scope.get("headers", []):
        if key.lower() == name:
            return value
    return None


async def _send_unauthorized(send: Send) -> None:
    body = json.dumps(
        {"error": "unauthorized", "detail": "missing or invalid bearer token"}
    ).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 401,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
                (b"www-authenticate", b'Bearer realm="mesh-node-mcp"'),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
