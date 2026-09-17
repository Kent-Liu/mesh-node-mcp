from typing import Any

import anyio
import pytest
from pydantic import SecretStr

from mesh_node_mcp.auth import BearerTokenMiddleware, principal_from_scope

TOKENS = {"desktop": SecretStr("token-a"), "laptop": SecretStr("token-b")}


class RecordingApp:
    def __init__(self) -> None:
        self.scopes: list[dict[str, Any]] = []

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        self.scopes.append(scope)
        if scope["type"] == "http":
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})


def call(app: Any, scope: dict[str, Any]) -> list[dict[str, Any]]:
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        sent.append(message)

    anyio.run(app, scope, receive, send)
    return sent


def http_scope(authorization: bytes | None) -> dict[str, Any]:
    headers = [(b"host", b"localhost")]
    if authorization is not None:
        headers.append((b"authorization", authorization))
    return {"type": "http", "method": "POST", "path": "/mcp", "headers": headers}


@pytest.mark.parametrize(
    ("header", "principal"),
    [
        (b"Bearer token-a", "desktop"),
        (b"bearer token-b", "laptop"),
        (b"Bearer  token-a ", "desktop"),
    ],
)
def test_valid_token_passes_and_records_principal(header: bytes, principal: str) -> None:
    inner = RecordingApp()
    sent = call(BearerTokenMiddleware(inner, TOKENS), http_scope(header))
    assert sent[0]["status"] == 200
    assert principal_from_scope(inner.scopes[0]) == principal


@pytest.mark.parametrize(
    "header",
    [None, b"", b"Bearer", b"Bearer wrong", b"Basic token-a", b"token-a", b"Bearer token-a-extra"],
)
def test_rejected(header: bytes | None) -> None:
    inner = RecordingApp()
    sent = call(BearerTokenMiddleware(inner, TOKENS), http_scope(header))
    assert sent[0]["status"] == 401
    assert (b"www-authenticate", b'Bearer realm="mesh-node-mcp"') in sent[0]["headers"]
    assert inner.scopes == []


def test_lifespan_passes_through_without_auth() -> None:
    inner = RecordingApp()
    call(BearerTokenMiddleware(inner, TOKENS), {"type": "lifespan"})
    assert inner.scopes[0]["type"] == "lifespan"


def test_requires_tokens() -> None:
    with pytest.raises(ValueError):
        BearerTokenMiddleware(RecordingApp(), {})
