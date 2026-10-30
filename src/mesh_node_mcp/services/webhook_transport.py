"""Posting signed notifications to webhook endpoints (E-2, E-6).

Any authenticated token can register a URL, and a token may be used from
outside the local network, so a URL is only accepted when it is https and
every address its host resolves to is public. The check is repeated before
each request, and the request then connects to the address that was checked,
with TLS still verifying the certificate against the original host name. That
closes the gap where DNS answers with a public address at check time and an
internal one when the connection is made.
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import socket
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

import anyio
import httpx2

from mesh_node_mcp import __version__
from mesh_node_mcp.errors import ToolFailure

REQUEST_TIMEOUT_SECONDS = 10.0
MAX_URL_LENGTH = 2048

EVENT_HEADER = "X-Mesh-Node-Event"
DELIVERY_HEADER = "X-Mesh-Node-Delivery"
SIGNATURE_HEADER = "X-Mesh-Node-Signature"

type Resolver = Callable[[str, int], Awaitable[list[str]]]


@dataclass(frozen=True, slots=True)
class WebhookTarget:
    url: str
    host: str
    port: int
    path: str


@dataclass(frozen=True, slots=True)
class PostOutcome:
    status: int | None = None
    error: str | None = None
    # The address check refused the host; trying again cannot help.
    refused: bool = False

    @property
    def ok(self) -> bool:
        return self.status is not None and 200 <= self.status < 300

    @property
    def retryable(self) -> bool:
        """Worth another attempt: the endpoint may come back, unlike a refusal."""
        if self.status is None:
            return not self.refused
        return self.status == 429 or self.status >= 500

    def describe(self) -> str:
        if self.status is not None:
            return f"HTTP {self.status}"
        return self.error or "unknown error"


def parse_target(url: str) -> WebhookTarget:
    """Check the form of a webhook URL; the addresses are checked separately."""
    if len(url) > MAX_URL_LENGTH:
        raise ToolFailure("invalid_argument", f"URL is longer than {MAX_URL_LENGTH} characters")
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as exc:
        raise ToolFailure("invalid_argument", f"not a valid URL: {exc}") from None
    if parts.scheme.lower() != "https":
        raise ToolFailure(
            "invalid_argument",
            "webhook URL must use https",
            hint="Notifications carry message contents, so plain http is refused.",
        )
    if not parts.hostname:
        raise ToolFailure("invalid_argument", "webhook URL has no host")
    if parts.username is not None or parts.password is not None:
        raise ToolFailure(
            "invalid_argument",
            "webhook URL must not contain credentials",
            hint="Use the secret, or the authorization value, to authenticate notifications.",
        )
    if parts.fragment:
        raise ToolFailure("invalid_argument", "webhook URL must not contain a fragment")
    path = parts.path or "/"
    if parts.query:
        path += f"?{parts.query}"
    return WebhookTarget(url=url, host=parts.hostname, port=port or 443, path=path)


async def resolve_host(host: str, port: int) -> list[str]:
    infos = await anyio.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    addresses: list[str] = []
    for _family, _type, _proto, _name, sockaddr in infos:
        address = str(sockaddr[0])
        if address not in addresses:
            addresses.append(address)
    return addresses


def address_refusal(address: str, *, allow_private: bool) -> str | None:
    """Why an address may not be posted to, or None when it may."""
    ip = ipaddress.ip_address(address.split("%", 1)[0])
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip.is_unspecified or ip.is_multicast:
        return "not a unicast address"
    if allow_private or ip.is_global:
        return None
    # Python counts the CGNAT range (Tailscale's 100.64.0.0/10) as not global too.
    return "not a public address"


def sign(secret: str, timestamp: int, body: bytes) -> str:
    """Signature header value: HMAC-SHA256 of '<timestamp>.<body>' with the endpoint secret."""
    digest = hmac.new(
        secret.encode(), str(timestamp).encode() + b"." + body, hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={digest}"


class WebhookSender:
    def __init__(
        self,
        *,
        allow_private: bool = False,
        resolver: Resolver = resolve_host,
        transport: httpx2.AsyncBaseTransport | None = None,
        timeout_seconds: float = REQUEST_TIMEOUT_SECONDS,
    ) -> None:
        self._allow_private = allow_private
        self._resolver = resolver
        self._transport = transport
        self._timeout = timeout_seconds

    async def check(self, target: WebhookTarget) -> str:
        """The address to connect to; ToolFailure when the host may not be posted to."""
        try:
            addresses = await self._resolver(target.host, target.port)
        except OSError as exc:
            raise ToolFailure(
                "webhook_unreachable", f"cannot resolve {target.host}: {exc}"
            ) from None
        if not addresses:
            raise ToolFailure("webhook_unreachable", f"{target.host} has no address")
        # Every address must pass: the client library would try the others too.
        for address in addresses:
            refusal = address_refusal(address, allow_private=self._allow_private)
            if refusal is not None:
                where = address if address == target.host else f"{target.host} ({address})"
                raise ToolFailure(
                    "webhook_target_refused",
                    f"{where} is {refusal}",
                    hint="Webhook endpoints must be reachable on the public internet.",
                )
        return addresses[0]

    async def post(
        self,
        target: WebhookTarget,
        secret: str,
        event: str,
        delivery_id: str,
        body: bytes,
        *,
        authorization: str | None = None,
    ) -> PostOutcome:
        try:
            address = await self.check(target)
        except ToolFailure as failure:
            return PostOutcome(
                error=failure.message, refused=failure.code == "webhook_target_refused"
            )
        literal = f"[{address}]" if ":" in address else address
        host = f"[{target.host}]" if ":" in target.host else target.host
        host_header = host if target.port == 443 else f"{host}:{target.port}"
        headers = {
            "Host": host_header,
            "Content-Type": "application/json",
            "User-Agent": f"mesh-node-mcp/{__version__}",
            EVENT_HEADER: event,
            DELIVERY_HEADER: delivery_id,
            SIGNATURE_HEADER: sign(secret, int(time.time()), body),
        }
        if authorization is not None:
            headers["Authorization"] = authorization
        extensions = {} if _is_ip(target.host) else {"sni_hostname": target.host}
        # A client per request: pooled connections are keyed by address, and two
        # endpoints behind one address must not share a TLS session for the wrong name.
        try:
            async with httpx2.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
                follow_redirects=False,
                trust_env=False,
            ) as client:
                response = await client.post(
                    f"https://{literal}:{target.port}{target.path}",
                    content=body,
                    headers=headers,
                    extensions=extensions,
                )
        except httpx2.TimeoutException:
            return PostOutcome(error=f"no response within {self._timeout:.0f} seconds")
        except httpx2.HTTPError as exc:
            detail = f": {exc}" if str(exc) else ""
            return PostOutcome(error=f"{type(exc).__name__}{detail}")
        return PostOutcome(status=response.status_code)


def _is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True
