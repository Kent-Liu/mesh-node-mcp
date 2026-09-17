"""Scanning an IPv4 range for the Meshtastic TCP API.

Each address gets one connection: when it is accepted, the identity
handshake runs on that same connection. Connecting twice in a row is avoided
because the firmware resets a connection opened right after another one was
closed. The firmware also serves a single TCP client at a time and drops the
existing one when a new client connects, so a scan interrupts any app that
is connected to a node it finds.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
from collections.abc import Iterable
from dataclasses import dataclass

from mesh_node_mcp.discovery.handshake import (
    FrameDecoder,
    NodeIdentityCollector,
    config_request,
    disconnect_request,
)

PRIVATE_NETWORKS = (
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
)


class ScanRangeError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class HostOutcome:
    host: str
    identity: NodeIdentityCollector | None
    """None when the port accepted the connection but the handshake failed."""


def hosts_in(
    cidr: str,
    *,
    max_prefix: int,
    allowed: Iterable[ipaddress.IPv4Network] = PRIVATE_NETWORKS,
) -> list[str]:
    try:
        network = ipaddress.ip_network(cidr.strip(), strict=False)
    except ValueError as exc:
        raise ScanRangeError(f"'{cidr}' is not an IP range: {exc}") from None
    if not isinstance(network, ipaddress.IPv4Network):
        raise ScanRangeError("only IPv4 ranges can be scanned")
    if not any(network.subnet_of(a) for a in allowed):
        raise ScanRangeError(
            f"{network} is not inside a private range ({', '.join(str(a) for a in allowed)})"
        )
    if network.prefixlen < max_prefix:
        raise ScanRangeError(
            f"{network} has {network.num_addresses} addresses; the largest range allowed "
            f"is /{max_prefix}"
        )
    return [str(host) for host in network.hosts()]


async def scan_hosts(
    hosts: list[str],
    port: int,
    *,
    connect_timeout: float,
    handshake_timeout: float,
    concurrency: int,
) -> list[HostOutcome]:
    """Return the hosts that accepted a connection, in the order given."""
    limit = asyncio.Semaphore(concurrency)

    async def one(host: str) -> HostOutcome | None:
        async with limit:
            return await probe_host(host, port, connect_timeout, handshake_timeout)

    results = await asyncio.gather(*(one(host) for host in hosts))
    return [result for result in results if result is not None]


async def probe_host(
    host: str, port: int, connect_timeout: float, handshake_timeout: float
) -> HostOutcome | None:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), connect_timeout
        )
    except (OSError, TimeoutError):
        return None
    try:
        identity = await asyncio.wait_for(handshake(reader, writer), handshake_timeout)
    except (OSError, TimeoutError, asyncio.IncompleteReadError):
        identity = None
    finally:
        writer.close()
        with contextlib.suppress(OSError, TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), 2)
    if identity is not None and not identity.is_meshtastic:
        identity = None
    return HostOutcome(host, identity)


async def handshake(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> NodeIdentityCollector:
    decoder = FrameDecoder()
    collector = NodeIdentityCollector()
    writer.write(config_request())
    await writer.drain()
    while not (collector.identified or collector.complete):
        data = await reader.read(4096)
        if not data:
            break
        for payload in decoder.feed(data):
            collector.feed(payload)
    with contextlib.suppress(OSError):
        writer.write(disconnect_request())
        await writer.drain()
    return collector
