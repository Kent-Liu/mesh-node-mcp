"""Finding nodes that could become gateways (DSC-1 to DSC-5).

Discovery only reports what it finds; adding a gateway is a separate call.
Addresses and serial devices already used by a gateway are never contacted,
because a second connection would disturb the gateway's own link.
"""

from __future__ import annotations

import socket
import time
from typing import Any, Literal, Protocol

import anyio
import serial
from pydantic import BaseModel, Field

from mesh_node_mcp.config import DiscoveryConfig
from mesh_node_mcp.discovery import network_scan, serial_ports
from mesh_node_mcp.discovery.handshake import NodeIdentityCollector
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.firmware import is_supported, parse_firmware_version
from mesh_node_mcp.gateway.models import GatewayStatus
from mesh_node_mcp.services.audit import AuditLog

HANDSHAKE_TIMEOUT_SECONDS = 10.0
SERIAL_PROBE_TIMEOUT_SECONDS = 10.0


class GatewayStatusSource(Protocol):
    def list_status(self) -> list[GatewayStatus]: ...


class SerialPortInfo(BaseModel):
    device: str
    stable_path: str | None = Field(
        default=None,
        description="/dev/serial/by-id path that stays the same across replugging, if any",
    )
    description: str | None = None
    manufacturer: str | None = None
    product: str | None = None
    serial_number: str | None = None
    usb_id: str | None = Field(default=None, description="USB vendor:product id in hex")
    usb_label: str | None = Field(default=None, description="Known USB interface, if recognised")
    likely_meshtastic: bool = Field(
        description="The USB interface is common on Meshtastic boards; probe to confirm"
    )
    gateway: str | None = Field(default=None, description="Gateway already using this port")


class SerialPortListResult(BaseModel):
    ports: list[SerialPortInfo]
    note: str


class DiscoveredNode(BaseModel):
    address: str = Field(description="host:port or serial device")
    node_id: str
    node_num: int
    long_name: str | None = None
    short_name: str | None = None
    hw_model: str | None = None
    role: str | None = None
    firmware_version: str | None = None
    firmware_supported: bool | None = Field(
        default=None, description="False means gateways on this node will be read-only"
    )
    gateway: str | None = Field(
        default=None, description="Gateway already connected to this node over another link"
    )
    gateway_add_arguments: dict[str, Any] | None = Field(
        default=None, description="Arguments for gateway_add, apart from choosing an id"
    )


class SerialProbeResult(BaseModel):
    device: str
    outcome: Literal["identified", "no_response"] = Field(
        description="no_response: the port opened but no Meshtastic node answered"
    )
    node: DiscoveredNode | None = None
    elapsed_seconds: float


class SkippedAddress(BaseModel):
    address: str
    gateway: str


class NetworkScanResult(BaseModel):
    cidr: str
    port: int
    hosts_scanned: int
    nodes: list[DiscoveredNode]
    other_open_addresses: list[str] = Field(
        description="Accepted a connection on the port but did not answer as a Meshtastic node"
    )
    skipped: list[SkippedAddress] = Field(description="Addresses already used by a gateway")
    elapsed_seconds: float


class DiscoveryService:
    def __init__(
        self,
        config: DiscoveryConfig,
        statuses: GatewayStatusSource,
        audit: AuditLog,
        *,
        allowed_networks: tuple[Any, ...] = network_scan.PRIVATE_NETWORKS,
    ) -> None:
        self._config = config
        self._statuses = statuses
        self._audit = audit
        self._allowed = allowed_networks

    async def list_serial_ports(self) -> SerialPortListResult:
        records = await anyio.to_thread.run_sync(serial_ports.list_serial_ports)
        gateways = self._serial_gateways()
        ports = [
            SerialPortInfo(
                device=r.device,
                stable_path=r.stable_path,
                description=r.description,
                manufacturer=r.manufacturer,
                product=r.product,
                serial_number=r.serial_number,
                usb_id=f"{r.vid:04x}:{r.pid:04x}"
                if r.vid is not None and r.pid is not None
                else None,
                usb_label=r.usb_label,
                likely_meshtastic=r.likely_meshtastic,
                gateway=_serial_owner(gateways, r.device),
            )
            for r in records
        ]
        ports.sort(key=lambda p: (not p.likely_meshtastic, p.device))
        return SerialPortListResult(
            ports=ports,
            note=(
                "Only devices passed into the container are visible. Ports were not opened; "
                "use discovery_serial_probe on a likely port to identify the node."
            ),
        )

    async def probe_serial(self, device: str, *, principal: str | None) -> SerialProbeResult:
        parameters = {"device": device}
        started = time.monotonic()
        try:
            owner = _serial_owner(self._serial_gateways(), device)
            if owner is not None:
                raise ToolFailure(
                    "device_in_use",
                    f"{device} is used by gateway '{owner}'",
                    hint="Use node_get_info on that gateway instead.",
                )
            try:
                identity = await anyio.to_thread.run_sync(
                    serial_ports.probe_serial, device, SERIAL_PROBE_TIMEOUT_SECONDS
                )
            except serial.SerialException as exc:
                raise ToolFailure(
                    "device_unavailable",
                    f"cannot open {device}: {exc}",
                    hint=(
                        "Check the path with discovery_serial_ports; the port may be in use by "
                        "another program or not passed into the container."
                    ),
                ) from None
        except ToolFailure as failure:
            await self._record(
                "discovery_serial_probe", parameters, principal, "rejected", str(failure)
            )
            raise
        node = self._node(device, identity, {"transport": "serial", "device": device})
        result = SerialProbeResult(
            device=device,
            outcome="identified" if node else "no_response",
            node=node,
            elapsed_seconds=round(time.monotonic() - started, 1),
        )
        await self._record(
            "discovery_serial_probe",
            parameters,
            principal,
            "success",
            f"{result.outcome} {node.node_id if node else ''}".strip(),
        )
        return result

    async def scan_network(
        self, cidr: str, *, port: int, principal: str | None
    ) -> NetworkScanResult:
        parameters = {"cidr": cidr, "port": port}
        started = time.monotonic()
        try:
            hosts = network_scan.hosts_in(
                cidr, max_prefix=self._config.max_scan_prefix, allowed=self._allowed
            )
        except network_scan.ScanRangeError as exc:
            failure = ToolFailure(
                "invalid_argument",
                str(exc),
                hint=(
                    "Scan the private network the nodes are on, for example 192.168.1.0/24; "
                    f"ranges larger than /{self._config.max_scan_prefix} are refused."
                ),
            )
            await self._record(
                "discovery_network_scan", parameters, principal, "rejected", str(failure)
            )
            raise failure from None

        in_use = await self._tcp_gateway_addresses(port)
        skipped = [
            SkippedAddress(address=f"{h}:{port}", gateway=in_use[h]) for h in hosts if h in in_use
        ]
        targets = [h for h in hosts if h not in in_use]
        outcomes = await network_scan.scan_hosts(
            targets,
            port,
            connect_timeout=self._config.connect_timeout_seconds,
            handshake_timeout=HANDSHAKE_TIMEOUT_SECONDS,
            concurrency=self._config.scan_concurrency,
        )
        nodes: list[DiscoveredNode] = []
        other: list[str] = []
        for outcome in outcomes:
            address = f"{outcome.host}:{port}"
            arguments: dict[str, Any] = {"transport": "tcp", "host": outcome.host}
            if port != 4403:
                arguments["port"] = port
            node = self._node(address, outcome.identity, arguments)
            if node is None:
                other.append(address)
            else:
                nodes.append(node)
        result = NetworkScanResult(
            cidr=cidr,
            port=port,
            hosts_scanned=len(targets),
            nodes=nodes,
            other_open_addresses=other,
            skipped=skipped,
            elapsed_seconds=round(time.monotonic() - started, 1),
        )
        await self._record(
            "discovery_network_scan",
            parameters,
            principal,
            "success",
            f"scanned {len(targets)} hosts, found {len(nodes)} node(s)",
        )
        return result

    def _node(
        self,
        address: str,
        identity: NodeIdentityCollector | None,
        arguments: dict[str, Any],
    ) -> DiscoveredNode | None:
        if identity is None or identity.node_num is None:
            return None
        version = parse_firmware_version(identity.firmware_version)
        gateway = next(
            (
                s.id
                for s in self._statuses.list_status()
                if s.node is not None and s.node.num == identity.node_num
            ),
            None,
        )
        return DiscoveredNode(
            address=address,
            node_id=f"!{identity.node_num:08x}",
            node_num=identity.node_num,
            long_name=identity.long_name,
            short_name=identity.short_name,
            hw_model=identity.hw_model,
            role=identity.role,
            firmware_version=identity.firmware_version,
            firmware_supported=is_supported(version) if version is not None else None,
            gateway=gateway,
            gateway_add_arguments=None if gateway else arguments,
        )

    def _serial_gateways(self) -> dict[str, str]:
        return {s.address: s.id for s in self._statuses.list_status() if s.transport == "serial"}

    async def _tcp_gateway_addresses(self, port: int) -> dict[str, str]:
        """Map the IPv4 addresses of TCP gateways on `port` to gateway ids."""
        result: dict[str, str] = {}
        for status in self._statuses.list_status():
            if status.transport != "tcp":
                continue
            host, _, gateway_port = status.address.rpartition(":")
            if int(gateway_port) != port:
                continue
            for address in await _resolve(host):
                result[address] = status.id
        return result

    async def _record(
        self,
        action: str,
        parameters: dict[str, Any],
        principal: str | None,
        outcome: Any,
        detail: str,
    ) -> None:
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=None,
            parameters=parameters,
            outcome=outcome,
            detail=detail,
        )


def _serial_owner(gateways: dict[str, str], device: str) -> str | None:
    for path, gateway in gateways.items():
        if serial_ports.same_device(path, device):
            return gateway
    return None


async def _resolve(host: str) -> list[str]:
    try:
        infos = await anyio.getaddrinfo(host, None, family=socket.AF_INET)
    except OSError:
        return [host]
    return sorted({str(info[4][0]) for info in infos}) or [host]
