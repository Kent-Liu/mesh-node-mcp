import asyncio
import ipaddress
import os
import threading
from types import SimpleNamespace
from typing import Any

import anyio
import pytest
from meshtastic.protobuf import config_pb2, mesh_pb2

from mesh_node_mcp.config import DiscoveryConfig
from mesh_node_mcp.discovery import serial_ports
from mesh_node_mcp.discovery.handshake import (
    NODELESS_CONFIG_ID,
    FrameDecoder,
    NodeIdentityCollector,
    frame,
)
from mesh_node_mcp.discovery.network_scan import ScanRangeError, hosts_in
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.models import NodeIdentity
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.discovery import DiscoveryService
from mesh_node_mcp.storage.database import IN_MEMORY, Database
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import StaticStatusSource, connected_status

NODE_NUM = 0xB5C6D7E8


def from_radio_frame(**fields: Any) -> bytes:
    payload = mesh_pb2.FromRadio(**fields).SerializeToString()
    return bytes([0x94, 0xC3, len(payload) >> 8, len(payload) & 0xFF]) + payload


def node_frames(node_num: int = NODE_NUM, firmware: str = "2.7.15.1afff42") -> bytes:
    return b"".join(
        [
            from_radio_frame(my_info=mesh_pb2.MyNodeInfo(my_node_num=node_num)),
            from_radio_frame(
                node_info=mesh_pb2.NodeInfo(
                    num=node_num,
                    user=mesh_pb2.User(
                        long_name="Ridge Station",
                        short_name="RS",
                        hw_model=mesh_pb2.HardwareModel.HELTEC_WSL_V3,
                    ),
                )
            ),
            from_radio_frame(
                metadata=mesh_pb2.DeviceMetadata(
                    firmware_version=firmware,
                    hw_model=mesh_pb2.HardwareModel.HELTEC_WSL_V3,
                    role=config_pb2.Config.DeviceConfig.Role.CLIENT_MUTE,
                )
            ),
            from_radio_frame(config_complete_id=NODELESS_CONFIG_ID),
        ]
    )


# --- framing --------------------------------------------------------------------


def test_request_frame_layout() -> None:
    data = frame(mesh_pb2.ToRadio(want_config_id=NODELESS_CONFIG_ID))
    assert data[:2] == bytes([0x94, 0xC3])
    assert int.from_bytes(data[2:4], "big") == len(data) - 4


def test_decoder_handles_split_frames_and_log_text() -> None:
    stream = b"INFO boot\r\n" + node_frames() + b"DEBUG \x94 noise"
    decoder = FrameDecoder()
    payloads: list[bytes] = []
    for i in range(0, len(stream), 7):
        payloads += decoder.feed(stream[i : i + 7])
    assert len(payloads) == 4


def test_decoder_skips_impossible_lengths() -> None:
    decoder = FrameDecoder()
    assert decoder.feed(bytes([0x94, 0xC3, 0xFF, 0xFF]) + node_frames()) != []


def test_collector_builds_identity() -> None:
    collector = NodeIdentityCollector()
    for payload in FrameDecoder().feed(node_frames()):
        collector.feed(payload)
    assert collector.identified and collector.complete
    assert collector.node_id == "!b5c6d7e8"
    assert (collector.long_name, collector.short_name) == ("Ridge Station", "RS")
    assert collector.hw_model == "HELTEC_WSL_V3" and collector.role == "CLIENT_MUTE"
    assert collector.firmware_version == "2.7.15.1afff42"


def test_collector_ignores_garbage() -> None:
    collector = NodeIdentityCollector()
    collector.feed(b"\xff\xff\xff")
    assert not collector.is_meshtastic


# --- ranges ---------------------------------------------------------------------


def test_hosts_in_accepts_private_ranges() -> None:
    assert len(hosts_in("192.168.20.0/24", max_prefix=22)) == 254
    assert hosts_in("192.168.20.17", max_prefix=22) == ["192.168.20.17"]
    assert len(hosts_in("10.1.2.3/22", max_prefix=22)) == 1022


@pytest.mark.parametrize(
    ("cidr", "message"),
    [
        ("8.8.8.0/24", "not inside a private range"),
        ("172.32.0.0/24", "not inside a private range"),
        ("10.0.0.0/21", "largest range allowed is /22"),
        ("fd00::/64", "only IPv4"),
        ("192.168.1.300/24", "not an IP range"),
    ],
)
def test_hosts_in_refuses(cidr: str, message: str) -> None:
    with pytest.raises(ScanRangeError, match=message):
        hosts_in(cidr, max_prefix=22)


# --- network scan ---------------------------------------------------------------


class FakeNodeServer:
    """TCP server on localhost answering the config request like a node."""

    def __init__(self, reply: bytes | None) -> None:
        self.reply = reply
        self.connections = 0
        self.port = 0

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        try:
            await reader.readexactly(32 + 4)  # wake bytes and frame header
            if self.reply is not None:
                writer.write(self.reply)
                await writer.drain()
            while await reader.read(4096):
                pass
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


def scan(
    servers: list[FakeNodeServer],
    statuses: list[Any] | None = None,
    cidr: str = "127.0.0.1/32",
    port_of: int = 0,
) -> tuple[Any, Database]:
    database = Database(IN_MEMORY)
    database.open()

    async def scenario() -> Any:
        started = []
        for server in servers:
            listener = await asyncio.start_server(server.handle, "127.0.0.1", 0)
            server.port = listener.sockets[0].getsockname()[1]
            started.append(listener)
        service = DiscoveryService(
            DiscoveryConfig(connect_timeout_seconds=1),
            StaticStatusSource(statuses or []),
            AuditLog(database),
            allowed_networks=(ipaddress.IPv4Network("127.0.0.0/8"),),
        )
        port = servers[port_of].port
        try:
            return await service.scan_network(cidr, port=port, principal="desktop")
        finally:
            for listener in started:
                listener.close()

    return anyio.run(scenario, backend="asyncio"), database


def test_scan_identifies_node() -> None:
    server = FakeNodeServer(node_frames())
    result, database = scan([server])
    assert result.hosts_scanned == 1 and result.other_open_addresses == []
    node = result.nodes[0]
    assert node.node_id == "!b5c6d7e8" and node.long_name == "Ridge Station"
    assert node.firmware_supported is True and node.gateway is None
    assert node.gateway_add_arguments == {
        "transport": "tcp",
        "host": "127.0.0.1",
        "port": server.port,
    }
    assert server.connections == 1
    audit = database.run_sync(recent_audit)[0]
    assert audit["action"] == "discovery_network_scan" and audit["outcome"] == "success"


def test_scan_reports_old_firmware_and_existing_gateway() -> None:
    server = FakeNodeServer(node_frames(firmware="2.5.6.abc"))
    status = connected_status("serial-gw").model_copy(
        update={
            "transport": "serial",
            "address": "/dev/ttyUSB0",
            "node": NodeIdentity(num=NODE_NUM, id="!b5c6d7e8"),
        }
    )
    result, _ = scan([server], statuses=[status])
    node = result.nodes[0]
    assert node.firmware_supported is False
    assert node.gateway == "serial-gw" and node.gateway_add_arguments is None


def test_scan_lists_other_services_on_the_port(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.discovery.HANDSHAKE_TIMEOUT_SECONDS", 0.5)
    server = FakeNodeServer(b"HTTP/1.1 400 Bad Request\r\n\r\n")
    result, _ = scan([server])
    assert result.nodes == [] and result.other_open_addresses == [f"127.0.0.1:{server.port}"]


def test_scan_skips_gateway_addresses_without_connecting() -> None:
    server = FakeNodeServer(node_frames())

    database = Database(IN_MEMORY)
    database.open()

    async def scenario() -> Any:
        listener = await asyncio.start_server(server.handle, "127.0.0.1", 0)
        server.port = listener.sockets[0].getsockname()[1]
        status = connected_status("home").model_copy(update={"address": f"localhost:{server.port}"})
        service = DiscoveryService(
            DiscoveryConfig(),
            StaticStatusSource([status]),
            AuditLog(database),
            allowed_networks=(ipaddress.IPv4Network("127.0.0.0/8"),),
        )
        try:
            return await service.scan_network("127.0.0.1/32", port=server.port, principal=None)
        finally:
            listener.close()

    result = anyio.run(scenario, backend="asyncio")
    assert result.nodes == [] and result.hosts_scanned == 0
    assert result.skipped[0].gateway == "home"
    assert server.connections == 0


def test_scan_refuses_public_range_and_audits() -> None:
    database = Database(IN_MEMORY)
    database.open()
    service = DiscoveryService(DiscoveryConfig(), StaticStatusSource(), AuditLog(database))

    async def scenario() -> Any:
        return await service.scan_network("8.8.8.0/24", port=4403, principal=None)

    with pytest.raises(ToolFailure) as info:
        anyio.run(scenario)
    assert info.value.code == "invalid_argument"
    assert database.run_sync(recent_audit)[0]["outcome"] == "rejected"


# --- serial ---------------------------------------------------------------------


def fake_port(device: str, vid: int | None, pid: int | None) -> Any:
    return SimpleNamespace(
        device=device,
        description="USB Single Serial",
        manufacturer="n/a" if vid is None else "Silicon Labs",
        product=None,
        serial_number="0001",
        vid=vid,
        pid=pid,
    )


def test_list_serial_ports_classifies_and_marks_gateways(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        serial_ports.list_ports,
        "comports",
        lambda: [
            fake_port("/dev/ttyS0", None, None),
            fake_port("/dev/ttyUSB0", 0x10C4, 0xEA60),
            fake_port("/dev/ttyACM0", 0x303A, 0x1001),
        ],
    )
    status = connected_status("usb").model_copy(
        update={"transport": "serial", "address": "/dev/ttyACM0"}
    )
    database = Database(IN_MEMORY)
    database.open()
    service = DiscoveryService(DiscoveryConfig(), StaticStatusSource([status]), AuditLog(database))
    result = anyio.run(service.list_serial_ports)
    assert [p.device for p in result.ports] == ["/dev/ttyACM0", "/dev/ttyUSB0", "/dev/ttyS0"]
    acm, usb, builtin = result.ports
    assert acm.gateway == "usb" and acm.usb_id == "303a:1001"
    assert usb.likely_meshtastic and "CP210x" in (usb.usb_label or "")
    assert not builtin.likely_meshtastic and builtin.manufacturer is None


class PtyNode:
    """A pseudo-terminal whose far end behaves like a node on a USB serial link."""

    def __init__(self, reply: bytes | None) -> None:
        self.master, slave = os.openpty()
        self.device = os.ttyname(slave)
        self._slave = slave
        self.reply = reply
        self.received = bytearray()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        answered = False
        while not self._stop.is_set():
            try:
                data = os.read(self.master, 4096)
            except OSError:
                return
            self.received.extend(data)
            if not answered and self.reply is not None and len(self.received) >= 36:
                answered = True
                os.write(self.master, b"DEBUG | boot log line\r\n" + self.reply)

    def close(self) -> None:
        self._stop.set()
        os.close(self._slave)
        os.close(self.master)


def probe(device: str, statuses: list[Any] | None = None) -> tuple[Any, Database]:
    database = Database(IN_MEMORY)
    database.open()
    service = DiscoveryService(
        DiscoveryConfig(), StaticStatusSource(statuses or []), AuditLog(database)
    )

    async def scenario() -> Any:
        return await service.probe_serial(device, principal="desktop")

    return anyio.run(scenario), database


def test_serial_probe_identifies_node() -> None:
    node = PtyNode(node_frames())
    try:
        result, database = probe(node.device)
    finally:
        node.close()
    assert result.outcome == "identified"
    assert result.node.node_id == "!b5c6d7e8"
    assert result.node.gateway_add_arguments == {"transport": "serial", "device": node.device}
    assert database.run_sync(recent_audit)[0]["action"] == "discovery_serial_probe"


def test_serial_probe_without_node(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("mesh_node_mcp.services.discovery.SERIAL_PROBE_TIMEOUT_SECONDS", 0.5)
    node = PtyNode(None)
    try:
        result, _ = probe(node.device)
    finally:
        node.close()
    assert result.outcome == "no_response" and result.node is None


def test_serial_probe_refuses_gateway_port_and_missing_device() -> None:
    status = connected_status("usb").model_copy(
        update={"transport": "serial", "address": "/dev/ttyUSB7"}
    )
    with pytest.raises(ToolFailure) as info:
        probe("/dev/ttyUSB7", [status])
    assert info.value.code == "device_in_use"
    with pytest.raises(ToolFailure) as info:
        probe("/dev/does-not-exist")
    assert info.value.code == "device_unavailable"
