from __future__ import annotations

from typing import Annotated

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import ToolRegistrar, ToolSpec, principal_of, reported_failures
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.discovery import (
    DiscoveryService,
    NetworkScanResult,
    SerialPortListResult,
    SerialProbeResult,
)

DISCOVERY_SERIAL_PORTS_DESCRIPTION = """\
List the serial ports visible to the service, with USB ids and whether the USB
interface is one commonly used on Meshtastic boards. Ports used by a gateway are
marked. No port is opened, so no board is reset.

Only devices passed into the container are visible. Use `stable_path`
(/dev/serial/by-id/...) rather than /dev/ttyUSB0 when adding a gateway, because
numbered names can change when devices are replugged.

Risk: read-only. Does not open any port or transmit on the mesh.
"""

DISCOVERY_SERIAL_PROBE_DESCRIPTION = """\
Open one serial port and ask whether a Meshtastic node is attached, returning
its id, names, hardware and firmware. Takes up to about 10 seconds. Ports used
by a gateway are refused.

Opening a port can restart some ESP32 boards even though the service releases
the reset lines, so probe only a port the user wants checked, usually one that
discovery_serial_ports marks likely_meshtastic.

The result only reports; call gateway_add with `gateway_add_arguments` to use the
node.

Risk: write. May restart the attached board; recorded in the audit log.
"""

DISCOVERY_NETWORK_SCAN_DESCRIPTION = """\
Scan a private IPv4 range (10.x, 172.16-31.x, 192.168.x; at most a /22 by
default) for Meshtastic nodes with the TCP API enabled, and identify each one.
Addresses already used by a gateway are skipped. A /24 usually takes a few
seconds.

A node serves one TCP client at a time: identifying a node disconnects any app
or program connected to it over Wi-Fi or Ethernet at that moment (it normally
reconnects by itself). Tell the user before scanning a network where such
clients are in use.

The result only reports; call gateway_add with `gateway_add_arguments` to use a
node. Wait a few seconds after the scan before adding one, because the firmware
resets a connection opened right after the previous one closed.

Risk: write. Briefly disconnects other TCP clients of the nodes found; recorded
in the audit log.
"""

DISCOVERY_SERIAL_PORTS = ToolSpec(
    name="discovery_serial_ports",
    title="List serial ports",
    description=DISCOVERY_SERIAL_PORTS_DESCRIPTION,
    risk=Risk.READ,
)
DISCOVERY_SERIAL_PROBE = ToolSpec(
    name="discovery_serial_probe",
    title="Identify node on serial port",
    description=DISCOVERY_SERIAL_PROBE_DESCRIPTION,
    risk=Risk.WRITE,
)
DISCOVERY_NETWORK_SCAN = ToolSpec(
    name="discovery_network_scan",
    title="Scan network for nodes",
    description=DISCOVERY_NETWORK_SCAN_DESCRIPTION,
    risk=Risk.WRITE,
)

SPECS = (DISCOVERY_SERIAL_PORTS, DISCOVERY_SERIAL_PROBE, DISCOVERY_NETWORK_SCAN)


def register(tools: ToolRegistrar, service: DiscoveryService) -> None:
    @tools.tool(DISCOVERY_SERIAL_PORTS)
    async def discovery_serial_ports() -> SerialPortListResult:
        with reported_failures():
            return await service.list_serial_ports()

    @tools.tool(DISCOVERY_SERIAL_PROBE)
    async def discovery_serial_probe(
        device: Annotated[
            str, Field(min_length=1, description="Serial device path, e.g. /dev/serial/by-id/...")
        ],
        ctx: Context,
    ) -> SerialProbeResult:
        with reported_failures():
            return await service.probe_serial(device, principal=principal_of(ctx))

    @tools.tool(DISCOVERY_NETWORK_SCAN)
    async def discovery_network_scan(
        cidr: Annotated[
            str, Field(description="IPv4 range in CIDR form, e.g. 192.168.1.0/24, or one address")
        ],
        ctx: Context,
        port: Annotated[int, Field(ge=1, le=65535, description="TCP API port")] = 4403,
    ) -> NetworkScanResult:
        with reported_failures():
            return await service.scan_network(cidr, port=port, principal=principal_of(ctx))
