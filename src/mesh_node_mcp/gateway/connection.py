"""Opening meshtastic interfaces and reading node identity.

These functions block and must run on the gateway's worker thread.
"""

from __future__ import annotations

import socket
from typing import Any, Protocol

from meshtastic.serial_interface import SerialInterface
from meshtastic.tcp_interface import TCPInterface

from mesh_node_mcp.config import SerialGatewayConfig, TcpGatewayConfig
from mesh_node_mcp.gateway.models import NodeIdentity

TCP_CONNECT_TIMEOUT_SECONDS = 5.0

# Passed to the SDK as its default wait for replies from the node.
SDK_REPLY_TIMEOUT_SECONDS = 60

type GatewayEndpoint = TcpGatewayConfig | SerialGatewayConfig


class MeshInterfaceLike(Protocol):
    metadata: Any
    myInfo: Any
    localNode: Any
    nodes: Any

    def getMyNodeInfo(self) -> dict[str, Any] | None: ...

    def sendText(
        self, text: str, *, destinationId: int | str, wantAck: bool, channelIndex: int
    ) -> Any: ...

    def sendData(
        self,
        data: Any,
        *,
        destinationId: int | str,
        portNum: Any,
        wantResponse: bool,
        channelIndex: int,
        wantAck: bool = False,
        hopLimit: int | None = None,
        pkiEncrypted: bool = False,
        priority: Any = ...,
    ) -> Any: ...

    def close(self) -> None: ...


class InterfaceFactory(Protocol):
    def __call__(self, endpoint: GatewayEndpoint) -> MeshInterfaceLike: ...


class GatewayConnectError(Exception):
    pass


def open_interface(endpoint: GatewayEndpoint) -> MeshInterfaceLike:
    if isinstance(endpoint, TcpGatewayConfig):
        return _open_tcp(endpoint)
    return _open_serial(endpoint)


def _open_tcp(endpoint: TcpGatewayConfig) -> MeshInterfaceLike:
    try:
        return _BoundedConnectTCPInterface(
            endpoint.host, portNumber=endpoint.port, timeout=SDK_REPLY_TIMEOUT_SECONDS
        )
    except OSError as exc:
        raise GatewayConnectError(
            f"cannot reach {endpoint.host}:{endpoint.port}: {_describe(exc)}"
        ) from exc
    except Exception as exc:
        raise GatewayConnectError(
            f"connected to {endpoint.host}:{endpoint.port} but the node did not complete "
            f"the handshake: {_describe(exc)}"
        ) from exc


class _BoundedConnectTCPInterface(TCPInterface):
    """TCPInterface whose socket connect gives up after TCP_CONNECT_TIMEOUT_SECONDS.

    The SDK connects without a timeout, so an unreachable host blocks for the OS
    default of over a minute. A separate reachability probe is not an option:
    the firmware's TCP API resets a connection opened right after another one
    was closed, so the probe would break the real connection that follows it.
    """

    def myConnect(self) -> None:
        sock = socket.create_connection(
            (self.hostname, self.portNumber), timeout=TCP_CONNECT_TIMEOUT_SECONDS
        )
        # The SDK reader thread expects a blocking socket once connected.
        sock.settimeout(None)
        self.socket = sock


def _open_serial(endpoint: SerialGatewayConfig) -> MeshInterfaceLike:
    try:
        return SerialInterface(devPath=endpoint.device, timeout=SDK_REPLY_TIMEOUT_SECONDS)
    except Exception as exc:
        raise GatewayConnectError(f"cannot open {endpoint.device}: {_describe(exc)}") from exc


def read_identity(interface: MeshInterfaceLike) -> NodeIdentity:
    my_info = interface.myInfo
    if my_info is None:
        raise GatewayConnectError("node did not report its node number")
    num = int(my_info.my_node_num)

    node = interface.getMyNodeInfo() or {}
    user = node.get("user") or {}
    metadata = interface.metadata
    firmware = (metadata.firmware_version or None) if metadata is not None else None

    return NodeIdentity(
        num=num,
        id=user.get("id") or f"!{num:08x}",
        long_name=user.get("longName"),
        short_name=user.get("shortName"),
        hw_model=user.get("hwModel"),
        # Protobuf-to-dict conversion omits default enum values, and CLIENT is the default role.
        role=user.get("role", "CLIENT") if user else None,
        firmware_version=firmware,
    )


def _describe(exc: BaseException) -> str:
    text = str(exc).strip()
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
