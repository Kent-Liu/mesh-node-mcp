"""Minimal Meshtastic client handshake used to identify a node.

Opening a full SDK interface downloads the whole NodeDB, which takes many
seconds and is wasted work when only the node's identity is needed. The
handshake here speaks the stream API directly: every message is framed as
0x94 0xC3, a two-byte big-endian length and a protobuf. The client asks for
the configuration with the special id that tells the firmware to skip other
nodes' NodeDB entries, reads until it has the node number, the node's own
entry and its metadata, then says goodbye and disconnects.

The same framing is used over TCP and serial links.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from google.protobuf.message import DecodeError
from meshtastic.protobuf import config_pb2, mesh_pb2

FRAME_START1 = 0x94
FRAME_START2 = 0xC3
MAX_PAYLOAD = 512
# Config request id the firmware treats as "do not send other nodes".
NODELESS_CONFIG_ID = 69420
# A sleeping device needs a few bytes to wake its UART before the first frame,
# and a receiver stuck in a partial frame resynchronises on START2 bytes.
WAKE_BYTES = bytes([FRAME_START2] * 32)


def frame(message: mesh_pb2.ToRadio) -> bytes:
    payload = message.SerializeToString()
    return bytes([FRAME_START1, FRAME_START2, len(payload) >> 8, len(payload) & 0xFF]) + payload


def config_request() -> bytes:
    return WAKE_BYTES + frame(mesh_pb2.ToRadio(want_config_id=NODELESS_CONFIG_ID))


def disconnect_request() -> bytes:
    return frame(mesh_pb2.ToRadio(disconnect=True))


class FrameDecoder:
    """Splits a byte stream into FromRadio payloads, skipping anything else.

    Serial links also carry the node's debug log as plain text between frames.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self._buffer.extend(data)
        payloads: list[bytes] = []
        while True:
            start = self._buffer.find(bytes([FRAME_START1, FRAME_START2]))
            if start < 0:
                # Keep a trailing START1 that may begin a frame in the next chunk.
                keep = 1 if self._buffer.endswith(bytes([FRAME_START1])) else 0
                del self._buffer[: len(self._buffer) - keep]
                return payloads
            del self._buffer[:start]
            if len(self._buffer) < 4:
                return payloads
            length = (self._buffer[2] << 8) | self._buffer[3]
            if length > MAX_PAYLOAD:
                del self._buffer[:2]
                continue
            if len(self._buffer) < 4 + length:
                return payloads
            payloads.append(bytes(self._buffer[4 : 4 + length]))
            del self._buffer[: 4 + length]


@dataclass
class NodeIdentityCollector:
    """Accumulates identity fields from FromRadio messages of a config download."""

    node_num: int | None = None
    long_name: str | None = None
    short_name: str | None = None
    hw_model: str | None = None
    role: str | None = None
    firmware_version: str | None = None
    has_metadata: bool = False
    complete: bool = False
    frames: int = 0
    _users: dict[int, mesh_pb2.User] = field(default_factory=dict)

    def feed(self, payload: bytes) -> None:
        message = mesh_pb2.FromRadio()
        try:
            message.ParseFromString(payload)
        except DecodeError:
            return
        self.frames += 1
        variant = message.WhichOneof("payload_variant")
        if variant == "my_info":
            self.node_num = message.my_info.my_node_num
        elif variant == "node_info":
            self._users[message.node_info.num] = message.node_info.user
        elif variant == "metadata":
            self.has_metadata = True
            self.firmware_version = message.metadata.firmware_version or None
            if message.metadata.hw_model:
                self.hw_model = mesh_pb2.HardwareModel.Name(message.metadata.hw_model)
            self.role = config_pb2.Config.DeviceConfig.Role.Name(message.metadata.role)
        elif variant == "config_complete_id":
            self.complete = message.config_complete_id == NODELESS_CONFIG_ID
        if self.node_num is not None and self.node_num in self._users:
            user = self._users[self.node_num]
            self.long_name = user.long_name or None
            self.short_name = user.short_name or None
            if user.hw_model:
                self.hw_model = mesh_pb2.HardwareModel.Name(user.hw_model)

    @property
    def identified(self) -> bool:
        """Enough is known to name the node; the rest of the download is not needed."""
        return self.node_num is not None and self.has_metadata and self.long_name is not None

    @property
    def is_meshtastic(self) -> bool:
        return self.node_num is not None

    @property
    def node_id(self) -> str | None:
        return f"!{self.node_num:08x}" if self.node_num is not None else None
