"""Listing and probing serial ports.

Listing only reads what the operating system reports and never opens a port.
Probing opens the port, which on many ESP32 boards toggles the reset line;
the port is opened with DTR and RTS released and HUPCL cleared to avoid that,
but some USB bridges still pulse the lines, so probing happens only for a
device the agent names explicitly.
"""

from __future__ import annotations

import contextlib
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import serial
from serial.tools import list_ports

from mesh_node_mcp.discovery.handshake import (
    FrameDecoder,
    NodeIdentityCollector,
    config_request,
    disconnect_request,
)
from mesh_node_mcp.discovery.usb_ids import classify_usb

BAUD_RATE = 115200
BY_ID_DIR = Path("/dev/serial/by-id")


@dataclass(frozen=True, slots=True)
class SerialPortRecord:
    device: str
    stable_path: str | None
    description: str | None
    manufacturer: str | None
    product: str | None
    serial_number: str | None
    vid: int | None
    pid: int | None
    usb_label: str | None
    likely_meshtastic: bool


def list_serial_ports() -> list[SerialPortRecord]:
    by_id = _stable_paths()
    records = []
    for port in sorted(list_ports.comports(), key=lambda p: p.device):
        kind = classify_usb(port.vid, port.pid)
        records.append(
            SerialPortRecord(
                device=port.device,
                stable_path=by_id.get(os.path.realpath(port.device)),
                description=_text(port.description),
                manufacturer=_text(port.manufacturer),
                product=_text(port.product),
                serial_number=_text(port.serial_number),
                vid=port.vid,
                pid=port.pid,
                usb_label=kind.label if kind else None,
                likely_meshtastic=bool(kind and kind.likely_meshtastic),
            )
        )
    return records


def same_device(a: str, b: str) -> bool:
    """True when two paths name the same device, e.g. a by-id link and its target."""
    return os.path.realpath(a) == os.path.realpath(b)


def probe_serial(device: str, timeout_seconds: float) -> NodeIdentityCollector:
    """Open the port, run the identity handshake and close it. Blocks."""
    port = serial.Serial()
    port.port = device
    port.baudrate = BAUD_RATE
    port.timeout = 0.2
    port.write_timeout = 2
    port.exclusive = True
    port.dtr = False
    port.rts = False
    port.open()
    try:
        _clear_hangup_on_close(port)
        return _handshake(port, timeout_seconds)
    finally:
        with contextlib.suppress(Exception):
            port.write(disconnect_request())
            port.flush()
        port.close()


def _handshake(port: serial.Serial, timeout_seconds: float) -> NodeIdentityCollector:
    decoder = FrameDecoder()
    collector = NodeIdentityCollector()
    port.reset_input_buffer()
    port.write(config_request())
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline and not (collector.identified or collector.complete):
        data = port.read(4096)
        for payload in decoder.feed(data):
            collector.feed(payload)
    return collector


def _clear_hangup_on_close(port: serial.Serial) -> None:
    # With HUPCL set, closing the port drops DTR, which resets many ESP32 boards.
    if sys.platform == "win32":
        return
    import termios

    fd = port.fileno()
    attributes = termios.tcgetattr(fd)
    attributes[2] &= ~termios.HUPCL
    termios.tcsetattr(fd, termios.TCSANOW, attributes)


def _stable_paths() -> dict[str, str]:
    if not BY_ID_DIR.is_dir():
        return {}
    return {os.path.realpath(link): str(link) for link in sorted(BY_ID_DIR.iterdir())}


def _text(value: str | None) -> str | None:
    return None if value in (None, "", "n/a") else value
