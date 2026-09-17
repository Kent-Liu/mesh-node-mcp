"""USB ids of serial interfaces found on Meshtastic boards.

The USB-to-UART bridges are generic parts used by many other devices, so a
match only means the port is worth probing; discovery_serial_probe confirms.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class UsbKind:
    label: str
    likely_meshtastic: bool


# (vendor id, product id or None for any product of the vendor)
KNOWN_USB_IDS: dict[tuple[int, int | None], UsbKind] = {
    (0x10C4, 0xEA60): UsbKind("Silicon Labs CP210x USB-UART (Heltec, LilyGO and others)", True),
    (0x1A86, 0x7523): UsbKind("WCH CH340 USB-UART", True),
    (0x1A86, 0x55D4): UsbKind("WCH CH9102 USB-UART (LilyGO T-Beam and others)", True),
    (0x1A86, 0x55D3): UsbKind("WCH CH343 USB-UART", True),
    (0x303A, None): UsbKind("Espressif ESP32-S3/C3 native USB", True),
    (0x239A, None): UsbKind("Adafruit nRF52 USB (RAK4631 and others)", True),
    (0x2886, None): UsbKind("Seeed Studio USB (XIAO nRF52840, SenseCAP and others)", True),
    (0x2E8A, None): UsbKind("Raspberry Pi RP2040 USB", True),
    (0x0403, 0x6001): UsbKind("FTDI FT232 USB-UART", False),
    (0x1366, None): UsbKind("SEGGER J-Link debug probe", False),
}


def classify_usb(vid: int | None, pid: int | None) -> UsbKind | None:
    if vid is None:
        return None
    return KNOWN_USB_IDS.get((vid, pid)) or KNOWN_USB_IDS.get((vid, None))
