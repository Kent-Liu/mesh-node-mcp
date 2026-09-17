"""Firmware version handling.

Nodes older than MIN_SUPPORTED_FIRMWARE are still connected so operators can
see what is on the mesh, but every write operation is refused for them.
"""

from __future__ import annotations

import re

type FirmwareVersion = tuple[int, int, int]

MIN_SUPPORTED_FIRMWARE: FirmwareVersion = (2, 7, 15)

# Devices report versions such as "2.7.15.567b8ea"; only the numeric prefix matters.
_VERSION_PATTERN = re.compile(r"^\s*v?(\d+)\.(\d+)\.(\d+)")


def parse_firmware_version(value: str | None) -> FirmwareVersion | None:
    if not value:
        return None
    match = _VERSION_PATTERN.match(value)
    if match is None:
        return None
    major, minor, patch = (int(part) for part in match.groups())
    return major, minor, patch


def is_supported(version: FirmwareVersion | None) -> bool:
    return version is not None and version >= MIN_SUPPORTED_FIRMWARE


def format_version(version: FirmwareVersion) -> str:
    return ".".join(str(part) for part in version)
