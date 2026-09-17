"""Test doubles for the meshtastic SDK interface."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

from pubsub import pub

from mesh_node_mcp.gateway.connection import GatewayEndpoint


@dataclass
class FakeMetadata:
    firmware_version: str = "2.7.15.567b8ea"


@dataclass
class FakeMyInfo:
    my_node_num: int = 0xA1B2C3D4


class FakeInterface:
    """Mimics the parts of MeshInterface the gateway layer touches."""

    def __init__(self, *, node_num: int = 0xA1B2C3D4, firmware: str = "2.7.15.567b8ea") -> None:
        self.metadata = FakeMetadata(firmware)
        self.myInfo = FakeMyInfo(node_num)
        self.isConnected = threading.Event()
        self.isConnected.set()
        self.closed = False
        self.close_thread: str | None = None

    def getMyNodeInfo(self) -> dict[str, Any]:
        return {
            "num": self.myInfo.my_node_num,
            "user": {
                "id": f"!{self.myInfo.my_node_num:08x}",
                "longName": "Test Node",
                "shortName": "TN",
                "hwModel": "SEEED_XIAO_S3",
                "role": "CLIENT_MUTE",
            },
        }

    def close(self) -> None:
        self.closed = True
        self.close_thread = threading.current_thread().name
        self.isConnected.clear()
        # The real SDK announces the loss even when the close was requested.
        pub.sendMessage("meshtastic.connection.lost", interface=self)

    def drop(self) -> None:
        """Simulate the link failing, as reported from the SDK's publishing thread."""
        self.isConnected.clear()
        thread = threading.Thread(
            target=pub.sendMessage,
            args=("meshtastic.connection.lost",),
            kwargs={"interface": self},
        )
        thread.start()
        thread.join()


@dataclass
class FakeFactory:
    """Returns queued interfaces or raises queued errors, one per connect attempt."""

    outcomes: dict[str, list[FakeInterface | Exception]] = field(default_factory=dict)
    opened: list[tuple[str, FakeInterface]] = field(default_factory=list)
    calls: dict[str, int] = field(default_factory=dict)

    def __call__(self, endpoint: GatewayEndpoint) -> FakeInterface:
        self.calls[endpoint.id] = self.calls.get(endpoint.id, 0) + 1
        queue = self.outcomes.get(endpoint.id, [])
        outcome = queue.pop(0) if queue else FakeInterface()
        if isinstance(outcome, Exception):
            raise outcome
        self.opened.append((endpoint.id, outcome))
        return outcome
