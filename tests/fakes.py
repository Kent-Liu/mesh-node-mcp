"""Test doubles for the meshtastic SDK interface.

Node names and keys are fictional; shapes follow what the SDK produces for a
real node (camelCase NodeDB dicts, protobuf config objects).
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from meshtastic.protobuf import channel_pb2, config_pb2, localonly_pb2, mesh_pb2
from pubsub import pub

from mesh_node_mcp.gateway.connection import GatewayEndpoint
from mesh_node_mcp.gateway.manager import GatewayNotFoundError
from mesh_node_mcp.gateway.models import GatewayStatus
from mesh_node_mcp.services.channels import ChannelService
from mesh_node_mcp.services.gateways import GatewayService
from mesh_node_mcp.services.node_config import NodeConfigService
from mesh_node_mcp.services.nodes import NodeService
from mesh_node_mcp.services.registry import Services

GATEWAY_NUM = 0xA1B2C3D4
NOW_EPOCH = 1_789_600_000  # 2026-09-16T23:06:40Z

PRIVATE_KEY = bytes(range(32))
WIFI_PSK = "wifi-secret-123"
MQTT_PASSWORD = "mqtt-secret-456"
TEAM_PSK = bytes(range(100, 132))


def build_local_config() -> localonly_pb2.LocalConfig:
    cfg = localonly_pb2.LocalConfig()
    cfg.device.role = config_pb2.Config.DeviceConfig.Role.CLIENT_MUTE
    cfg.lora.region = config_pb2.Config.LoRaConfig.RegionCode.TW
    cfg.lora.use_preset = True
    cfg.lora.modem_preset = config_pb2.Config.LoRaConfig.ModemPreset.MEDIUM_FAST
    cfg.lora.hop_limit = 5
    cfg.lora.tx_enabled = True
    cfg.lora.tx_power = 14
    cfg.lora.channel_num = 1
    cfg.position.fixed_position = True
    cfg.network.wifi_enabled = True
    cfg.network.wifi_ssid = "home-ap"
    cfg.network.wifi_psk = WIFI_PSK
    cfg.security.private_key = PRIVATE_KEY
    cfg.security.public_key = bytes(range(32, 64))
    return cfg


def build_module_config() -> localonly_pb2.LocalModuleConfig:
    cfg = localonly_pb2.LocalModuleConfig()
    cfg.mqtt.address = "mqtt.example.org"
    cfg.mqtt.username = "meshdev"
    cfg.mqtt.password = MQTT_PASSWORD
    cfg.telemetry.device_update_interval = 1800
    return cfg


def build_channels() -> list[channel_pb2.Channel]:
    primary = channel_pb2.Channel(index=0, role=channel_pb2.Channel.Role.PRIMARY)
    primary.settings.psk = b"\x01"
    primary.settings.module_settings.position_precision = 13
    team = channel_pb2.Channel(index=1, role=channel_pb2.Channel.Role.SECONDARY)
    team.settings.name = "Team"
    team.settings.psk = TEAM_PSK
    team.settings.uplink_enabled = True
    team.settings.module_settings.is_muted = True
    unused = channel_pb2.Channel(index=2, role=channel_pb2.Channel.Role.DISABLED)
    return [primary, team, unused]


def build_nodes(gateway_num: int) -> dict[str, dict[str, Any]]:
    gateway_id = f"!{gateway_num:08x}"
    return {
        gateway_id: {
            "num": gateway_num,
            "user": {
                "id": gateway_id,
                "longName": "Test Node",
                "shortName": "TN",
                "hwModel": "SEEED_XIAO_S3",
                "role": "CLIENT_MUTE",
            },
            "position": {
                "latitude": 25.03,
                "longitude": 121.56,
                "altitude": 12,
                "time": NOW_EPOCH - 60,
                "locationSource": "LOC_MANUAL",
            },
            "deviceMetrics": {
                "batteryLevel": 101,
                "voltage": 5.1,
                "channelUtilization": 0.6,
                "airUtilTx": 0.01,
                "uptimeSeconds": 3600,
            },
            "lastHeard": NOW_EPOCH,
        },
        "!0000a001": {
            "num": 0xA001,
            "user": {"id": "!0000a001", "longName": "Ridge Relay", "shortName": "RR1"},
            "snr": 6.25,
            "hopsAway": 0,
            "lastHeard": NOW_EPOCH - 300,
            "isFavorite": True,
            "deviceMetrics": {"batteryLevel": 87, "voltage": 4.05},
            "environmentMetrics": {"temperature": 21.5, "relativeHumidity": 64.0},
        },
        "!0000a002": {
            "num": 0xA002,
            "user": {
                "id": "!0000a002",
                "longName": "Valley Base",
                "shortName": "VB",
                "role": "ROUTER",
            },
            "snr": -8.5,
            "hopsAway": 2,
            "lastHeard": NOW_EPOCH - 7200,
        },
        "!0000a003": {
            "num": 0xA003,
            "user": {"id": "!0000a003", "longName": "Valley Base", "shortName": "VB2"},
            "lastHeard": NOW_EPOCH - 90000,
        },
    }


class FakeLocalNode:
    def __init__(self) -> None:
        self.localConfig = build_local_config()
        self.moduleConfig = build_module_config()
        self.channels = build_channels()


class FakeInterface:
    """Mimics the parts of MeshInterface the service touches."""

    def __init__(self, *, node_num: int = GATEWAY_NUM, firmware: str = "2.7.15.567b8ea") -> None:
        self.metadata = mesh_pb2.DeviceMetadata(
            firmware_version=firmware, hasWifi=True, hasBluetooth=True, hasPKC=True
        )
        self.myInfo = mesh_pb2.MyNodeInfo(my_node_num=node_num, reboot_count=42)
        self.localNode = FakeLocalNode()
        self.nodes = build_nodes(node_num)
        self.isConnected = threading.Event()
        self.isConnected.set()
        self.closed = False
        self.close_thread: str | None = None

    def getMyNodeInfo(self) -> dict[str, Any] | None:
        return self.nodes.get(f"!{self.myInfo.my_node_num:08x}")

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


class DirectCaller:
    """Runs service functions directly against fake interfaces, without threads."""

    def __init__(self, interfaces: dict[str, Any], error: Exception | None = None) -> None:
        self.interfaces = interfaces
        self.error = error

    async def call[T](
        self, gateway_id: str, fn: Callable[[Any], T], *, timeout_seconds: float
    ) -> T:
        if self.error is not None:
            raise self.error
        if gateway_id not in self.interfaces:
            raise GatewayNotFoundError(gateway_id)
        return fn(self.interfaces[gateway_id])


class StaticStatusSource:
    def __init__(self, statuses: list[GatewayStatus] | None = None) -> None:
        self.statuses = statuses or []

    def list_status(self) -> list[GatewayStatus]:
        return self.statuses


def make_services(
    caller: DirectCaller | None = None, statuses: list[GatewayStatus] | None = None
) -> Services:
    caller = caller or DirectCaller({})
    return Services(
        gateways=GatewayService(StaticStatusSource(statuses)),
        nodes=NodeService(caller),
        channels=ChannelService(caller),
        node_config=NodeConfigService(caller),
    )
