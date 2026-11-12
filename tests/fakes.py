"""Test doubles for the meshtastic SDK interface.

Node names and keys are fictional; shapes follow what the SDK produces for a
real node (camelCase NodeDB dicts, protobuf config objects).
"""

from __future__ import annotations

import base64
import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from google.protobuf import json_format
from meshtastic.protobuf import (
    admin_pb2,
    channel_pb2,
    config_pb2,
    connection_status_pb2,
    localonly_pb2,
    mesh_pb2,
    module_config_pb2,
    portnums_pb2,
)
from pubsub import pub

from mesh_node_mcp.config import (
    DEFAULT_WATCH_RETENTION_DAYS,
    DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS,
    AppConfig,
    DiscoveryConfig,
    RateLimitConfig,
)
from mesh_node_mcp.gateway.connection import GatewayEndpoint
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.manager import GatewayManager, GatewayNotFoundError
from mesh_node_mcp.gateway.models import ConnectionState, GatewayStatus
from mesh_node_mcp.safety.confirmation import ConfirmationStore
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.admin import TOPIC_ADMIN, AdminSender
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.backups import BackupService
from mesh_node_mcp.services.channel_admin import ChannelAdminService
from mesh_node_mcp.services.channels import ChannelService
from mesh_node_mcp.services.chat import ChatService
from mesh_node_mcp.services.device_actions import DeviceActionService
from mesh_node_mcp.services.diagnostics import DiagnosticsService
from mesh_node_mcp.services.discovery import DiscoveryService
from mesh_node_mcp.services.gateway_admin import GatewayAdminService
from mesh_node_mcp.services.gateways import GatewayService
from mesh_node_mcp.services.messages import MessageService
from mesh_node_mcp.services.node_config import NodeConfigService
from mesh_node_mcp.services.node_settings import NodeSettingsService
from mesh_node_mcp.services.nodes import NodeService
from mesh_node_mcp.services.operations import OperationRunner
from mesh_node_mcp.services.probes import ProbeJobService
from mesh_node_mcp.services.registry import Services
from mesh_node_mcp.services.remote import RemoteService
from mesh_node_mcp.services.remote_admin import RemoteAdminSender
from mesh_node_mcp.services.remote_config import RemoteConfigService
from mesh_node_mcp.services.responses import TOPIC_ROUTING, ResponseTracker
from mesh_node_mcp.services.security_keys import SecurityKeyService, derive_public_key
from mesh_node_mcp.services.watch import WatchService, WatchSet
from mesh_node_mcp.services.webhook_transport import PostOutcome, WebhookSender, WebhookTarget
from mesh_node_mcp.services.webhooks import WebhookService
from mesh_node_mcp.storage.database import IN_MEMORY, Database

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
    # The SDK always holds all eight slots, unused ones disabled.
    unused = [
        channel_pb2.Channel(index=i, role=channel_pb2.Channel.Role.DISABLED) for i in range(2, 8)
    ]
    return [primary, team, *unused]


def build_connection_status() -> connection_status_pb2.DeviceConnectionStatus:
    """An ESP32 node on Wi-Fi with Bluetooth and serial, as AdminModule reports it."""
    status = connection_status_pb2.DeviceConnectionStatus()
    status.wifi.status.ip_address = 0x1E01A8C0  # 192.168.1.30, first octet lowest
    status.wifi.status.is_connected = True
    status.wifi.status.is_mqtt_connected = True
    status.wifi.ssid = "field-net"
    status.wifi.rssi = -61
    status.bluetooth.pin = 123456
    status.serial.baud = 115200
    return status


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


class FakeFirmware:
    """Node-side state and admin handling, following AdminModule in firmware 2.7.15.

    The SDK's copy (FakeInterface.localNode) and this state are separate, as on
    a real link: writes change the node, and the SDK copy only follows when the
    service updates it or reconnects.
    """

    GENERATED_PRIVATE_KEY = bytes(range(200, 232))

    def __init__(self, iface: FakeInterface) -> None:
        self._iface = iface
        local = iface.localNode
        self.config = localonly_pb2.LocalConfig()
        self.config.CopyFrom(local.localConfig)
        self.module_config = localonly_pb2.LocalModuleConfig()
        self.module_config.CopyFrom(local.moduleConfig)
        self.channels = [_copy_channel(c) for c in local.channels]
        user = (iface.getMyNodeInfo() or {}).get("user") or {}
        self.owner = mesh_pb2.User(
            id=user.get("id", ""),
            long_name=user.get("longName", ""),
            short_name=user.get("shortName", ""),
            is_licensed=bool(user.get("isLicensed", False)),
        )
        self.canned_messages: str | None = "On my way|Arrived"
        self.ringtone: str | None = "24:d=32,o=5,b=565:f6"
        self.fixed_position: mesh_pb2.Position | None = None
        # Module config types this firmware knows; newer ones get an empty answer.
        self.module_types = set(admin_pb2.AdminMessage.ModuleConfigType.values())
        self.connection_status = build_connection_status()
        self.clock_set_to: int | None = None

    def handle(self, message: admin_pb2.AdminMessage) -> admin_pb2.AdminMessage | None:
        variant = message.WhichOneof("payload_variant")
        response = admin_pb2.AdminMessage()
        if variant == "set_config":
            self._set_config(message.set_config)
        elif variant == "set_module_config":
            section = message.set_module_config.WhichOneof("payload_variant")
            if section is not None:
                getattr(self.module_config, section).CopyFrom(
                    getattr(message.set_module_config, section)
                )
        elif variant == "set_channel":
            self.channels[message.set_channel.index] = _copy_channel(message.set_channel)
        elif variant == "set_owner":
            self.owner.long_name = message.set_owner.long_name
            self.owner.short_name = message.set_owner.short_name
            self.owner.is_licensed = message.set_owner.is_licensed
            if message.set_owner.HasField("is_unmessagable"):
                self.owner.is_unmessagable = message.set_owner.is_unmessagable
        elif variant == "set_canned_message_module_messages":
            self.canned_messages = message.set_canned_message_module_messages
        elif variant == "set_ringtone_message":
            self.ringtone = message.set_ringtone_message
        elif variant == "set_fixed_position":
            self.fixed_position = message.set_fixed_position
            self.config.position.fixed_position = True
        elif variant == "remove_fixed_position":
            self.fixed_position = None
            self.config.position.fixed_position = False
        elif variant == "set_time_only":
            self.clock_set_to = message.set_time_only
        elif variant == "get_device_connection_status_request":
            response.get_device_connection_status_response.CopyFrom(self.connection_status)
            return response
        elif variant == "get_config_request":
            name = admin_pb2.AdminMessage.ConfigType.Name(message.get_config_request)
            section = name.removesuffix("_CONFIG").lower()
            getattr(response.get_config_response, section).CopyFrom(getattr(self.config, section))
            return response
        elif variant == "get_module_config_request":
            module_type = message.get_module_config_request
            response.get_module_config_response.SetInParent()
            if module_type in self.module_types:
                section = _MODULE_SECTIONS[module_type]
                getattr(response.get_module_config_response, section).CopyFrom(
                    getattr(self.module_config, section)
                )
            return response
        elif variant == "get_channel_request":
            response.get_channel_response.CopyFrom(self.channels[message.get_channel_request - 1])
            return response
        elif variant == "get_owner_request":
            response.get_owner_response.CopyFrom(self.owner)
            return response
        elif variant == "get_canned_message_module_messages_request":
            if self.canned_messages is None:
                return None
            response.get_canned_message_module_messages_response = self.canned_messages
            return response
        elif variant == "get_ringtone_request":
            if self.ringtone is None:
                return None
            response.get_ringtone_response = self.ringtone
            return response
        return None

    def _set_config(self, config: config_pb2.Config) -> None:
        section = config.WhichOneof("payload_variant")
        if section is None:
            return
        getattr(self.config, section).CopyFrom(getattr(config, section))
        if section == "security":
            self._apply_key_rules()

    def _apply_key_rules(self) -> None:
        security = self.config.security
        unset = config_pb2.Config.LoRaConfig.RegionCode.UNSET
        if self.owner.is_licensed or self.config.lora.region == unset:
            return
        if len(security.private_key) != 32:
            security.private_key = self.GENERATED_PRIVATE_KEY
        security.public_key = derive_public_key(security.private_key)


_MODULE_SECTIONS = {
    number: field.name
    for number, field in enumerate(
        module_config_pb2.ModuleConfig.DESCRIPTOR.oneofs_by_name["payload_variant"].fields
    )
}


def _copy_channel(channel: channel_pb2.Channel) -> channel_pb2.Channel:
    copy = channel_pb2.Channel()
    copy.CopyFrom(channel)
    return copy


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
        self.nodesByNum = {int(node["num"]): node for node in self.nodes.values()}
        self.isConnected = threading.Event()
        self.isConnected.set()
        self.closed = False
        self.close_thread: str | None = None
        self.sent: list[dict[str, Any]] = []
        self.next_packet_id = 0x1000
        self.on_send: Callable[[int, dict[str, Any]], None] | None = None
        self.firmware = FakeFirmware(self)
        # Nodes reachable over the mesh, by node number, for remote admin.
        self.remotes: dict[int, FakeRemoteNode] = {}

    def sendText(
        self, text: str, *, destinationId: int | str, wantAck: bool, channelIndex: int
    ) -> mesh_pb2.MeshPacket:
        packet_id = self.next_packet_id
        self.next_packet_id += 1
        call = {
            "text": text,
            "destinationId": destinationId,
            "wantAck": wantAck,
            "channelIndex": channelIndex,
        }
        self.sent.append(call)
        if self.on_send is not None:
            self.on_send(packet_id, call)
        return mesh_pb2.MeshPacket(id=packet_id)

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
        priority: Any = None,
    ) -> mesh_pb2.MeshPacket:
        packet_id = self.next_packet_id
        self.next_packet_id += 1
        call = {
            "data": data,
            "destinationId": destinationId,
            "portNum": portNum,
            "wantResponse": wantResponse,
            "wantAck": wantAck,
            "channelIndex": channelIndex,
            "hopLimit": hopLimit,
            "pkiEncrypted": pkiEncrypted,
            "priority": priority,
        }
        self.sent.append(call)
        if self.on_send is not None:
            self.on_send(packet_id, call)
        return mesh_pb2.MeshPacket(id=packet_id)

    @property
    def admin_messages(self) -> list[admin_pb2.AdminMessage]:
        return [
            call["data"]
            for call in self.sent
            if call.get("portNum") == portnums_pb2.PortNum.ADMIN_APP
        ]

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

    def get_status(self, gateway_id: str) -> GatewayStatus:
        for status in self.statuses:
            if status.id == gateway_id:
                return status
        raise GatewayNotFoundError(gateway_id)


def connected_status(
    gateway_id: str, *, read_only_reasons: list[Any] | None = None
) -> GatewayStatus:
    reasons = read_only_reasons or []
    return GatewayStatus(
        id=gateway_id,
        transport="tcp",
        address="192.0.2.10:4403",
        source="config",
        state=ConnectionState.CONNECTED,
        restart="unless-stopped",
        read_only=bool(reasons),
        read_only_reasons=reasons,
    )


@dataclass
class MessageFixture:
    service: MessageService
    database: Database
    acks: ResponseTracker
    limiter: MeshRateLimiter
    diagnostics: DiagnosticsService
    runner: OperationRunner
    admin: AdminSender


def make_message_service(
    caller: DirectCaller,
    statuses: list[GatewayStatus],
    *,
    rate_limit: RateLimitConfig | None = None,
    database: Database | None = None,
    late_ack_seconds: float = 300.0,
) -> MessageFixture:
    if database is None:
        database = Database(IN_MEMORY)
        database.open()
    acks = ResponseTracker()
    limiter = MeshRateLimiter(rate_limit or RateLimitConfig(burst=100, per_minute=100))
    audit = AuditLog(database)
    source = StaticStatusSource(statuses)
    service = MessageService(
        caller, source, database, acks, limiter, audit, late_ack_seconds=late_ack_seconds
    )
    diagnostics = DiagnosticsService(caller, source, acks, limiter, audit, database=database)
    runner = OperationRunner(source, ConfirmationStore(120), audit)
    admin = AdminSender(caller, acks)
    return MessageFixture(service, database, acks, limiter, diagnostics, runner, admin)


def answer_admin(
    iface: FakeInterface,
    tracker: ResponseTracker,
    *,
    gateway_id: str = "gw",
    error: str | None = None,
    silent: bool = False,
) -> None:
    """Make the fake node answer admin messages the way the firmware does."""

    def on_send(packet_id: int, call: dict[str, Any]) -> None:
        if call.get("portNum") == portnums_pb2.PortNum.NODEINFO_APP:
            _answer_nodeinfo(iface, tracker, gateway_id, packet_id, call)
            return
        if call.get("portNum") != portnums_pb2.PortNum.ADMIN_APP or silent:
            return
        if call["destinationId"] != iface.myInfo.my_node_num:
            _deliver_remote(iface, tracker, gateway_id, packet_id, call)
            return
        packet = {
            "from": iface.myInfo.my_node_num,
            "decoded": {"requestId": packet_id, "routing": {"errorReason": error or "NONE"}},
        }
        tracker.on_event(MeshEvent(gateway_id, TOPIC_ROUTING, {"packet": packet}))
        if error is not None:
            return
        response = iface.firmware.handle(call["data"])
        if response is not None:
            # Shaped like the SDK's decoded admin packet, bytes as base64.
            answer = {
                "from": iface.myInfo.my_node_num,
                "decoded": {
                    "requestId": packet_id,
                    "admin": {**json_format.MessageToDict(response), "raw": response},
                },
            }
            tracker.on_event(MeshEvent(gateway_id, TOPIC_ADMIN, {"packet": answer}))

    iface.on_send = on_send


def _answer_nodeinfo(
    iface: FakeInterface,
    tracker: ResponseTracker,
    gateway_id: str,
    packet_id: int,
    call: dict[str, Any],
) -> None:
    remote = iface.remotes.get(int(call["destinationId"]))
    if remote is None or not remote.reachable or remote.silent:
        return
    user = json_format.MessageToDict(remote.owner)
    # The SDK copies every NodeInfo into its NodeDB before publishing it.
    entry = iface.nodesByNum.setdefault(remote.num, {"num": remote.num})
    entry["user"] = dict(user)
    iface.nodes[user["id"]] = entry
    packet = {"from": remote.num, "decoded": {"requestId": packet_id, "user": user}}
    tracker.on_event(MeshEvent(gateway_id, "meshtastic.receive.user", {"packet": packet}))


class ManualClock:
    """A monotonic clock the test moves forward by hand."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


REMOTE_PUBLIC_KEY = bytes(range(64, 96))
# The key pair a remote node makes when told to generate a new one.
REGENERATED_PUBLIC_KEY = bytes(range(96, 128))


class FakeRemoteNode:
    """A node reached over the mesh, answering admin messages like AdminModule in
    firmware 2.7.15 to 2.7.26: admin key check first, then the session passkey for
    anything but get requests. A command it carries out gets no reply at all
    unless `acknowledges_commands` is set. `clock` stands for the node's uptime
    in seconds.
    """

    def __init__(
        self,
        num: int,
        clock: Callable[[], float],
        *,
        admin_keys: list[bytes] | None = None,
        firmware: str = "2.7.15.567b8ea",
        role: int = config_pb2.Config.DeviceConfig.Role.CLIENT,
        nodedb: set[int] | None = None,
    ) -> None:
        self.num = num
        self.clock = clock
        self.admin_keys = list(admin_keys or [])
        self.metadata = mesh_pb2.DeviceMetadata(
            firmware_version=firmware,
            role=role,  # type: ignore[arg-type]
            hw_model=mesh_pb2.HardwareModel.HELTEC_V3,
            hasPKC=True,
        )
        self.config = build_local_config()
        self.config.security.public_key = REMOTE_PUBLIC_KEY
        self.config.security.admin_key.extend(self.admin_keys)
        self.module_config = build_module_config()
        self.owner = mesh_pb2.User(
            id=f"!{num:08x}",
            long_name="Hill Site",
            short_name="Hill",
            hw_model=mesh_pb2.HardwareModel.HELTEC_V3,
            public_key=REMOTE_PUBLIC_KEY,
        )
        self.channels = build_channels()
        self.nodedb = set(nodedb or ())
        self.favorites: set[int] = set()
        self.ignored: set[int] = set()
        self.fixed_position: mesh_pb2.Position | None = None
        self.reboots: list[int] = []
        # True: settings commands pass the checks but change nothing, as when the
        # firmware rejects a value without telling anyone.
        self.drops_settings = False
        self.contacts: dict[int, admin_pb2.SharedContact] = {}
        self.clock_set_to: int | None = None
        # True: nothing comes back from the node, as when its refusal is sent on a
        # primary channel the gateway does not share.
        self.silent = False
        # Admin messages whose answer is lost on the way back, counted down.
        self.lost_answers = 0
        # "missing": the node has no public key for the gateway; "outdated": it
        # kept an older one. Either way it cannot decrypt the request and refuses
        # it from ReliableRouter::sniffReceived (PKI_UNKNOWN_PUBKEY or NO_CHANNEL).
        self.gateway_key: Literal["known", "missing", "outdated"] = "known"
        # False: no node acknowledges the packet and the gateway gives up.
        self.reachable = True
        # True: a neighbour of the gateway, so no relay gives an implicit ACK and
        # the gateway reports MAX_RETRANSMIT for packets the node does not answer.
        self.direct = False
        # True: commands get the NONE reply AdminModule means to send.
        self.acknowledges_commands = False
        # True: answers wait in `held` until release(), as on a slow multi-hop path.
        self.hold = False
        self.held: list[Callable[[], None]] = []
        self.received: list[admin_pb2.AdminMessage] = []
        self._passkey = b""
        self._session_time: float | None = None
        self._passkeys_made = 0

    def release(self) -> None:
        held, self.held = self.held, []
        for deliver in held:
            deliver()

    def drop_session(self) -> None:
        """Forget the passkey, as after a restart."""
        self._session_time = None

    def handle(
        self, message: admin_pb2.AdminMessage, sender_key: bytes, sender_num: int
    ) -> tuple[str, admin_pb2.AdminMessage | None]:
        """Return the routing reason and, for get requests, the admin answer."""
        copy = admin_pb2.AdminMessage()
        copy.CopyFrom(message)
        self.received.append(copy)
        if sender_key not in self.admin_keys:
            return "ADMIN_PUBLIC_KEY_UNAUTHORIZED", None
        if self.metadata.role != config_pb2.Config.DeviceConfig.Role.CLIENT_BASE:
            self.favorites.add(sender_num)
        variant = message.WhichOneof("payload_variant") or ""
        if not variant.startswith("get_") and not self._check_passkey(message.session_passkey):
            return "ADMIN_BAD_SESSION_KEY", None
        response = admin_pb2.AdminMessage()
        if variant == "get_device_metadata_request":
            response.get_device_metadata_response.CopyFrom(self.metadata)
        elif variant == "get_config_request":
            name = admin_pb2.AdminMessage.ConfigType.Name(message.get_config_request)
            section = name.removesuffix("_CONFIG").lower()
            getattr(response.get_config_response, section).CopyFrom(getattr(self.config, section))
        elif variant == "get_module_config_request":
            section = _MODULE_SECTIONS[message.get_module_config_request]
            getattr(response.get_module_config_response, section).CopyFrom(
                getattr(self.module_config, section)
            )
        elif variant == "get_device_connection_status_request":
            response.get_device_connection_status_response.CopyFrom(build_connection_status())
        elif variant == "get_owner_request":
            response.get_owner_response.CopyFrom(self.owner)
        elif variant == "get_channel_request":
            response.get_channel_response.CopyFrom(self.channels[message.get_channel_request - 1])
        elif variant == "set_time_only":
            self.clock_set_to = message.set_time_only
            return "NONE", None
        elif variant in _SETTINGS_COMMANDS:
            if not self.drops_settings:
                self._apply_setting(message, variant)
            return "NONE", None
        elif variant == "set_favorite_node":
            if message.set_favorite_node in self.nodedb:
                self.favorites.add(message.set_favorite_node)
            return "NONE", None
        elif variant == "remove_favorite_node":
            self.favorites.discard(message.remove_favorite_node)
            return "NONE", None
        elif variant == "remove_by_nodenum":
            self.nodedb.discard(message.remove_by_nodenum)
            self.favorites.discard(message.remove_by_nodenum)
            return "NONE", None
        elif variant == "add_contact":
            contact = message.add_contact
            self.nodedb.add(contact.node_num)
            self.contacts[contact.node_num] = contact
            if contact.should_ignore:
                self.favorites.discard(contact.node_num)
            elif self.metadata.role != config_pb2.Config.DeviceConfig.Role.CLIENT_BASE:
                self.favorites.add(contact.node_num)
            return "NONE", None
        else:
            return "NONE", None
        self._set_passkey(response)
        return "NONE", response

    def _apply_setting(self, message: admin_pb2.AdminMessage, variant: str) -> None:
        if variant == "set_config":
            section = message.set_config.WhichOneof("payload_variant") or ""
            getattr(self.config, section).CopyFrom(getattr(message.set_config, section))
            security = self.config.security
            if section == "security":
                self.admin_keys = [bytes(key) for key in security.admin_key]
                # AdminModule makes a new pair when the private key is not 32 bytes.
                if len(security.private_key) != 32:
                    security.private_key = bytes(range(128, 160))
                    security.public_key = REGENERATED_PUBLIC_KEY
                    self.owner.public_key = REGENERATED_PUBLIC_KEY
        elif variant == "set_module_config":
            section = message.set_module_config.WhichOneof("payload_variant") or ""
            getattr(self.module_config, section).CopyFrom(
                getattr(message.set_module_config, section)
            )
        elif variant == "set_owner":
            owner = message.set_owner
            if owner.long_name:
                self.owner.long_name = owner.long_name
            if owner.short_name:
                self.owner.short_name = owner.short_name
            self.owner.is_licensed = owner.is_licensed
            if owner.HasField("is_unmessagable"):
                self.owner.is_unmessagable = owner.is_unmessagable
            self.drop_session()
        elif variant == "set_fixed_position":
            self.fixed_position = message.set_fixed_position
            self.config.position.fixed_position = True
        elif variant == "remove_fixed_position":
            self.fixed_position = None
            self.config.position.fixed_position = False
        elif variant == "set_ignored_node":
            if message.set_ignored_node in self.nodedb:
                self.ignored.add(message.set_ignored_node)
        elif variant == "remove_ignored_node":
            self.ignored.discard(message.remove_ignored_node)
        elif variant == "set_channel":
            self.channels[message.set_channel.index].CopyFrom(message.set_channel)
        elif variant == "reboot_seconds":
            self.reboots.append(message.reboot_seconds)
            self.drop_session()

    def _set_passkey(self, response: admin_pb2.AdminMessage) -> None:
        now = self.clock()
        if self._session_time is None or now > self._session_time + 150:
            self._passkeys_made += 1
            self._passkey = bytes([self._passkeys_made] * 8)
            self._session_time = now
        response.session_passkey = self._passkey

    def _check_passkey(self, passkey: bytes) -> bool:
        return (
            self._session_time is not None
            and self._session_time + 300 > self.clock()
            and passkey == self._passkey
        )


_SETTINGS_COMMANDS = frozenset(
    {
        "set_config",
        "set_module_config",
        "set_owner",
        "set_fixed_position",
        "remove_fixed_position",
        "set_ignored_node",
        "remove_ignored_node",
        "set_channel",
        "reboot_seconds",
    }
)


def add_remote(iface: FakeInterface, remote: FakeRemoteNode, *, name: str) -> None:
    """Put a remote node into the gateway's NodeDB, with its public key, and onto the mesh."""
    node_id = f"!{remote.num:08x}"
    entry = {
        "num": remote.num,
        "user": {
            "id": node_id,
            "longName": name,
            "shortName": name[:4],
            "publicKey": base64.b64encode(REMOTE_PUBLIC_KEY).decode(),
        },
        "lastHeard": NOW_EPOCH - 120,
        "hopsAway": 2,
    }
    iface.nodes[node_id] = entry
    iface.nodesByNum[remote.num] = entry
    iface.remotes[remote.num] = remote


def _deliver_remote(
    iface: FakeInterface,
    tracker: ResponseTracker,
    gateway_id: str,
    packet_id: int,
    call: dict[str, Any],
) -> None:
    own_num = int(iface.myInfo.my_node_num)
    destination = int(call["destinationId"])

    def routing(from_num: int, reason: str) -> None:
        packet = {
            "from": from_num,
            "decoded": {"requestId": packet_id, "routing": {"errorReason": reason}},
        }
        tracker.on_event(MeshEvent(gateway_id, TOPIC_ROUTING, {"packet": packet}))

    # Router::perhapsEncode: PKI needs the destination's public key in the NodeDB.
    user = (iface.nodesByNum.get(destination) or {}).get("user") or {}
    if call.get("pkiEncrypted") and not user.get("publicKey"):
        routing(own_num, "PKI_FAILED")
        return
    remote = iface.remotes.get(destination)
    if remote is None or not remote.reachable:
        routing(own_num, "MAX_RETRANSMIT")
        return
    if not remote.direct:
        # A neighbour was heard relaying it: an implicit ACK from the gateway itself.
        routing(own_num, "NONE")
    if remote.silent:
        if remote.direct:
            routing(own_num, "MAX_RETRANSMIT")
        return
    if remote.gateway_key != "known":
        routing(
            remote.num, "PKI_UNKNOWN_PUBKEY" if remote.gateway_key == "missing" else "NO_CHANNEL"
        )
        return
    sender_key = bytes(iface.localNode.localConfig.security.public_key)
    if remote.lost_answers:
        remote.lost_answers -= 1
        remote.handle(call["data"], sender_key, own_num)
        return

    def deliver() -> None:
        reason, response = remote.handle(call["data"], sender_key, own_num)
        if response is None:
            if reason != "NONE" or remote.acknowledges_commands:
                routing(remote.num, reason)
            elif remote.direct:
                routing(own_num, "MAX_RETRANSMIT")
            return
        answer = {
            "from": remote.num,
            "decoded": {
                "requestId": packet_id,
                "admin": {**json_format.MessageToDict(response), "raw": response},
            },
        }
        tracker.on_event(MeshEvent(gateway_id, TOPIC_ADMIN, {"packet": answer}))

    if remote.hold:
        remote.held.append(deliver)
    else:
        deliver()


@dataclass
class PostedRequest:
    url: str
    secret: str
    event: str
    delivery_id: str
    body: dict[str, Any]
    authorization: str | None = None


class FakeWebhookSender(WebhookSender):
    """Records notifications instead of posting them.

    `respond` decides the outcome of each request when set; otherwise `outcomes`
    are used in order, and once they run out every request succeeds with 204.
    """

    def __init__(self, outcomes: list[PostOutcome] | None = None) -> None:
        super().__init__()
        self.outcomes = list(outcomes or [])
        self.respond: Callable[[PostedRequest], PostOutcome] | None = None
        self.posted: list[PostedRequest] = []

    async def post(
        self,
        target: WebhookTarget,
        secret: str,
        event: str,
        delivery_id: str,
        body: bytes,
        *,
        authorization: str | None = None,
    ) -> PostOutcome:
        request = PostedRequest(
            target.url, secret, event, delivery_id, json.loads(body), authorization
        )
        self.posted.append(request)
        if self.respond is not None:
            return self.respond(request)
        return self.outcomes.pop(0) if self.outcomes else PostOutcome(status=204)


def make_webhook_service(
    caller: Any,
    statuses: list[GatewayStatus],
    database: Database,
    sender: FakeWebhookSender | None = None,
    *,
    principals: frozenset[str] | None = None,
) -> WebhookService:
    return WebhookService(
        caller,
        StaticStatusSource(statuses),
        database,
        AuditLog(database),
        sender or FakeWebhookSender(),
        principals=principals,
        failure_retention_days=DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS,
        retry_delays=(0, 0, 0),
    )


def make_services(
    caller: DirectCaller | None = None, statuses: list[GatewayStatus] | None = None
) -> Services:
    return make_fixture(caller, statuses)[0]


def make_fixture(
    caller: DirectCaller | None = None, statuses: list[GatewayStatus] | None = None
) -> tuple[Services, MessageFixture]:
    caller = caller or DirectCaller({})
    if statuses is None:
        statuses = [connected_status(gateway_id) for gateway_id in caller.interfaces]
    fixture = make_message_service(caller, statuses)
    for gateway_id, iface in caller.interfaces.items():
        if isinstance(iface, FakeInterface):
            answer_admin(iface, fixture.acks, gateway_id=gateway_id)
    source = StaticStatusSource(statuses)
    watched = WatchSet()
    watch = WatchService(
        caller,
        source,
        fixture.database,
        fixture.runner,
        watched,
        retention_days=DEFAULT_WATCH_RETENTION_DAYS,
    )
    webhooks = make_webhook_service(caller, statuses, fixture.database)
    chat = ChatService(caller, source, fixture.database, fixture.service, webhooks)
    webhooks.attach_chats(chat)
    probes = ProbeJobService(
        caller, source, fixture.database, fixture.diagnostics, AuditLog(fixture.database)
    )
    remote = RemoteService(
        caller,
        source,
        RemoteAdminSender(
            caller,
            fixture.acks,
            fixture.limiter,
            reply_timeout_seconds=1.0,
            command_wait_seconds=1.0,
        ),
        fixture.runner,
        fixture.database,
        AuditLog(fixture.database),
    )
    services = Services(
        gateways=GatewayService(source),
        gateway_admin=GatewayAdminService(
            GatewayManager(minimal_config(), interface_factory=FakeFactory()),
            fixture.database,
            fixture.runner,
            [watch, webhooks, chat],
        ),
        nodes=NodeService(caller),
        channels=ChannelService(caller),
        channel_admin=ChannelAdminService(
            caller, fixture.runner, fixture.admin, AuditLog(fixture.database)
        ),
        node_config=NodeConfigService(caller),
        settings=NodeSettingsService(caller, source, fixture.runner, fixture.admin, watched),
        keys=SecurityKeyService(caller, fixture.runner, fixture.admin),
        backups=BackupService(
            caller,
            source,
            fixture.runner,
            fixture.admin,
            fixture.database,
            AuditLog(fixture.database),
        ),
        device=DeviceActionService(caller, source, fixture.runner, fixture.admin),
        messages=fixture.service,
        diagnostics=fixture.diagnostics,
        probes=probes,
        discovery=DiscoveryService(DiscoveryConfig(), source, AuditLog(fixture.database)),
        watch=watch,
        webhooks=webhooks,
        chat=chat,
        remote=remote,
        remote_config=RemoteConfigService(
            caller,
            remote,
            fixture.runner,
            fixture.admin,
            fixture.diagnostics,
            probes,
            AuditLog(fixture.database),
        ),
    )
    return services, fixture


def minimal_config(**overrides: Any) -> AppConfig:
    data: dict[str, Any] = {"auth": {"tokens": [{"name": "t", "value_env": "T"}]}}
    data.update(overrides)
    return AppConfig.model_validate(data)
