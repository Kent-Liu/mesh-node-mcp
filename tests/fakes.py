"""Test doubles for the meshtastic SDK interface.

Node names and keys are fictional; shapes follow what the SDK produces for a
real node (camelCase NodeDB dicts, protobuf config objects).
"""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from google.protobuf import json_format
from meshtastic.protobuf import (
    admin_pb2,
    channel_pb2,
    config_pb2,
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
from mesh_node_mcp.services.registry import Services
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
    diagnostics = DiagnosticsService(caller, source, acks, limiter, audit)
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
        if call.get("portNum") != portnums_pb2.PortNum.ADMIN_APP or silent:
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
    watch = WatchService(
        caller,
        source,
        fixture.database,
        fixture.runner,
        WatchSet(),
        retention_days=DEFAULT_WATCH_RETENTION_DAYS,
    )
    webhooks = make_webhook_service(caller, statuses, fixture.database)
    chat = ChatService(caller, source, fixture.database, fixture.service, webhooks)
    webhooks.attach_chats(chat)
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
        settings=NodeSettingsService(caller, source, fixture.runner, fixture.admin),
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
        discovery=DiscoveryService(DiscoveryConfig(), source, AuditLog(fixture.database)),
        watch=watch,
        webhooks=webhooks,
        chat=chat,
    )
    return services, fixture


def minimal_config(**overrides: Any) -> AppConfig:
    data: dict[str, Any] = {"auth": {"tokens": [{"name": "t", "value_env": "T"}]}}
    data.update(overrides)
    return AppConfig.model_validate(data)
