from __future__ import annotations

from dataclasses import dataclass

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
from mesh_node_mcp.services.probes import ProbeJobService
from mesh_node_mcp.services.remote import RemoteService
from mesh_node_mcp.services.remote_config import RemoteConfigService
from mesh_node_mcp.services.security_keys import SecurityKeyService
from mesh_node_mcp.services.watch import WatchService
from mesh_node_mcp.services.webhooks import WebhookService


@dataclass(frozen=True)
class Services:
    gateways: GatewayService
    gateway_admin: GatewayAdminService
    nodes: NodeService
    channels: ChannelService
    channel_admin: ChannelAdminService
    node_config: NodeConfigService
    settings: NodeSettingsService
    keys: SecurityKeyService
    backups: BackupService
    device: DeviceActionService
    messages: MessageService
    diagnostics: DiagnosticsService
    probes: ProbeJobService
    discovery: DiscoveryService
    watch: WatchService
    webhooks: WebhookService
    chat: ChatService
    remote: RemoteService
    remote_config: RemoteConfigService
