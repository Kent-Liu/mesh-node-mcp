from __future__ import annotations

import logging
import time

import anyio
import uvicorn
from mcp.server import MCPServer
from starlette.types import ASGIApp

from mesh_node_mcp import __version__
from mesh_node_mcp.auth import BearerTokenMiddleware
from mesh_node_mcp.config import AppConfig, StorageConfig, resolve_tokens
from mesh_node_mcp.gateway.manager import GatewayManager
from mesh_node_mcp.health import health_file_path, heartbeat_loop
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.safety.confirmation import ConfirmationStore
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from mesh_node_mcp.services.admin import AdminSender
from mesh_node_mcp.services.arrivals import ArrivalIndex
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
from mesh_node_mcp.services.messages import MessageFeed, MessageRecorder, MessageService
from mesh_node_mcp.services.node_config import NodeConfigService
from mesh_node_mcp.services.node_settings import NodeSettingsService
from mesh_node_mcp.services.nodes import HeardTracker, NodeService
from mesh_node_mcp.services.operations import OperationRunner
from mesh_node_mcp.services.pacing import FirmwarePacer
from mesh_node_mcp.services.probes import ProbeJobService
from mesh_node_mcp.services.registry import Services
from mesh_node_mcp.services.remote import RemoteService
from mesh_node_mcp.services.remote_admin import RemoteAdminSender
from mesh_node_mcp.services.remote_config import RemoteConfigService
from mesh_node_mcp.services.responses import ResponseTracker
from mesh_node_mcp.services.security_keys import SecurityKeyService
from mesh_node_mcp.services.watch import SampleRecorder, WatchService, WatchSet
from mesh_node_mcp.services.webhook_transport import WebhookSender
from mesh_node_mcp.services.webhooks import WebhookService
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    delete_arrivals_before,
    delete_messages_before,
    delete_probes_before,
    delete_samples_before,
    delete_webhook_failures_before,
)

logger = logging.getLogger(__name__)


def build_asgi_app(config: AppConfig, mcp_server: MCPServer) -> ASGIApp:
    tokens = resolve_tokens(config.auth)
    # Cross-call state (confirmation codes, job ids) is passed explicitly as tool
    # arguments, so the transport runs stateless and needs no session affinity.
    starlette_app = mcp_server.streamable_http_app(
        streamable_http_path=config.server.path,
        stateless_http=True,
        host=config.server.host,
    )
    return BearerTokenMiddleware(starlette_app, tokens)


RETENTION_INTERVAL_SECONDS = 6 * 3600


async def serve(config: AppConfig) -> None:
    database = Database(config.storage.path)
    database.open()
    manager = GatewayManager(config)
    feed = MessageFeed()
    recorder = MessageRecorder(database, feed)
    responses = ResponseTracker()
    heard = HeardTracker()
    arrivals = ArrivalIndex(database)
    manager.add_listener(recorder.on_event)
    manager.add_listener(responses.on_event)
    manager.add_listener(heard.on_event)
    manager.add_listener(arrivals.on_event)
    # One limiter for every transmitting tool, so their airtime shares one budget per gateway.
    limiter = MeshRateLimiter(config.safety.mesh_rate_limit)
    audit = AuditLog(database)
    runner = OperationRunner(
        manager, ConfirmationStore(config.safety.confirmation_ttl_seconds), audit
    )
    admin = AdminSender(manager, responses)
    watched = WatchSet()
    watch = WatchService(
        manager,
        manager,
        database,
        runner,
        watched,
        retention_days=config.storage.watch_retention_days,
        heard=heard,
    )
    samples = SampleRecorder(database, watched)
    manager.add_listener(samples.on_event)
    webhooks = WebhookService(
        manager,
        manager,
        database,
        audit,
        WebhookSender(allow_private=config.webhooks.allow_private_targets),
        principals=frozenset(token.name for token in config.auth.tokens),
        failure_retention_days=config.storage.webhook_failure_retention_days,
    )
    messages = MessageService(manager, manager, database, responses, limiter, audit)
    diagnostics = DiagnosticsService(
        manager, manager, responses, limiter, audit, database=database, pacer=FirmwarePacer()
    )
    probes = ProbeJobService(manager, manager, database, diagnostics, audit)
    chat = ChatService(manager, manager, database, messages, webhooks)
    remote = RemoteService(
        manager,
        manager,
        RemoteAdminSender(
            manager,
            responses,
            limiter,
            reply_timeout_seconds=config.remote_admin.reply_timeout_seconds,
            command_wait_seconds=config.remote_admin.command_wait_seconds,
        ),
        runner,
        database,
        audit,
    )
    webhooks.attach_chats(chat)
    # Chat first: it marks the messages its webhook chats are waiting for, which
    # the webhook dispatcher then looks up.
    feed.add_listener(chat.on_message)
    feed.add_listener(webhooks.on_message)
    services = Services(
        gateways=GatewayService(manager),
        gateway_admin=GatewayAdminService(
            manager, database, runner, [watch, webhooks, chat, heard, arrivals, probes]
        ),
        nodes=NodeService(manager, heard, arrivals),
        channels=ChannelService(manager),
        channel_admin=ChannelAdminService(manager, runner, admin, audit),
        node_config=NodeConfigService(manager),
        settings=NodeSettingsService(manager, manager, runner, admin, watched),
        keys=SecurityKeyService(manager, runner, admin),
        backups=BackupService(manager, manager, runner, admin, database, audit),
        device=DeviceActionService(manager, manager, runner, admin),
        messages=messages,
        diagnostics=diagnostics,
        probes=probes,
        discovery=DiscoveryService(config.discovery, manager, audit),
        watch=watch,
        webhooks=webhooks,
        chat=chat,
        remote=remote,
        remote_config=RemoteConfigService(
            manager, remote, runner, admin, diagnostics, probes, audit
        ),
    )
    await services.gateway_admin.restore()
    await services.watch.restore()
    await services.webhooks.restore()
    await probes.restore()
    mcp_server = create_mcp_server(services, config.safety)
    app = build_asgi_app(config, mcp_server)
    uvicorn_config = uvicorn.Config(
        app,
        host=config.server.host,
        port=config.server.port,
        log_config=None,
        proxy_headers=False,
        server_header=False,
    )
    server = uvicorn.Server(uvicorn_config)

    logger.info(
        "mesh-node-mcp %s listening on %s:%d%s",
        __version__,
        config.server.host,
        config.server.port,
        config.server.path,
    )
    try:
        async with anyio.create_task_group() as tg:
            tg.start_soon(heartbeat_loop, health_file_path())
            tg.start_soon(recorder.run)
            tg.start_soon(messages.run)
            tg.start_soon(samples.run)
            tg.start_soon(arrivals.run)
            tg.start_soon(webhooks.run)
            tg.start_soon(chat.run)
            tg.start_soon(remote.run)
            tg.start_soon(probes.run)
            tg.start_soon(retention_loop, database, config.storage)
            tg.start_soon(manager.run)
            await server.serve()
            tg.cancel_scope.cancel()
    finally:
        database.close()


async def retention_loop(database: Database, storage: StorageConfig) -> None:
    while True:
        now = int(time.time())
        for what, days, prune in (
            ("messages", storage.message_retention_days, delete_messages_before),
            ("samples", storage.watch_retention_days, delete_samples_before),
            ("arrival buckets", storage.arrival_retention_days, delete_arrivals_before),
            ("probes", storage.probe_retention_days, delete_probes_before),
            (
                "webhook failures",
                storage.webhook_failure_retention_days,
                delete_webhook_failures_before,
            ),
        ):
            cutoff = now - days * 86400
            removed = await database.run(lambda conn, c=cutoff, p=prune: p(conn, c))
            if removed:
                logger.info("removed %d %s older than %d days", removed, what, days)
        await anyio.sleep(RETENTION_INTERVAL_SECONDS)
