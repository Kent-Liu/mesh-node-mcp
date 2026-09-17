"""Gateway lifecycle: connect, watch for loss, reconnect with backoff.

Each gateway gets a supervisor task that owns its worker thread and
interface. When the SDK reports a lost connection the interface is discarded
and a new one is created; the SDK's own in-place reconnect is not relied on
because it gives up after a single attempt.

Gateways from the configuration file exist for the life of the process.
Dynamic gateways can be added and removed while the manager runs; removing one
stops its supervisor before its interface and worker are closed.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import anyio

from mesh_node_mcp.config import AppConfig, SerialGatewayConfig, TcpGatewayConfig
from mesh_node_mcp.gateway.connection import (
    GatewayEndpoint,
    InterfaceFactory,
    MeshInterfaceLike,
    open_interface,
    read_identity,
)
from mesh_node_mcp.gateway.events import (
    TOPIC_CONNECTION_LOST,
    EventBridge,
    EventListener,
    MeshEvent,
)
from mesh_node_mcp.gateway.firmware import is_supported, parse_firmware_version
from mesh_node_mcp.gateway.models import (
    ConnectionState,
    GatewayStatus,
    NodeIdentity,
    ReadOnlyReason,
)
from mesh_node_mcp.gateway.worker import GatewayWorker, WorkerTimeoutError

logger = logging.getLogger(__name__)

# Covers the TCP probe, the SDK's 30 s wait for the initial NodeDB download and slow links.
OPEN_TIMEOUT_SECONDS = 60.0
IDENTITY_TIMEOUT_SECONDS = 10.0
CLOSE_TIMEOUT_SECONDS = 10.0

type Backoff = Callable[[int], float]


def exponential_backoff(attempt: int) -> float:
    """2, 4, 8 ... capped at 60 seconds, with jitter so gateways do not retry in lockstep.

    The first retry waits at least 2 seconds because the firmware's TCP API resets
    a connection opened immediately after the previous one was closed.
    """
    base = min(60.0, float(2 ** (attempt + 1)))
    return max(2.0, base * random.uniform(0.8, 1.2))


class GatewayNotFoundError(KeyError):
    pass


class GatewayConflictError(ValueError):
    """A new gateway reuses the id or the address of an existing one."""


class GatewayNotRemovableError(ValueError):
    """Gateways from the configuration file cannot be removed at runtime."""


class GatewayNotConnectedError(Exception):
    def __init__(self, gateway_id: str, state: ConnectionState, last_error: str | None) -> None:
        super().__init__(f"gateway '{gateway_id}' is {state}")
        self.gateway_id = gateway_id
        self.state = state
        self.last_error = last_error


@dataclass
class _Gateway:
    endpoint: GatewayEndpoint
    source: str
    worker: GatewayWorker
    state: ConnectionState = ConnectionState.DISCONNECTED
    interface: MeshInterfaceLike | None = None
    identity: NodeIdentity | None = None
    connected_since: datetime | None = None
    last_error: str | None = None
    next_retry_at: datetime | None = None
    lost: asyncio.Event = field(default_factory=asyncio.Event)
    # Set from the event loop, read on the worker thread after an open completes.
    removed: bool = False
    scope: anyio.CancelScope | None = None
    finished: asyncio.Event = field(default_factory=asyncio.Event)


class GatewayManager:
    def __init__(
        self,
        config: AppConfig,
        *,
        interface_factory: InterfaceFactory = open_interface,
        backoff: Backoff = exponential_backoff,
    ) -> None:
        self._config = config
        self._factory = interface_factory
        self._backoff = backoff
        self._bridge: EventBridge | None = None
        self._listeners: list[EventListener] = []
        self._task_group: anyio.abc.TaskGroup | None = None
        self._gateways: dict[str, _Gateway] = {}
        for endpoint in config.gateways:
            self.add_gateway(endpoint, source="config")

    async def run(self) -> None:
        """Supervise all gateways until cancelled, then close every connection."""
        self._bridge = EventBridge(asyncio.get_running_loop())
        self._bridge.add_listener(self._on_event)
        for listener in self._listeners:
            self._bridge.add_listener(listener)
        self._bridge.start()
        try:
            async with anyio.create_task_group() as tg:
                self._task_group = tg
                for gateway in list(self._gateways.values()):
                    self._start(gateway)
                # Keep running with no gateways, so ones added later are supervised.
                await anyio.sleep_forever()
        finally:
            self._task_group = None
            with anyio.CancelScope(shield=True):
                for gateway in list(self._gateways.values()):
                    await self._close(gateway)
                    gateway.state = ConnectionState.STOPPED
                    gateway.worker.stop()
            self._bridge.stop()

    def add_listener(self, listener: EventListener) -> None:
        """Receive events from all gateways; must be called before run()."""
        self._listeners.append(listener)

    def check_new_gateway(self, endpoint: GatewayEndpoint) -> None:
        """Raise GatewayConflictError if the id or address is already used."""
        if endpoint.id in self._gateways:
            raise GatewayConflictError(f"gateway id '{endpoint.id}' is already in use")
        for other in self._gateways.values():
            if _address_key(other.endpoint) == _address_key(endpoint):
                raise GatewayConflictError(
                    f"{_address_key(endpoint)[1]} is already used by gateway '{other.endpoint.id}'"
                )

    def add_gateway(self, endpoint: GatewayEndpoint, *, source: str = "dynamic") -> None:
        """Register a gateway; once the manager runs, it starts connecting immediately."""
        self.check_new_gateway(endpoint)
        gateway = _Gateway(endpoint=endpoint, source=source, worker=GatewayWorker(endpoint.id))
        self._gateways[endpoint.id] = gateway
        if self._task_group is not None:
            self._start(gateway)

    async def remove_gateway(self, gateway_id: str) -> None:
        gateway = self._gateways.get(gateway_id)
        if gateway is None:
            raise GatewayNotFoundError(gateway_id)
        if gateway.source == "config":
            raise GatewayNotRemovableError(
                f"gateway '{gateway_id}' comes from the configuration file"
            )
        del self._gateways[gateway_id]
        gateway.removed = True
        if gateway.scope is not None:
            gateway.scope.cancel()
            await gateway.finished.wait()
        await self._close(gateway)
        gateway.state = ConnectionState.STOPPED
        gateway.worker.stop()
        logger.info("gateway %s removed", gateway_id)

    def list_status(self) -> list[GatewayStatus]:
        return [self._status(gateway) for gateway in self._gateways.values()]

    async def call[T](
        self,
        gateway_id: str,
        fn: Callable[[MeshInterfaceLike], T],
        *,
        timeout_seconds: float,
    ) -> T:
        """Run fn with the gateway's interface on its worker thread."""
        gateway = self._gateways.get(gateway_id)
        if gateway is None:
            raise GatewayNotFoundError(gateway_id)
        interface = gateway.interface
        if gateway.state is not ConnectionState.CONNECTED or interface is None:
            raise GatewayNotConnectedError(gateway_id, gateway.state, gateway.last_error)
        try:
            return await gateway.worker.run(lambda: fn(interface), timeout_seconds=timeout_seconds)
        except WorkerTimeoutError:
            # The worker is stuck inside the SDK; treat the link as lost so the
            # supervisor rebuilds both the interface and the worker.
            if gateway.interface is interface:
                self._replace_worker(gateway)
                gateway.lost.set()
            raise

    def get_status(self, gateway_id: str) -> GatewayStatus:
        gateway = self._gateways.get(gateway_id)
        if gateway is None:
            raise GatewayNotFoundError(gateway_id)
        return self._status(gateway)

    def _start(self, gateway: _Gateway) -> None:
        assert self._task_group is not None
        gateway.scope = anyio.CancelScope()
        self._task_group.start_soon(
            self._run_supervisor, gateway, name=f"supervise-{gateway.endpoint.id}"
        )

    async def _run_supervisor(self, gateway: _Gateway) -> None:
        assert gateway.scope is not None
        try:
            with gateway.scope:
                await self._supervise(gateway)
        finally:
            gateway.finished.set()

    async def _supervise(self, gateway: _Gateway) -> None:
        gateway_id = gateway.endpoint.id
        attempt = 0
        while True:
            gateway.state = ConnectionState.CONNECTING
            gateway.next_retry_at = None
            error = await self._connect(gateway)
            if error is None:
                attempt = 0
                logger.info(
                    "gateway %s connected to %s (%s, firmware %s)",
                    gateway_id,
                    gateway.identity.id if gateway.identity else "?",
                    gateway.identity.long_name if gateway.identity else "?",
                    gateway.identity.firmware_version if gateway.identity else "?",
                )
                await gateway.lost.wait()
                logger.warning("gateway %s lost its connection", gateway_id)
                gateway.last_error = "connection lost"
                await self._close(gateway)
            else:
                gateway.last_error = error
                logger.warning("gateway %s: %s", gateway_id, error)

            gateway.state = ConnectionState.DISCONNECTED
            delay = self._backoff(attempt)
            attempt += 1
            gateway.next_retry_at = datetime.now(UTC) + timedelta(seconds=delay)
            await anyio.sleep(delay)

    async def _connect(self, gateway: _Gateway) -> str | None:
        """Open the interface; return an error message on failure."""
        endpoint = gateway.endpoint

        def open_unless_removed() -> MeshInterfaceLike:
            interface = self._factory(endpoint)
            # Removal cancels the wait for this call but not the call itself; an
            # interface opened after that point would otherwise stay connected.
            if gateway.removed:
                interface.close()
                raise GatewayNotFoundError(endpoint.id)
            return interface

        try:
            interface = await gateway.worker.run(
                open_unless_removed, timeout_seconds=OPEN_TIMEOUT_SECONDS
            )
        except WorkerTimeoutError as exc:
            self._replace_worker(gateway)
            return str(exc)
        except Exception as exc:
            return str(exc) or type(exc).__name__

        # Register before doing anything else so a loss during setup is not missed.
        gateway.lost = asyncio.Event()
        gateway.interface = interface
        assert self._bridge is not None
        self._bridge.register(interface, endpoint.id)
        if not _is_connected(interface):
            await self._close(gateway)
            return "connection dropped right after the handshake"

        try:
            identity = await gateway.worker.run(
                lambda: read_identity(interface), timeout_seconds=IDENTITY_TIMEOUT_SECONDS
            )
        except Exception as exc:
            await self._close(gateway)
            return f"cannot read node identity: {exc}"

        holder = self._gateway_connected_to(identity.num, exclude=gateway)
        if holder is not None:
            await self._close(gateway)
            return f"node {identity.id} is already connected as gateway '{holder.endpoint.id}'"

        gateway.identity = identity
        gateway.connected_since = datetime.now(UTC)
        gateway.last_error = None
        gateway.state = ConnectionState.CONNECTED
        return None

    async def _close(self, gateway: _Gateway) -> None:
        interface = gateway.interface
        if interface is None:
            return
        gateway.interface = None
        gateway.connected_since = None
        # Unregister first so the connection.lost event emitted by close() is ignored.
        if self._bridge is not None:
            self._bridge.unregister(interface)
        try:
            await gateway.worker.run(interface.close, timeout_seconds=CLOSE_TIMEOUT_SECONDS)
        except WorkerTimeoutError:
            logger.warning("gateway %s: close timed out", gateway.endpoint.id)
            self._replace_worker(gateway)
        except Exception:
            logger.debug("gateway %s: error while closing", gateway.endpoint.id, exc_info=True)

    def _replace_worker(self, gateway: _Gateway) -> None:
        # The old thread is stuck inside the SDK and cannot be interrupted; leave it
        # behind (it is a daemon thread) and continue on a fresh one.
        gateway.worker.stop()
        gateway.worker = GatewayWorker(gateway.endpoint.id)

    def _gateway_connected_to(self, node_num: int, *, exclude: _Gateway) -> _Gateway | None:
        for other in self._gateways.values():
            if (
                other is not exclude
                and other.state is ConnectionState.CONNECTED
                and other.identity is not None
                and other.identity.num == node_num
            ):
                return other
        return None

    def _on_event(self, event: MeshEvent) -> None:
        if event.topic != TOPIC_CONNECTION_LOST:
            return
        gateway = self._gateways.get(event.gateway_id)
        if gateway is not None and gateway.interface is event.data.get("interface"):
            gateway.lost.set()

    def _status(self, gateway: _Gateway) -> GatewayStatus:
        endpoint = gateway.endpoint
        if isinstance(endpoint, TcpGatewayConfig):
            address = f"{endpoint.host}:{endpoint.port}"
        else:
            address = endpoint.device
        return GatewayStatus(
            id=endpoint.id,
            transport=endpoint.transport,
            address=address,
            source="config" if gateway.source == "config" else "dynamic",
            state=gateway.state,
            read_only=bool(reasons := self._read_only_reasons(gateway)),
            read_only_reasons=reasons,
            node=gateway.identity,
            connected_since=gateway.connected_since,
            last_error=gateway.last_error,
            next_retry_at=gateway.next_retry_at,
        )

    def _read_only_reasons(self, gateway: _Gateway) -> list[ReadOnlyReason]:
        reasons: list[ReadOnlyReason] = []
        if self._config.safety.read_only:
            reasons.append(ReadOnlyReason.GLOBAL)
        if gateway.endpoint.read_only:
            reasons.append(ReadOnlyReason.GATEWAY_CONFIG)
        if gateway.identity is not None:
            version = parse_firmware_version(gateway.identity.firmware_version)
            if version is None:
                reasons.append(ReadOnlyReason.FIRMWARE_UNKNOWN)
            elif not is_supported(version):
                reasons.append(ReadOnlyReason.FIRMWARE_UNSUPPORTED)
        return reasons


def _address_key(endpoint: GatewayEndpoint) -> tuple[str, str]:
    if isinstance(endpoint, SerialGatewayConfig):
        return ("serial", endpoint.device)
    return ("tcp", f"{endpoint.host.lower()}:{endpoint.port}")


def _is_connected(interface: MeshInterfaceLike) -> bool:
    flag = getattr(interface, "isConnected", None)
    return flag.is_set() if flag is not None else True
