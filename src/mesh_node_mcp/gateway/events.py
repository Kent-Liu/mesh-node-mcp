"""Bridge from meshtastic pubsub events to the asyncio event loop.

The SDK publishes events for every interface through one global pypubsub
publisher, and all listeners run sequentially on the SDK's single
"publishing" thread. A slow listener therefore delays events for every
gateway, so the listener here only looks up the gateway and hands the event
over to the event loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pubsub import pub

logger = logging.getLogger(__name__)

TOPIC_CONNECTION_LOST = "meshtastic.connection.lost"


@dataclass(frozen=True, slots=True)
class MeshEvent:
    gateway_id: str
    topic: str
    data: dict[str, Any]


type EventListener = Callable[[MeshEvent], None]


class EventBridge:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._lock = threading.Lock()
        # Keyed by id(); the interface object is kept alongside so the id cannot be reused.
        self._interfaces: dict[int, tuple[object, str]] = {}
        self._listeners: list[EventListener] = []
        self._subscribed = False

    def start(self) -> None:
        if not self._subscribed:
            pub.subscribe(self._on_pubsub, pub.ALL_TOPICS)
            self._subscribed = True

    def stop(self) -> None:
        if self._subscribed:
            pub.unsubscribe(self._on_pubsub, pub.ALL_TOPICS)
            self._subscribed = False

    def add_listener(self, listener: EventListener) -> None:
        """Listeners run on the event loop thread and must not block."""
        self._listeners.append(listener)

    def register(self, interface: object, gateway_id: str) -> None:
        with self._lock:
            self._interfaces[id(interface)] = (interface, gateway_id)

    def unregister(self, interface: object) -> None:
        with self._lock:
            entry = self._interfaces.get(id(interface))
            if entry is not None and entry[0] is interface:
                del self._interfaces[id(interface)]

    def _on_pubsub(self, topic: Any = pub.AUTO_TOPIC, **data: Any) -> None:
        interface = data.get("interface")
        if interface is None:
            return
        with self._lock:
            entry = self._interfaces.get(id(interface))
        if entry is None or entry[0] is not interface:
            return
        event = MeshEvent(gateway_id=entry[1], topic=topic.getName(), data=data)
        # The loop is closed during shutdown; late SDK events are irrelevant then.
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._dispatch, event)

    def _dispatch(self, event: MeshEvent) -> None:
        for listener in self._listeners:
            try:
                listener(event)
            except Exception:
                logger.exception("event listener failed for %s", event.topic)
