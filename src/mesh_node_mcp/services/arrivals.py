"""Which path the packets of every node took, over the last days.

A node's NodeDB entry only says how its last packet arrived, so a node heard
mostly over radio looks like an MQTT node after one bridged packet. This index
counts every received packet by path in ten-minute buckets, which answers how
many nodes were heard over radio, over MQTT or both in a given window.

Counting happens in memory and the counts are written once a minute in one
transaction, so storage load does not follow the packet rate. A crash loses at
most the last minute.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

import anyio

from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    arrival_counts,
    delete_arrivals_for_gateway,
    upsert_arrivals,
)

logger = logging.getLogger(__name__)

BUCKET_SECONDS = 600
FLUSH_INTERVAL_SECONDS = 60


@dataclass(frozen=True, slots=True)
class ArrivalWindow:
    counts: dict[int, tuple[int, int]]
    """Packets per node number as (radio, mqtt)."""
    complete: bool
    """True when the index holds data from before the start of the window."""


class ArrivalIndex:
    def __init__(self, database: Database, *, clock: Callable[[], float] = time.time) -> None:
        self._database = database
        self._clock = clock
        # (gateway, node, bucket) -> [radio, mqtt], not yet written.
        self._pending: dict[tuple[str, int, int], list[int]] = {}

    def on_event(self, event: MeshEvent) -> None:
        if not event.topic.startswith("meshtastic.receive"):
            return
        packet = event.data.get("packet") or {}
        source = packet.get("from")
        if source is None:
            return
        bucket = int(self._clock()) // BUCKET_SECONDS * BUCKET_SECONDS
        counts = self._pending.setdefault((event.gateway_id, int(source), bucket), [0, 0])
        counts[1 if packet.get("viaMqtt") else 0] += 1

    async def flush(self) -> None:
        pending, self._pending = self._pending, {}
        by_gateway: dict[str, list[tuple[int, int, int, int]]] = {}
        for (gateway, num, bucket), (lora, mqtt) in pending.items():
            by_gateway.setdefault(gateway, []).append((num, bucket, lora, mqtt))
        for gateway, rows in by_gateway.items():
            try:
                await self._database.run(lambda c, g=gateway, r=rows: upsert_arrivals(c, g, r))
            except Exception:
                logger.exception("failed to store arrival counts for %s", gateway)
                for num, bucket, lora, mqtt in rows:
                    counts = self._pending.setdefault((gateway, num, bucket), [0, 0])
                    counts[0] += lora
                    counts[1] += mqtt

    async def run(self) -> None:
        try:
            while True:
                await anyio.sleep(FLUSH_INTERVAL_SECONDS)
                await self.flush()
        finally:
            with anyio.CancelScope(shield=True):
                await self.flush()

    async def window(self, gateway: str, minutes: int) -> ArrivalWindow:
        """Counts for the last `minutes`, rounded out to whole buckets."""
        first = (int(self._clock()) - minutes * 60) // BUCKET_SECONDS * BUCKET_SECONDS
        stored, oldest = await self._database.run(lambda c: arrival_counts(c, gateway, first))
        counts = dict(stored)
        for (pending_gateway, num, bucket), (lora, mqtt) in self._pending.items():
            if pending_gateway != gateway:
                continue
            if bucket >= first:
                stored_lora, stored_mqtt = counts.get(num, (0, 0))
                counts[num] = (stored_lora + lora, stored_mqtt + mqtt)
            oldest = bucket if oldest is None else min(oldest, bucket)
        return ArrivalWindow(counts=counts, complete=oldest is not None and oldest <= first)

    async def forget_gateway(self, gateway_id: str) -> None:
        self._pending = {key: v for key, v in self._pending.items() if key[0] != gateway_id}
        await self._database.run(lambda c: delete_arrivals_for_gateway(c, gateway_id))
