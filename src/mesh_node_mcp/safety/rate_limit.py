"""Per-gateway limit on operations that transmit on the mesh.

LoRa airtime is shared by every node in range and regulated by duty-cycle
rules, so an agent looping over a transmit tool must be slowed down no matter
how the requests arrive.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from mesh_node_mcp.config import RateLimitConfig


@dataclass
class _Bucket:
    tokens: float
    updated: float


class MeshRateLimiter:
    def __init__(
        self, config: RateLimitConfig, *, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._capacity = float(config.burst)
        self._refill_per_second = config.per_minute / 60.0
        self._clock = clock
        self._buckets: dict[str, _Bucket] = {}
        self._lock = threading.Lock()

    def try_acquire(self, gateway_id: str) -> float | None:
        """Take one token; return None on success or the seconds to wait before retrying."""
        now = self._clock()
        with self._lock:
            bucket = self._buckets.get(gateway_id)
            if bucket is None:
                bucket = self._buckets[gateway_id] = _Bucket(self._capacity, now)
            elapsed = max(0.0, now - bucket.updated)
            bucket.tokens = min(self._capacity, bucket.tokens + elapsed * self._refill_per_second)
            bucket.updated = now
            if bucket.tokens >= 1.0:
                bucket.tokens -= 1.0
                return None
            return (1.0 - bucket.tokens) / self._refill_per_second
