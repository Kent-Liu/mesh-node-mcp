"""Spacing between requests the gateway firmware throttles.

The firmware's client API drops a traceroute sent within 30 seconds of the
previous one, and a telemetry or position packet within 10 seconds of the
previous one on the same port, before it reaches the mesh
(PhoneAPI::handleToRadioPacket, verified in 2.7.15). Neither drop comes back
as an error tied to the request, so it would only show up as a missing answer.
Every such request therefore waits here for its turn on its gateway. Other
ports are not throttled there and pass straight through.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

import anyio

type PacedKind = Literal["traceroute", "telemetry", "position"]

COOLDOWN_SECONDS: dict[PacedKind, float] = {
    "traceroute": 30.0,
    "telemetry": 10.0,
    "position": 10.0,
}
# The firmware stamps the time when it handles the packet, a little after it
# left here; the margin keeps a request just past the limit from being dropped.
MARGIN_SECONDS = 2.0


@dataclass
class Turn:
    waited_seconds: float
    sent: bool = False


class FirmwarePacer:
    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    ) -> None:
        self._clock = clock
        self._sleep = sleep
        self._last: dict[tuple[str, PacedKind], float] = {}
        self._locks: dict[tuple[str, PacedKind], anyio.Lock] = {}

    @asynccontextmanager
    async def turn(self, gateway_id: str, kind: PacedKind | None) -> AsyncIterator[Turn]:
        """Wait until a request of this kind may be sent; set `sent` once it was.

        Requests of one kind on one gateway take turns, so the wait includes the
        time spent behind others. A turn that sent nothing leaves the timing alone.
        Kind None is for ports the firmware does not throttle and never waits.
        """
        if kind is None:
            yield Turn(waited_seconds=0.0)
            return
        key = (gateway_id, kind)
        lock = self._locks.setdefault(key, anyio.Lock())
        started = self._clock()
        async with lock:
            last = self._last.get(key)
            if last is not None:
                remaining = last + COOLDOWN_SECONDS[kind] + MARGIN_SECONDS - self._clock()
                if remaining > 0:
                    await self._sleep(remaining)
            turn = Turn(waited_seconds=round(self._clock() - started, 1))
            try:
                yield turn
            finally:
                if turn.sent:
                    self._last[key] = self._clock()
