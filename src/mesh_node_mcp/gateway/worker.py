"""Dedicated thread per gateway.

The meshtastic SDK is blocking and not designed for concurrent use of one
interface, so every call for a gateway is executed on that gateway's own
thread, one at a time. The async side awaits a future and can stop waiting
after a timeout, but a blocked SDK call cannot be interrupted; callers that
hit a timeout should abandon the worker and create a new one.
"""

from __future__ import annotations

import asyncio
import contextlib
import queue
import threading
from collections.abc import Callable
from typing import Any

_STOP = object()


class WorkerTimeoutError(TimeoutError):
    pass


class WorkerStoppedError(RuntimeError):
    pass


class GatewayWorker:
    def __init__(self, name: str) -> None:
        self.name = name
        self._queue: queue.SimpleQueue[Any] = queue.SimpleQueue()
        self._thread = threading.Thread(target=self._loop, name=f"gateway-{name}", daemon=True)
        self._stopped = False
        self._thread.start()

    async def run[T](self, fn: Callable[[], T], *, timeout_seconds: float) -> T:
        if self._stopped:
            raise WorkerStoppedError(f"worker for gateway '{self.name}' is stopped")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[T] = loop.create_future()

        def job() -> None:
            if future.done():
                return
            error: BaseException | None = None
            result: Any = None
            try:
                result = fn()
            except BaseException as exc:
                error = exc
            # A job that outlived its caller may finish after the event loop has closed.
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(_settle, future, result, error)

        self._queue.put(job)
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout_seconds)
        except TimeoutError as exc:
            raise WorkerTimeoutError(
                f"gateway '{self.name}' did not respond within {timeout_seconds:g}s"
            ) from exc
        finally:
            # When the caller stops waiting, asyncio.shield detaches from the inner future,
            # so an exception set on it later would be logged as never retrieved. Cancel it
            # so a late outcome is dropped.
            if not future.done():
                future.cancel()

    def stop(self) -> None:
        """Ask the thread to exit after queued jobs; does not wait for a blocked job."""
        if not self._stopped:
            self._stopped = True
            self._queue.put(_STOP)

    @property
    def is_alive(self) -> bool:
        return self._thread.is_alive()

    def _loop(self) -> None:
        while True:
            job = self._queue.get()
            if job is _STOP:
                return
            job()


def _settle(future: asyncio.Future[Any], result: Any, error: BaseException | None) -> None:
    if future.done():
        return
    if error is not None:
        future.set_exception(error)
    else:
        future.set_result(result)
