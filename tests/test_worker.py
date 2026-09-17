import threading
import time

import anyio
import pytest

from mesh_node_mcp.gateway.worker import GatewayWorker, WorkerStoppedError, WorkerTimeoutError


def test_jobs_run_on_dedicated_thread_in_order() -> None:
    worker = GatewayWorker("gw")
    order: list[int] = []
    threads: set[str] = set()

    def job(n: int) -> int:
        threads.add(threading.current_thread().name)
        time.sleep(0.01)
        order.append(n)
        return n * 10

    async def scenario() -> list[int]:
        results: list[int] = []

        async def submit(n: int) -> None:
            results.append(await worker.run(lambda: job(n), timeout_seconds=5))

        async with anyio.create_task_group() as tg:
            for n in range(5):
                tg.start_soon(submit, n)
        return results

    try:
        results = anyio.run(scenario)
    finally:
        worker.stop()
    assert order == sorted(order)
    assert sorted(results) == [0, 10, 20, 30, 40]
    assert threads == {"gateway-gw"}


def test_exception_propagates() -> None:
    worker = GatewayWorker("gw")

    def boom() -> None:
        raise ValueError("bad")

    async def scenario() -> None:
        with pytest.raises(ValueError, match="bad"):
            await worker.run(boom, timeout_seconds=5)
        assert await worker.run(lambda: "still alive", timeout_seconds=5) == "still alive"

    try:
        anyio.run(scenario)
    finally:
        worker.stop()


def test_timeout_does_not_wait_for_blocked_job() -> None:
    worker = GatewayWorker("gw")
    release = threading.Event()

    async def scenario() -> None:
        started = time.monotonic()
        with pytest.raises(WorkerTimeoutError, match="did not respond"):
            await worker.run(release.wait, timeout_seconds=0.1)
        assert time.monotonic() - started < 1

    try:
        anyio.run(scenario)
    finally:
        release.set()
        worker.stop()


def test_stopped_worker_rejects_jobs() -> None:
    worker = GatewayWorker("gw")
    worker.stop()

    async def scenario() -> None:
        with pytest.raises(WorkerStoppedError):
            await worker.run(lambda: None, timeout_seconds=1)

    anyio.run(scenario)


def test_cancelled_caller_does_not_leak_late_exception() -> None:
    import asyncio
    import gc

    worker = GatewayWorker("gw")
    release = threading.Event()
    reported: list[dict[str, object]] = []

    def slow_failure() -> None:
        release.wait()
        raise OSError("connect failed after caller left")

    async def scenario() -> None:
        asyncio.get_running_loop().set_exception_handler(lambda loop, ctx: reported.append(ctx))
        with anyio.move_on_after(0.05):
            await worker.run(slow_failure, timeout_seconds=10)
        release.set()
        # A follow-up job makes the worker thread drop its reference to the finished one,
        # so the abandoned future can be garbage collected and any leak reported.
        await worker.run(lambda: None, timeout_seconds=5)
        await anyio.sleep(0.05)
        gc.collect()
        await anyio.sleep(0.05)

    try:
        anyio.run(scenario)
    finally:
        release.set()
        worker.stop()
    assert reported == []
