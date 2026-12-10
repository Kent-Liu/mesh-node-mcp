"""Firmware pacing, the probes table and background probe jobs."""

import json
from collections.abc import Awaitable, Callable
from typing import Any

import anyio
import anyio.lowlevel
import pytest
from mcp import Client
from mcp.types import TextContent
from meshtastic.protobuf import portnums_pb2

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.diagnostics import DiagnosticsService
from mesh_node_mcp.services.pacing import FirmwarePacer
from mesh_node_mcp.services.probes import ProbeJobService, ProbeJobStatus, ProbeStartResult
from mesh_node_mcp.storage.repositories import (
    ProbeJobRecord,
    ProbeRecord,
    WatchEntry,
    delete_probes_before,
    insert_probe,
    insert_probe_job,
    insert_watch_entry,
    recent_audit,
)
from tests.fakes import (
    DirectCaller,
    FakeInterface,
    MessageFixture,
    StaticStatusSource,
    connected_status,
    make_fixture,
    make_message_service,
)

RELAY = 0xA001
BASE = 0xA002


class FakeTime:
    """Clock and sleep for the pacer; a sleep moves the clock instead of waiting."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(round(seconds, 1))
        self.now += seconds
        await anyio.lowlevel.checkpoint()


class Blocked:
    """A pacer sleep that never ends, to catch a job while it waits for its turn."""

    def __init__(self) -> None:
        self.entered = anyio.Event()

    async def sleep(self, seconds: float) -> None:
        self.entered.set()
        await anyio.sleep_forever()


def reply(topic: str, request_id: int, from_num: int, **decoded: Any) -> MeshEvent:
    packet = {"from": from_num, "decoded": {"requestId": request_id, **decoded}}
    return MeshEvent("gw", f"meshtastic.receive.{topic}", {"packet": packet})


class Setup:
    def __init__(
        self,
        *,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        read_only: bool = False,
        answer: bool = True,
    ) -> None:
        self.time = FakeTime()
        self.iface = FakeInterface()
        reasons = [ReadOnlyReason.GLOBAL] if read_only else None
        self.statuses = [connected_status("gw", read_only_reasons=reasons)]
        self.caller = DirectCaller({"gw": self.iface})
        self.fx: MessageFixture = make_message_service(self.caller, self.statuses)
        self.pacer = FirmwarePacer(clock=self.time.clock, sleep=sleep or self.time.sleep)
        self.diagnostics = DiagnosticsService(
            self.caller,
            StaticStatusSource(self.statuses),
            self.fx.acks,
            self.fx.limiter,
            AuditLog(self.fx.database),
            database=self.fx.database,
            pacer=self.pacer,
            clock=self.time.clock,
        )
        self.jobs = ProbeJobService(
            self.caller,
            StaticStatusSource(self.statuses),
            self.fx.database,
            self.diagnostics,
            AuditLog(self.fx.database),
        )
        if answer:
            self.iface.on_send = self._answer

    def _answer(self, packet_id: int, call: dict[str, Any]) -> None:
        destination = call["destinationId"]
        if call["portNum"] == portnums_pb2.PortNum.TRACEROUTE_APP:
            route = {"route": [RELAY]} if destination == BASE else {}
            route |= {"snrTowards": [20, -8][: len(route.get("route", [])) + 1]}
            route |= {"routeBack": route.get("route", []), "snrBack": [12, 4]}
            self.fx.acks.on_event(reply("traceroute", packet_id, destination, traceroute=route))
        elif call["portNum"] == portnums_pb2.PortNum.TELEMETRY_APP:
            telemetry = {"deviceMetrics": {"batteryLevel": 77}}
            self.fx.acks.on_event(reply("telemetry", packet_id, destination, telemetry=telemetry))

    def probes(self) -> list[dict[str, Any]]:
        return self.fx.database.run_sync(
            lambda conn: [dict(r) for r in conn.execute("SELECT * FROM probes ORDER BY id")]
        )

    def traceroutes_sent(self) -> int:
        return sum(
            1 for call in self.iface.sent if call["portNum"] == portnums_pb2.PortNum.TRACEROUTE_APP
        )

    async def with_jobs[T](self, body: Callable[[], Awaitable[T]]) -> T:
        """Run body while the job service runs in the background."""
        results: list[T] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(self.jobs.run)
            results.append(await body())
            tg.cancel_scope.cancel()
        return results[0]

    async def run_job(self, **kwargs: Any) -> tuple[ProbeStartResult, ProbeJobStatus]:
        """Start a job, let it finish and return its full status."""

        async def body() -> tuple[ProbeStartResult, ProbeJobStatus]:
            started = await self.jobs.start("gw", **kwargs)
            await self.wait_until_finished(started.job_id)
            return started, await self.jobs.status(started.job_id, detail="full")

        return await self.with_jobs(body)

    async def wait_until_finished(self, job_id: str) -> None:
        with anyio.fail_after(5):
            while (await self.jobs.status(job_id, detail="compact")).state == "running":
                await anyio.sleep(0.01)


# --- pacing ------------------------------------------------------------------


def test_a_traceroute_waits_out_the_firmware_spacing() -> None:
    setup = Setup()

    async def scenario():
        first = await setup.diagnostics.traceroute("gw", "RR1")
        setup.time.now += 5
        second = await setup.diagnostics.traceroute("gw", "VB")
        return first, second

    first, second = anyio.run(scenario)
    # Sent without the wait, the firmware would drop the second one silently.
    assert setup.time.sleeps == [27.0]
    assert (first.waited_seconds, second.waited_seconds) == (0.0, 27.0)
    assert second.outcome == "received"


def test_elapsed_time_starts_when_the_request_is_sent() -> None:
    setup = Setup()
    setup.iface.on_send = None

    async def scenario():
        await setup.diagnostics.traceroute("gw", "RR1", timeout_seconds=0.01)
        setup.time.now += 5
        return await setup.diagnostics.traceroute("gw", "VB", timeout_seconds=0.01)

    second = anyio.run(scenario)
    # Time spent waiting for the firmware's spacing is reported apart, so the
    # elapsed time stays the time the mesh took to answer, or not.
    assert second.waited_seconds == 27.0
    assert second.elapsed_seconds < 1
    assert setup.probes()[1]["elapsed_seconds"] < 1


def test_telemetry_has_its_own_shorter_spacing() -> None:
    setup = Setup()

    async def scenario():
        await setup.diagnostics.traceroute("gw", "RR1")
        await setup.diagnostics.request_telemetry("gw", "RR1")
        await setup.diagnostics.request_telemetry("gw", "VB")

    anyio.run(scenario)
    assert setup.time.sleeps == [12.0]


def test_a_request_refused_before_sending_does_not_delay_the_next() -> None:
    setup = Setup()

    async def scenario():
        with pytest.raises(ToolFailure):
            await setup.diagnostics.traceroute("gw", "nobody")
        await setup.diagnostics.traceroute("gw", "RR1")

    anyio.run(scenario)
    assert setup.time.sleeps == []


def test_pacing_is_per_gateway() -> None:
    time = FakeTime()
    pacer = FirmwarePacer(clock=time.clock, sleep=time.sleep)

    async def scenario():
        for gateway in ("gw", "other"):
            async with pacer.turn(gateway, "traceroute") as turn:
                turn.sent = True

    anyio.run(scenario)
    assert time.sleeps == []


# --- probes table ----------------------------------------------------------------


def test_every_single_shot_attempt_is_stored() -> None:
    setup = Setup()

    async def scenario():
        await setup.diagnostics.traceroute("gw", "VB", principal="desktop")
        setup.iface.on_send = None
        await setup.diagnostics.traceroute("gw", "RR1", timeout_seconds=0.01)

    anyio.run(scenario)
    answered, silent = setup.probes()
    assert answered["outcome"] == "received" and answered["node_id"] == "!0000a002"
    assert (answered["hops_towards"], answered["hops_back"]) == (2, 2)
    assert answered["weakest_snr"] == -2.0
    assert answered["principal"] == "desktop" and answered["job_id"] is None
    assert json.loads(answered["result"])["towards"][1]["node_id"] == "!0000a001"
    assert silent["outcome"] == "no_response" and silent["result"] is None
    assert silent["hops_towards"] is None and silent["waited_seconds"] == 32.0


def test_telemetry_attempts_keep_their_metrics() -> None:
    setup = Setup()
    anyio.run(lambda: setup.diagnostics.request_telemetry("gw", "RR1"))
    (row,) = setup.probes()
    assert (row["operation"], row["telemetry_type"]) == ("telemetry", "device")
    assert json.loads(row["result"]) == {"metrics": {"battery_level": 77}}


# --- jobs ------------------------------------------------------------------------


def test_a_job_probes_each_node_in_turn() -> None:
    setup = Setup()
    started, status = anyio.run(
        lambda: setup.run_job(
            operation="traceroute", nodes=["VB", "RR1", "!0000a002"], timeout_seconds=1
        )
    )
    assert started.nodes == 2  # the repeated node is probed once
    assert started.max_seconds == 2 * 32 + 1
    assert status.state == "done" and status.finished_at is not None
    assert status.counts.received == 2
    assert status.results is not None
    assert [r.node for r in status.results] == ["!0000a002", "!0000a001"]
    first = status.results[0]
    assert (first.hops_towards, first.hops_back, first.weakest_snr_db) == (2, 2, -2.0)
    assert first.towards is not None and first.towards[-1].node_id == "!0000a002"
    assert setup.time.sleeps == [32.0]
    assert [r.waited_seconds for r in status.results] == [0.0, 32.0]
    assert all(r.elapsed_seconds is not None and r.elapsed_seconds < 1 for r in status.results)
    assert {row["job_id"] for row in setup.probes()} == {started.job_id}
    actions = [row["action"] for row in setup.fx.database.run_sync(recent_audit)]
    assert actions == ["traceroute", "traceroute", "probe_start"]


class _SlowStartAudit(AuditLog):
    """Holds back the probe_start entry long enough for a queued job to get going."""

    async def record(self, *, action: str, **kwargs: Any) -> None:
        if action == "probe_start":
            for _ in range(50):
                await anyio.lowlevel.checkpoint()
        await super().record(action=action, **kwargs)


def test_a_job_is_audited_before_its_probes() -> None:
    setup = Setup()
    setup.jobs = ProbeJobService(
        setup.caller,
        StaticStatusSource(setup.statuses),
        setup.fx.database,
        setup.diagnostics,
        _SlowStartAudit(setup.fx.database),
    )
    anyio.run(lambda: setup.run_job(operation="traceroute", nodes=["VB"], timeout_seconds=1))
    actions = [row["action"] for row in setup.fx.database.run_sync(recent_audit)]
    assert actions == ["traceroute", "probe_start"]


def test_compact_status_leaves_out_routes_and_metrics() -> None:
    setup = Setup()

    async def scenario():
        started, _ = await setup.run_job(operation="telemetry", nodes=["RR1"], timeout_seconds=1)
        return await setup.jobs.status(started.job_id, detail="compact")

    status = anyio.run(scenario)
    (item,) = status.results or []
    assert item.outcome == "received" and item.metrics is None and item.towards is None


def test_unanswered_requests_are_counted_as_no_response() -> None:
    setup = Setup(answer=False)
    _, status = anyio.run(
        lambda: setup.run_job(operation="traceroute", nodes=["RR1"], timeout_seconds=0)
    )
    assert status.counts.no_response == 1 and status.results is not None
    assert status.results[0].sent_at is not None


def test_a_second_job_on_the_same_gateway_is_refused() -> None:
    setup = Setup(sleep=Blocked().sleep)

    async def body():
        first = await setup.jobs.start("gw", "traceroute", nodes=["RR1", "VB"], timeout_seconds=1)
        with pytest.raises(ToolFailure) as refused:
            await setup.jobs.start("gw", "traceroute", nodes=["RR1"], timeout_seconds=1)
        return first, refused.value

    first, refused = anyio.run(setup.with_jobs, body)
    assert refused.code == "job_running"
    assert first.job_id in refused.message and first.job_id in (refused.hint or "")
    assert setup.traceroutes_sent() == 1


def test_watched_nodes_outside_the_nodedb_are_skipped() -> None:
    setup = Setup()
    for num, node_id in ((RELAY, "!0000a001"), (0xBEEF, "!0000beef")):
        entry = WatchEntry(
            gateway_id="gw", node_num=num, node_id=node_id, long_name=f"n{num}", created_at=1
        )
        setup.fx.database.run_sync(lambda conn, e=entry: insert_watch_entry(conn, e))
    started, status = anyio.run(
        lambda: setup.run_job(operation="traceroute", watched=True, timeout_seconds=1)
    )
    assert [(s.node, s.reason) for s in started.skipped] == [
        ("!0000beef", "not in the gateway's NodeDB")
    ]
    assert [r.node for r in status.results or []] == ["!0000a001"]


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"nodes": ["RR1"], "watched": True}, "invalid_argument"),
        ({}, "invalid_argument"),
        ({"watched": True}, "invalid_argument"),  # empty watch list
        ({"nodes": ["Test Node"]}, "invalid_argument"),  # only the gateway itself
        ({"nodes": ["nobody"]}, "node_not_found"),
    ],
)
def test_a_job_with_nothing_valid_to_probe_is_refused(kwargs: dict[str, Any], code: str) -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as refused:
        anyio.run(lambda: setup.jobs.start("gw", "traceroute", timeout_seconds=1, **kwargs))
    assert refused.value.code == code
    assert setup.iface.sent == []


def test_a_read_only_gateway_refuses_jobs_and_records_it() -> None:
    setup = Setup(read_only=True)
    with pytest.raises(ToolFailure) as refused:
        anyio.run(lambda: setup.jobs.start("gw", "traceroute", nodes=["RR1"], timeout_seconds=1))
    assert refused.value.code == "read_only"
    audit = setup.fx.database.run_sync(recent_audit)[0]
    assert (audit["action"], audit["outcome"]) == ("probe_start", "rejected")
    assert setup.iface.sent == []


def test_cancel_stops_a_job_waiting_for_its_turn() -> None:
    blocked = Blocked()
    setup = Setup(sleep=blocked.sleep)

    async def body():
        started = await setup.jobs.start(
            "gw", "traceroute", nodes=["RR1", "VB", "!0000a003"], timeout_seconds=1
        )
        with anyio.fail_after(5):
            await blocked.entered.wait()
        cancelled = await setup.jobs.cancel(started.job_id, principal="desktop")
        again = await setup.jobs.cancel(started.job_id)
        return cancelled, again, await setup.jobs.status(started.job_id, detail="compact")

    cancelled, again, status = anyio.run(setup.with_jobs, body)
    assert (cancelled.cancelled, cancelled.state) == (True, "cancelled")
    assert (again.cancelled, again.state) == (False, "cancelled")
    assert status.state == "cancelled" and status.detail == "cancelled by request"
    assert [(r.outcome, r.error_reason) for r in status.results or []] == [
        ("received", None),
        ("not_sent", "cancelled"),
        ("not_sent", "job cancelled"),
    ]
    assert setup.traceroutes_sent() == 1


def test_removing_the_gateway_cancels_its_job() -> None:
    blocked = Blocked()
    setup = Setup(sleep=blocked.sleep)

    async def body():
        started = await setup.jobs.start("gw", "traceroute", nodes=["RR1", "VB"], timeout_seconds=1)
        with anyio.fail_after(5):
            await blocked.entered.wait()
        await setup.jobs.forget_gateway("gw")
        await setup.wait_until_finished(started.job_id)
        return await setup.jobs.status(started.job_id, detail="compact")

    status = anyio.run(setup.with_jobs, body)
    assert (status.state, status.detail) == ("cancelled", "the gateway was removed")


def test_a_job_cut_off_by_a_restart_is_reported_as_interrupted() -> None:
    setup = Setup()
    job = ProbeJobRecord(
        id="abc123",
        gateway_id="gw",
        operation="traceroute",
        timeout_seconds=35,
        nodes=[{"num": RELAY, "id": "!0000a001", "name": "Ridge Relay"}],
        state="running",
        created_at=1,
    )
    setup.fx.database.run_sync(lambda conn: insert_probe_job(conn, job))

    async def scenario():
        await setup.jobs.restore()
        return await setup.jobs.status("abc123", detail="compact")

    status = anyio.run(scenario)
    assert status.state == "interrupted" and status.finished_at is not None
    assert status.counts.not_sent == 1
    assert status.results is not None and status.results[0].error_reason == "job interrupted"


def test_recent_jobs_are_listed_newest_first_without_results() -> None:
    setup = Setup()

    async def body():
        first = await setup.jobs.start("gw", "traceroute", nodes=["RR1"], timeout_seconds=1)
        await setup.wait_until_finished(first.job_id)
        second = await setup.jobs.start("gw", "telemetry", nodes=["VB"], timeout_seconds=1)
        await setup.wait_until_finished(second.job_id)
        return first, second, await setup.jobs.recent("gw", limit=10)

    first, second, listed = anyio.run(setup.with_jobs, body)
    assert {job.job_id for job in listed.jobs} == {first.job_id, second.job_id}
    assert all(job.results is None and job.counts.received == 1 for job in listed.jobs)


def test_unknown_job_ids_are_reported() -> None:
    setup = Setup()
    for call in (
        lambda: setup.jobs.status("nope", detail="compact"),
        lambda: setup.jobs.cancel("nope"),
    ):
        with pytest.raises(ToolFailure) as missing:
            anyio.run(call)
        assert missing.value.code == "job_not_found"


def test_old_probes_and_finished_jobs_expire() -> None:
    setup = Setup()
    for job_id, state, created in (
        ("old", "done", 10),
        ("live", "running", 10),
        ("new", "done", 500),
    ):
        job = ProbeJobRecord(
            id=job_id,
            gateway_id="gw",
            operation="traceroute",
            timeout_seconds=35,
            nodes=[],
            state=state,
            created_at=created,
        )
        setup.fx.database.run_sync(lambda conn, j=job: insert_probe_job(conn, j))
    for sent_at in (10, 500):
        probe = ProbeRecord(
            gateway_id="gw",
            node_num=RELAY,
            node_id="!0000a001",
            operation="traceroute",
            sent_at=sent_at,
            finished_at=sent_at,
            outcome="received",
        )
        setup.fx.database.run_sync(lambda conn, p=probe: insert_probe(conn, p))
    removed = setup.fx.database.run_sync(lambda conn: delete_probes_before(conn, 100))
    jobs = setup.fx.database.run_sync(
        lambda conn: sorted(r[0] for r in conn.execute("SELECT id FROM probe_jobs"))
    )
    assert removed == 1 and len(setup.probes()) == 1
    assert jobs == ["live", "new"]


# --- watch list and MCP --------------------------------------------------------


def test_watch_list_reports_traceroute_success_from_attempts_that_were_sent() -> None:
    services, fixture = make_fixture(DirectCaller({"gw": FakeInterface()}))
    database = fixture.database
    entry = WatchEntry(gateway_id="gw", node_num=RELAY, node_id="!0000a001", created_at=1)
    database.run_sync(lambda conn: insert_watch_entry(conn, entry))
    now = int(__import__("time").time())
    for sent_at, outcome in (
        (now - 3600, "received"),
        (now - 1800, "no_response"),
        (now - 600, "not_sent"),
        (now - 3 * 86400, "received"),
        (now - 60, "failed"),
    ):
        probe = ProbeRecord(
            gateway_id="gw",
            node_num=RELAY,
            node_id="!0000a001",
            operation="traceroute",
            sent_at=sent_at,
            finished_at=sent_at,
            outcome=outcome,
        )
        database.run_sync(lambda conn, p=probe: insert_probe(conn, p))

    listed = anyio.run(lambda: services.watch.list_entries("gw", since_hours=24))
    (item,) = listed.entries
    assert (item.traceroute_attempts, item.traceroute_received) == (3, 1)
    assert item.last_traceroute_outcome == "failed"
    assert item.last_traceroute_at is not None


def test_probe_tools_through_an_mcp_client() -> None:
    setup = Setup()
    services, _ = make_fixture(setup.caller)
    setup.iface.on_send = setup._answer  # make_fixture installs its own admin responder
    services = type(services)(**{**services.__dict__, "probes": setup.jobs})
    server = create_mcp_server(services)

    async def body():
        async with Client(server) as client:
            started = await client.call_tool(
                "probe_start", {"gateway": "gw", "operation": "traceroute", "nodes": ["RR1"]}
            )
            assert started.structured_content is not None
            job_id = started.structured_content["job_id"]
            await setup.wait_until_finished(job_id)
            status = await client.call_tool("probe_status", {"job_id": job_id})
            listed = await client.call_tool("probe_status", {})
        return started, status, listed

    started, status, listed = anyio.run(setup.with_jobs, body)
    assert not started.is_error
    status_text, listed_text = status.content[0], listed.content[0]
    assert isinstance(status_text, TextContent) and isinstance(listed_text, TextContent)
    (job,) = json.loads(status_text.text)["jobs"]
    assert job["state"] == "done" and job["results"][0]["outcome"] == "received"
    assert json.loads(listed_text.text)["jobs"][0]["results"] is None


def test_position_requests_are_spaced_apart_from_telemetry() -> None:
    setup = Setup(answer=False)

    async def scenario():
        await setup.diagnostics.request_position("gw", "RR1", timeout_seconds=0.01)
        await setup.diagnostics.request_telemetry("gw", "RR1", timeout_seconds=0.01)
        await setup.diagnostics.request_position("gw", "VB", timeout_seconds=0.01)

    anyio.run(scenario)
    # The firmware keeps one 10-second spacing per port.
    assert setup.time.sleeps == [12.0]


@pytest.mark.parametrize(
    "send",
    [
        lambda d: d.request_nodeinfo("gw", "RR1", timeout_seconds=0.01),
        lambda d: d.request_neighborinfo("gw", "RR1", timeout_seconds=0.01),
        lambda d: d.request_telemetry("gw", "RR1", telemetry_type="pax", timeout_seconds=0.01),
    ],
)
def test_ports_the_firmware_does_not_throttle_are_not_spaced(send: Any) -> None:
    setup = Setup(answer=False)

    async def scenario():
        await send(setup.diagnostics)
        await send(setup.diagnostics)

    anyio.run(scenario)
    assert setup.time.sleeps == [] and len(setup.iface.sent) == 2


def test_other_requests_are_stored_with_their_operation() -> None:
    setup = Setup(answer=False)

    def on_send(packet_id: int, call: dict[str, Any]) -> None:
        if call["portNum"] == portnums_pb2.PortNum.POSITION_APP:
            position = {"latitudeI": 250300000, "longitudeI": 1215600000, "precisionBits": 13}
            setup.fx.acks.on_event(reply("position", packet_id, RELAY, position=position))
        elif call["portNum"] == portnums_pb2.PortNum.PAXCOUNTER_APP:
            setup.fx.acks.on_event(reply("paxcounter", packet_id, RELAY, paxcounter={"wifi": 3}))

    setup.iface.on_send = on_send

    async def scenario():
        await setup.diagnostics.request_position("gw", "RR1", principal="desktop")
        await setup.diagnostics.request_telemetry("gw", "RR1", telemetry_type="pax")
        await setup.diagnostics.request_nodeinfo("gw", "RR1", timeout_seconds=0.01)
        await setup.diagnostics.request_neighborinfo("gw", "RR1", timeout_seconds=0.01)

    anyio.run(scenario)
    position, pax, nodeinfo, neighborinfo = setup.probes()
    assert (position["operation"], position["outcome"], position["principal"]) == (
        "position",
        "received",
        "desktop",
    )
    assert json.loads(position["result"])["position"]["latitude"] == 25.03
    assert (pax["operation"], pax["telemetry_type"]) == ("telemetry", "pax")
    assert json.loads(pax["result"]) == {"metrics": {"wifi": 3}}
    assert (nodeinfo["operation"], nodeinfo["outcome"], nodeinfo["result"]) == (
        "nodeinfo",
        "no_response",
        None,
    )
    assert neighborinfo["operation"] == "neighborinfo"
