"""Background batches of traceroutes or telemetry requests (C-7), and read-back
jobs after remote writes that restart the node (F-37).

A job probes its nodes one after another on one gateway, paced by the firmware
limits, and keeps going when the client that started it disconnects. Each
attempt lands in the probes table as it finishes, so a job's status shows the
results so far. A gateway runs at most one job at a time: starting another
while one runs returns an error naming the running job, which also keeps a
retried start from sending a second batch.

Read-back jobs are started by the remote configuration tools, not by
probe_start, and do not take the gateway's job slot: each one is a few get
requests to a single node. They wait for the node to come back, then read until
it answers or the attempts run out.

Jobs live in memory while they run and in the database for their status. A
restart cuts a running job off; it is then reported as interrupted.
"""

from __future__ import annotations

import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

import anyio
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.services.access import (
    GatewayCaller,
    GatewayStatusLookup,
    call_gateway,
    lookup_status,
)
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.diagnostics import (
    ELAPSED_DESCRIPTION,
    WAITED_DESCRIPTION,
    DiagnosticsService,
    JobContext,
    RouteHop,
    TelemetryType,
)
from mesh_node_mcp.services.nodes import resolve_node, snapshot_nodes
from mesh_node_mcp.services.pacing import COOLDOWN_SECONDS, MARGIN_SECONDS
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    ProbeJobRecord,
    ProbeRecord,
    finish_probe_job,
    get_probe_job,
    insert_probe,
    insert_probe_job,
    interrupt_running_probe_jobs,
    job_probes,
    list_probe_jobs,
    list_watch_entries,
)

logger = logging.getLogger(__name__)

MAX_JOB_NODES = 50
JOB_BUFFER = 100

type ProbeOperation = Literal["traceroute", "telemetry"]
type JobOperation = Literal["traceroute", "telemetry", "remote_readback"]
type JobState = Literal["running", "done", "cancelled", "interrupted"]
type ItemOutcome = Literal["received", "failed", "no_response", "not_sent", "pending"]


class SkippedNode(BaseModel):
    node: str
    name: str | None = None
    reason: str


class ProbeStartResult(BaseModel):
    job_id: str
    gateway: str
    operation: ProbeOperation
    state: JobState
    nodes: int = Field(description="Nodes the job will probe, in order")
    skipped: list[SkippedNode] = Field(default_factory=list)
    max_seconds: int = Field(
        description="Expected upper bound for the whole job, without rate limit waits"
    )


class ProbeItem(BaseModel):
    node: str
    name: str | None = None
    outcome: ItemOutcome
    error_reason: str | None = None
    sent_at: datetime | None = None
    waited_seconds: float | None = Field(default=None, description=WAITED_DESCRIPTION)
    elapsed_seconds: float | None = Field(default=None, description=ELAPSED_DESCRIPTION)
    hops_towards: int | None = None
    hops_back: int | None = None
    weakest_snr_db: float | None = None
    towards: list[RouteHop] | None = None
    back: list[RouteHop] | None = None
    metrics: dict[str, Any] | None = None
    attempts: int | None = Field(default=None, description="Read-back jobs: reads sent so far")
    verified: bool | None = Field(
        default=None,
        description=(
            "Read-back jobs: whether the node holds the written values; null until it answers"
        ),
    )
    mismatched_fields: list[str] | None = Field(
        default=None, description="Read-back jobs: fields holding another value than written"
    )


class ProbeJobCounts(BaseModel):
    received: int = 0
    failed: int = 0
    no_response: int = 0
    not_sent: int = 0
    pending: int = 0


class ProbeJobStatus(BaseModel):
    job_id: str
    gateway: str
    operation: JobOperation
    telemetry_type: TelemetryType | None = None
    readback: str | None = Field(
        default=None, description="Read-back jobs: what is read, for example config.lora"
    )
    state: JobState
    detail: str | None = None
    created_at: datetime
    finished_at: datetime | None = None
    nodes: int
    counts: ProbeJobCounts
    results: list[ProbeItem] | None = None


class ProbeJobList(BaseModel):
    jobs: list[ProbeJobStatus]


class ProbeCancelResult(BaseModel):
    job_id: str
    state: JobState
    cancelled: bool = Field(description="False when the job had already ended")
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class ReadbackAttempt:
    outcome: Literal["received", "failed", "no_response"]
    sent_at: int
    elapsed_seconds: float
    error_reason: str | None = None
    verified: bool | None = None
    mismatched_fields: list[str] = field(default_factory=list)
    final: bool = False
    """No point in trying again, for example the node refused this gateway."""


@dataclass(frozen=True, slots=True)
class ReadbackPlan:
    gateway: str
    node_num: int
    node_id: str
    node_name: str | None
    reads: str
    """What is read, for example config.lora; shown in the job status."""
    expected: dict[str, Any]
    """Dotted paths and the values the node should hold, secrets as fingerprints."""
    attempt: Callable[[], Awaitable[ReadbackAttempt]]
    delay_seconds: float
    attempts: int
    spacing_seconds: float
    timeout_seconds: int
    principal: str | None


@dataclass
class _Job:
    record: ProbeJobRecord
    readback: ReadbackPlan | None = None
    cancel_reason: str | None = None
    # Open while the job waits for its turn to send; cancelling it stops the wait.
    waiting: anyio.CancelScope | None = None
    finished: anyio.Event = field(default_factory=anyio.Event)

    def cancel(self, reason: str) -> None:
        if self.cancel_reason is None:
            self.cancel_reason = reason
        if self.waiting is not None:
            self.waiting.cancel()


class ProbeJobService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusLookup,
        database: Database,
        diagnostics: DiagnosticsService,
        audit: AuditLog,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._database = database
        self._diagnostics = diagnostics
        self._audit = audit
        self._clock = clock
        self._running: dict[str, _Job] = {}
        self._readbacks: dict[str, _Job] = {}
        # Held from the check for a running job until the new one is registered.
        self._starting = anyio.Lock()
        self._send, self._receive = anyio.create_memory_object_stream[_Job](JOB_BUFFER)

    async def restore(self) -> None:
        now = int(self._clock())
        cut = await self._database.run(lambda conn: interrupt_running_probe_jobs(conn, now))
        if cut:
            logger.info("marked %d probe jobs cut off by the last shutdown as interrupted", cut)

    async def run(self) -> None:
        async with self._receive, anyio.create_task_group() as tg:
            async for job in self._receive:
                tg.start_soon(self._execute, job)

    async def forget_gateway(self, gateway_id: str) -> None:
        job = self._running.get(gateway_id)
        if job is not None:
            job.cancel("the gateway was removed")
        for readback in list(self._readbacks.values()):
            if readback.record.gateway_id == gateway_id:
                readback.cancel("the gateway was removed")

    async def start_readback(self, plan: ReadbackPlan) -> str:
        """Start a read-back job and return its id; the caller audits the write it follows."""
        record = ProbeJobRecord(
            id=secrets.token_hex(6),
            gateway_id=plan.gateway,
            operation="remote_readback",
            timeout_seconds=plan.timeout_seconds,
            nodes=[{"num": plan.node_num, "id": plan.node_id, "name": plan.node_name}],
            state="running",
            principal=plan.principal,
            created_at=int(self._clock()),
            readback={"reads": plan.reads, "expected": plan.expected},
        )
        await self._database.run(lambda conn: insert_probe_job(conn, record))
        job = _Job(record, readback=plan)
        self._readbacks[record.id] = job
        self._send.send_nowait(job)
        return record.id

    # --- tools ---------------------------------------------------------------

    async def start(
        self,
        gateway: str,
        operation: ProbeOperation,
        *,
        nodes: list[str] | None = None,
        watched: bool = False,
        telemetry_type: TelemetryType = "device",
        timeout_seconds: int,
        principal: str | None = None,
    ) -> ProbeStartResult:
        parameters: dict[str, Any] = {
            "operation": operation,
            "nodes": nodes,
            "watched": watched,
            "timeout_seconds": timeout_seconds,
        }
        if operation == "telemetry":
            parameters["telemetry_type"] = telemetry_type
        async with self._starting:
            try:
                targets, skipped = await self._plan(gateway, nodes, watched)
            except ToolFailure as failure:
                await self._audit.record(
                    action="probe_start",
                    principal=principal,
                    gateway_id=gateway,
                    parameters=parameters,
                    outcome="rejected",
                    detail=str(failure),
                )
                raise
            record = ProbeJobRecord(
                id=secrets.token_hex(6),
                gateway_id=gateway,
                operation=operation,
                telemetry_type=telemetry_type if operation == "telemetry" else None,
                timeout_seconds=timeout_seconds,
                nodes=targets,
                state="running",
                principal=principal,
                created_at=int(self._clock()),
            )
            await self._database.run(lambda conn: insert_probe_job(conn, record))
            job = _Job(record)
            self._running[gateway] = job
        # Audit before queueing, so the job's own traceroute and telemetry
        # entries never precede the probe_start that caused them. The job is
        # queued even if the call is cancelled meanwhile, since it is already
        # registered as the gateway's running job.
        try:
            await self._audit.record(
                action="probe_start",
                principal=principal,
                gateway_id=gateway,
                parameters=parameters,
                outcome="success",
                detail=f"job {record.id}, {len(targets)} nodes",
            )
        finally:
            self._send.send_nowait(job)
        spacing = COOLDOWN_SECONDS[operation] + MARGIN_SECONDS
        return ProbeStartResult(
            job_id=record.id,
            gateway=gateway,
            operation=operation,
            state="running",
            nodes=len(targets),
            skipped=skipped,
            # Sends are at least `spacing` apart and each waits up to the timeout.
            max_seconds=int(len(targets) * max(timeout_seconds, spacing) + timeout_seconds),
        )

    async def status(self, job_id: str, *, detail: Literal["compact", "full"]) -> ProbeJobStatus:
        record = await self._database.run(lambda conn: get_probe_job(conn, job_id))
        if record is None:
            raise ToolFailure(
                "job_not_found",
                f"no probe job with id '{job_id}'",
                hint="probe_status without job_id lists the recent jobs.",
            )
        probes = await self._database.run(lambda conn: job_probes(conn, job_id))
        return _job_status(record, probes, detail=detail)

    async def recent(self, gateway: str | None, *, limit: int) -> ProbeJobList:
        if gateway is not None:
            lookup_status(self._statuses, gateway)
        records = await self._database.run(
            lambda conn: list_probe_jobs(conn, gateway_id=gateway, limit=limit)
        )
        jobs = []
        for record in records:
            probes = await self._database.run(lambda conn, r=record: job_probes(conn, r.id))
            jobs.append(_job_status(record, probes, detail=None))
        return ProbeJobList(jobs=jobs)

    async def cancel(self, job_id: str, *, principal: str | None = None) -> ProbeCancelResult:
        job = self._readbacks.get(job_id) or next(
            (j for j in self._running.values() if j.record.id == job_id), None
        )
        if job is None:
            record = await self._database.run(lambda conn: get_probe_job(conn, job_id))
            if record is None:
                raise ToolFailure(
                    "job_not_found",
                    f"no probe job with id '{job_id}'",
                    hint="probe_status without job_id lists the recent jobs.",
                )
            return ProbeCancelResult(
                job_id=job_id, state=_state(record.state), cancelled=False, detail=record.detail
            )
        job.cancel("cancelled by request")
        # A request already handed to the gateway is waited for, so its answer is kept.
        with anyio.move_on_after(job.record.timeout_seconds + 30):
            await job.finished.wait()
        await self._audit.record(
            action="probe_cancel",
            principal=principal,
            gateway_id=job.record.gateway_id,
            target=job_id,
            outcome="success",
        )
        record = await self._database.run(lambda conn: get_probe_job(conn, job_id))
        state = "cancelled" if record is None else _state(record.state)
        return ProbeCancelResult(
            job_id=job_id, state=state, cancelled=True, detail=job.cancel_reason
        )

    # --- internals -------------------------------------------------------------

    async def _plan(
        self, gateway: str, refs: list[str] | None, watched: bool
    ) -> tuple[list[dict[str, Any]], list[SkippedNode]]:
        if (refs is None) == (not watched):
            raise ToolFailure(
                "invalid_argument",
                "give either nodes or watched=true",
                hint="nodes lists the targets; watched=true probes the gateway's watch list.",
            )
        ensure_writable(lookup_status(self._statuses, gateway))
        running = self._running.get(gateway)
        if running is not None:
            raise ToolFailure(
                "job_running",
                f"probe job {running.record.id} is still running on gateway '{gateway}'",
                hint=(
                    f"Follow it with probe_status job_id={running.record.id}, or stop it "
                    "with probe_cancel before starting another."
                ),
            )
        nodes, own_num = await call_gateway(self._caller, gateway, snapshot_nodes)
        by_num = {int(n["num"]): n for n in nodes.values() if "num" in n}
        targets: list[dict[str, Any]] = []
        skipped: list[SkippedNode] = []
        if refs is not None:
            found = [resolve_node(nodes, ref) for ref in refs]
        else:
            entries = await self._database.run(
                lambda conn: list_watch_entries(conn, gateway_id=gateway)
            )
            found = []
            for entry in entries:
                if entry.node_num in by_num:
                    found.append(by_num[entry.node_num])
                else:
                    skipped.append(
                        SkippedNode(
                            node=entry.node_id,
                            name=entry.long_name,
                            reason="not in the gateway's NodeDB",
                        )
                    )
        seen: set[int] = set()
        for raw in found:
            num = int(raw["num"])
            name = (raw.get("user") or {}).get("longName")
            if num == own_num:
                skipped.append(SkippedNode(node=_id(num), name=name, reason="the gateway itself"))
            elif num not in seen:
                seen.add(num)
                targets.append({"num": num, "id": _id(num), "name": name})
        if not targets:
            raise ToolFailure(
                "invalid_argument",
                "no node to probe",
                hint="The watch list is empty or none of its nodes is in the NodeDB."
                if watched
                else "List nodes other than the gateway itself.",
            )
        if len(targets) > MAX_JOB_NODES:
            raise ToolFailure(
                "invalid_argument",
                f"{len(targets)} nodes; a job probes at most {MAX_JOB_NODES}",
                hint="Split the nodes over several jobs, one after another.",
            )
        return targets, skipped

    async def _execute(self, job: _Job) -> None:
        record = job.record
        state: JobState = "done"
        try:
            if job.readback is not None:
                await self._read_back(job, job.readback)
                if job.cancel_reason is not None:
                    state = "cancelled"
            for target in record.nodes if job.readback is None else ():
                if job.cancel_reason is not None:
                    state = "cancelled"
                    break
                await self._probe(job, target)
        except anyio.get_cancelled_exc_class():
            state = "interrupted"
            job.cancel_reason = "the service stopped while the job was running"
            raise
        except Exception:
            logger.exception("probe job %s failed", record.id)
            state = "cancelled"
            job.cancel_reason = job.cancel_reason or "internal error, see the service log"
        finally:
            with anyio.CancelScope(shield=True):
                if state == "done" and job.cancel_reason is not None:
                    # Cancelled while its last request was in flight.
                    state = "cancelled"
                now = int(self._clock())
                try:
                    await self._database.run(
                        lambda conn: finish_probe_job(
                            conn, record.id, state, now, job.cancel_reason
                        )
                    )
                finally:
                    if self._running.get(record.gateway_id) is job:
                        del self._running[record.gateway_id]
                    self._readbacks.pop(record.id, None)
                    job.finished.set()

    async def _read_back(self, job: _Job, plan: ReadbackPlan) -> None:
        record = job.record
        for number in range(plan.attempts):
            attempt: ReadbackAttempt | None = None
            with anyio.CancelScope() as scope:
                job.waiting = scope
                await anyio.sleep(plan.delay_seconds if number == 0 else plan.spacing_seconds)
                attempt = await plan.attempt()
            job.waiting = None
            if attempt is None or job.cancel_reason is not None:
                return
            await self._database.run(
                lambda conn, a=attempt: insert_probe(
                    conn,
                    ProbeRecord(
                        gateway_id=record.gateway_id,
                        node_num=plan.node_num,
                        node_id=plan.node_id,
                        operation=record.operation,
                        job_id=record.id,
                        principal=record.principal,
                        sent_at=a.sent_at,
                        finished_at=int(self._clock()),
                        outcome=a.outcome,
                        error_reason=a.error_reason,
                        elapsed_seconds=a.elapsed_seconds,
                        result=None
                        if a.verified is None
                        else {"verified": a.verified, "mismatched_fields": a.mismatched_fields},
                    ),
                )
            )
            if attempt.outcome == "received" or attempt.final:
                return

    async def _probe(self, job: _Job, target: dict[str, Any]) -> None:
        record = job.record

        def committed() -> None:
            job.waiting = None

        context = JobContext(job_id=record.id, on_commit=committed)
        request: Callable[[], Awaitable[object]]
        if record.operation == "traceroute":

            def request() -> Awaitable[object]:
                return self._diagnostics.traceroute(
                    record.gateway_id,
                    target["id"],
                    timeout_seconds=record.timeout_seconds,
                    principal=record.principal,
                    job=context,
                )
        else:

            def request() -> Awaitable[object]:
                return self._diagnostics.request_telemetry(
                    record.gateway_id,
                    target["id"],
                    telemetry_type=record.telemetry_type or "device",  # pyright: ignore[reportArgumentType]
                    timeout_seconds=record.timeout_seconds,
                    principal=record.principal,
                    job=context,
                )

        failure: str | None = None
        with anyio.CancelScope() as scope:
            job.waiting = scope
            try:
                await request()
            except ToolFailure as error:
                failure = error.code
        job.waiting = None
        if scope.cancelled_caught:
            failure = "cancelled"
        if failure is not None:
            now = int(self._clock())
            await self._database.run(
                lambda conn: insert_probe(
                    conn,
                    ProbeRecord(
                        gateway_id=record.gateway_id,
                        node_num=int(target["num"]),
                        node_id=str(target["id"]),
                        operation=record.operation,
                        telemetry_type=record.telemetry_type,
                        job_id=record.id,
                        principal=record.principal,
                        sent_at=now,
                        finished_at=now,
                        outcome="not_sent",
                        error_reason=failure,
                    ),
                )
            )


def _job_status(
    record: ProbeJobRecord,
    probes: list[ProbeRecord],
    *,
    detail: Literal["compact", "full"] | None,
) -> ProbeJobStatus:
    # A read-back job reads one node several times; its latest attempt counts.
    by_num = {p.node_num: p for p in probes}
    tries: dict[int, int] = {}
    for probe in probes:
        tries[probe.node_num] = tries.get(probe.node_num, 0) + 1
    readback = record.operation == "remote_readback"
    state = _state(record.state)
    counts = ProbeJobCounts()
    items: list[ProbeItem] = []
    for target in record.nodes:
        probe = by_num.get(int(target["num"]))
        item = _item(target, probe, state, full=detail == "full")
        if readback:
            item.attempts = tries.get(int(target["num"]), 0)
        setattr(counts, item.outcome, getattr(counts, item.outcome) + 1)
        items.append(item)
    return ProbeJobStatus(
        job_id=record.id,
        gateway=record.gateway_id,
        operation=record.operation,  # pyright: ignore[reportArgumentType]
        telemetry_type=record.telemetry_type,  # pyright: ignore[reportArgumentType]
        readback=(record.readback or {}).get("reads"),
        state=state,
        detail=record.detail,
        created_at=_moment(record.created_at),
        finished_at=None if record.finished_at is None else _moment(record.finished_at),
        nodes=len(record.nodes),
        counts=counts,
        results=None if detail is None else items,
    )


def _item(
    target: dict[str, Any], probe: ProbeRecord | None, state: JobState, *, full: bool
) -> ProbeItem:
    if probe is None:
        return ProbeItem(
            node=target["id"],
            name=target.get("name"),
            outcome="pending" if state == "running" else "not_sent",
            error_reason=None if state == "running" else f"job {state}",
        )
    result = probe.result or {}

    def hops(key: str) -> list[RouteHop] | None:
        value = result.get(key)
        return None if not full or value is None else [RouteHop(**hop) for hop in value]

    return ProbeItem(
        node=probe.node_id,
        name=target.get("name"),
        outcome=probe.outcome,  # pyright: ignore[reportArgumentType]
        error_reason=probe.error_reason,
        sent_at=None if probe.outcome == "not_sent" else _moment(probe.sent_at),
        waited_seconds=probe.waited_seconds,
        elapsed_seconds=probe.elapsed_seconds,
        hops_towards=probe.hops_towards,
        hops_back=probe.hops_back,
        weakest_snr_db=probe.weakest_snr,
        towards=hops("towards"),
        back=hops("back"),
        metrics=result.get("metrics") if full else None,
        verified=result.get("verified"),
        mismatched_fields=result.get("mismatched_fields"),
    )


def _state(value: str) -> JobState:
    if value in ("running", "done", "cancelled", "interrupted"):
        return value  # pyright: ignore[reportReturnType]
    return "interrupted"


def _moment(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, UTC)


def _id(num: int) -> str:
    return f"!{num:08x}"
