from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.diagnostics import DEFAULT_REPLY_TIMEOUT_SECONDS
from mesh_node_mcp.services.probes import (
    MAX_JOB_NODES,
    ProbeCancelResult,
    ProbeJobList,
    ProbeJobService,
    ProbeStartResult,
)

PROBE_START_DESCRIPTION = f"""\
Start a background job that sends a traceroute or a telemetry request to each of
several nodes through one gateway, and return its job_id at once. Follow it with
probe_status; the job keeps running if the client disconnects.

Give either `nodes` (up to {MAX_JOB_NODES}) or watched=true for the gateway's
watch list; watched nodes missing from the NodeDB and the gateway itself are
listed under `skipped`. Nodes are probed one at a time: the firmware accepts a
traceroute at most every 30 seconds and a telemetry request every 10 seconds,
so a job of n traceroutes takes roughly n x max(32 s, timeout); max_seconds is
an upper estimate. A gateway runs one job at a time; starting another while one
runs fails with job_running and names the running job, so a retried start never
sends a second batch.

Use the traceroute and telemetry_request tools for a single node.

Risk: write. Transmits on the mesh and uses shared airtime; refused on read-only
gateways, shares the per-gateway rate limit (a job waits instead of failing),
and each request is recorded in the audit log.
"""

PROBE_STATUS_DESCRIPTION = """\
Show a probe job's progress and results, or without job_id the recent jobs
(newest first, without per-node results). Either way the jobs are in `jobs`.

state: running, done, cancelled (by probe_cancel or because the gateway was
removed) or interrupted (the service restarted). counts tallies the outcome of
every node: received (answered), failed (the mesh reported an error, see
error_reason), no_response (nothing arrived before the timeout), not_sent (the
request never left the gateway; error_reason is cancelled or an error code
such as gateway_not_connected or node_not_found) and pending (not probed yet).
Results follow the job's node order. waited_seconds is the time a request
waited for the firmware's spacing and elapsed_seconds the time from its send to
the answer or the timeout. For traceroutes, hops_towards and
hops_back count the links each way (back is null when the firmware did not
report the return path) and weakest_snr_db is the lowest link SNR on the route.
detail=full adds the routes hop by hop and the telemetry metrics. Times are UTC.

Read-back jobs (operation remote_readback) are started by remote write tools
whose change restarts the node, and are not counted against probe_start's one
job per gateway. `readback` names what is read; the single result has attempts
(reads sent so far, up to three), verified (whether the node holds the written
values) and mismatched_fields.

Every attempt, including those of the single-shot tools, is kept for
storage.probe_retention_days; watch_list reports traceroute success per node
from them.

Risk: read-only. Does not transmit on the mesh.
"""

PROBE_CANCEL_DESCRIPTION = """\
Stop a running probe job, including a read-back job. Nodes not yet probed are
reported as not_sent with error_reason cancelled. A request already sent is
waited for, up to its timeout, so its answer is kept; the call returns once the
job has stopped.
Cancelling a job that already ended changes nothing and reports cancelled=false.

Risk: write. Changes what the service does; recorded in the audit log. Does not
transmit on the mesh.
"""

PROBE_START = ToolSpec(
    name="probe_start",
    title="Start a probe job",
    description=PROBE_START_DESCRIPTION,
    risk=Risk.WRITE,
)

PROBE_STATUS = ToolSpec(
    name="probe_status",
    title="Show probe jobs",
    description=PROBE_STATUS_DESCRIPTION,
    risk=Risk.READ,
)

PROBE_CANCEL = ToolSpec(
    name="probe_cancel",
    title="Cancel a probe job",
    description=PROBE_CANCEL_DESCRIPTION,
    risk=Risk.WRITE,
)

SPECS = (PROBE_START, PROBE_STATUS, PROBE_CANCEL)

JobIdArg = Annotated[str, Field(description="Job id returned by probe_start")]


def register(tools: ToolRegistrar, service: ProbeJobService) -> None:
    @tools.tool(PROBE_START)
    async def probe_start(
        gateway: GatewayArg,
        operation: Annotated[
            Literal["traceroute", "telemetry"], Field(description="What to send to each node")
        ],
        ctx: Context,
        nodes: Annotated[
            list[str] | None,
            Field(
                min_length=1,
                max_length=MAX_JOB_NODES,
                description="Target nodes: ids such as !a1b2c3d4, hex, numbers or exact names",
            ),
        ] = None,
        watched: Annotated[
            bool, Field(description="Probe every node on the gateway's watch list")
        ] = False,
        telemetry_type: Annotated[
            Literal["device", "environment", "air_quality", "power", "local_stats"],
            Field(description="Kind of telemetry to request; only for operation telemetry"),
        ] = "device",
        timeout_seconds: Annotated[
            int, Field(ge=10, le=300, description="How long to wait for each answer")
        ] = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> ProbeStartResult:
        with reported_failures():
            return await service.start(
                gateway,
                operation,
                nodes=nodes,
                watched=watched,
                telemetry_type=telemetry_type,
                timeout_seconds=timeout_seconds,
                principal=principal_of(ctx),
            )

    @tools.tool(PROBE_STATUS)
    async def probe_status(
        job_id: Annotated[
            str | None, Field(description="Job to show; omit to list the recent jobs")
        ] = None,
        gateway: Annotated[
            str | None, Field(description="Without job_id: only this gateway's jobs")
        ] = None,
        detail: Annotated[
            Literal["compact", "full"],
            Field(description="full adds routes hop by hop and telemetry metrics"),
        ] = "compact",
        limit: Annotated[
            int, Field(ge=1, le=50, description="Without job_id: how many recent jobs")
        ] = 10,
    ) -> ProbeJobList:
        with reported_failures():
            if job_id is None:
                return await service.recent(gateway, limit=limit)
            return ProbeJobList(jobs=[await service.status(job_id, detail=detail)])

    @tools.tool(PROBE_CANCEL)
    async def probe_cancel(job_id: JobIdArg, ctx: Context) -> ProbeCancelResult:
        with reported_failures():
            return await service.cancel(job_id, principal=principal_of(ctx))
