"""The common path for operations that change a node.

Every write goes through the same sequence so no tool can skip a step:
look up the gateway, refuse read-only gateways, compute the planned change
against current values, stop if nothing would change, require a
confirmation code for dangerous operations, apply, and audit the outcome.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.confirmation import ConfirmationStore
from mesh_node_mcp.safety.diff import FieldChange
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import GatewayStatusLookup, lookup_status
from mesh_node_mcp.services.audit import AuditLog


class OperationStatus(StrEnum):
    APPLIED = "applied"
    NO_CHANGE = "no_change"
    CONFIRMATION_REQUIRED = "confirmation_required"


class OperationResult(BaseModel):
    gateway: str
    action: str
    risk: Risk = Field(description="Risk of this particular change")
    status: OperationStatus = Field(
        description=(
            "applied: the change was made; no_change: current values already match; "
            "confirmation_required: nothing was changed yet, see next_step"
        )
    )
    summary: str
    changes: list[FieldChange] = Field(description="Values that change, current and new")
    warnings: list[str] = Field(
        default_factory=list, description="Side effects to tell the user about"
    )
    confirmation_code: str | None = None
    expires_in_seconds: int | None = None
    next_step: str | None = None
    detail: dict[str, Any] | None = None


@dataclass
class OperationPlan:
    summary: str
    changes: list[FieldChange] = field(default_factory=list)
    # Actions such as reboot have no field changes but must still run.
    is_action: bool = False
    # Risk of this particular change when lower than the tool's declared risk, for
    # tools where only some fields are dangerous. None means the declared risk.
    risk: Risk | None = None
    warnings: list[str] = field(default_factory=list)


type Planner = Callable[[], Awaitable[OperationPlan]]
type Applier = Callable[[OperationPlan], Awaitable[dict[str, Any] | None]]


class OperationRunner:
    def __init__(
        self,
        statuses: GatewayStatusLookup,
        confirmations: ConfirmationStore,
        audit: AuditLog,
    ) -> None:
        self._statuses = statuses
        self._confirmations = confirmations
        self._audit = audit

    async def run(
        self,
        *,
        action: str,
        risk: Risk,
        gateway: str,
        parameters: dict[str, Any],
        principal: str | None,
        confirmation_code: str | None,
        plan: Planner,
        apply: Applier,
        target: str | None = None,
        audit_parameters: dict[str, Any] | None = None,
        check_writable: bool = True,
    ) -> OperationResult:
        """Run one change.

        `parameters` bind the confirmation code and must contain every argument
        that affects the change. `audit_parameters` replaces them in the audit
        log when they include secrets. `check_writable` is off only for
        operations that manage the service itself rather than a node.
        """
        if risk is Risk.READ:
            raise ValueError("read operations do not go through the operation runner")

        async def audit(outcome: Any, detail: str) -> None:
            await self._audit.record(
                action=action,
                principal=principal,
                gateway_id=gateway,
                target=target,
                parameters=parameters if audit_parameters is None else audit_parameters,
                outcome=outcome,
                detail=detail,
            )

        try:
            if check_writable:
                ensure_writable(lookup_status(self._statuses, gateway))
            planned = await plan()
            effective = _effective_risk(risk, planned.risk)
            if not planned.changes and not planned.is_action:
                return OperationResult(
                    gateway=gateway,
                    action=action,
                    risk=effective,
                    status=OperationStatus.NO_CHANGE,
                    summary=planned.summary,
                    changes=[],
                )
            # The approval covers the change as previewed: if the node's current
            # values move between the two calls, the code no longer matches.
            binding = {
                "arguments": parameters,
                "changes": [change.model_dump(mode="json") for change in planned.changes],
            }
            if effective is Risk.DANGEROUS:
                if confirmation_code is None:
                    challenge = self._confirmations.issue(
                        principal=principal, action=action, gateway=gateway, parameters=binding
                    )
                    return OperationResult(
                        gateway=gateway,
                        action=action,
                        risk=effective,
                        status=OperationStatus.CONFIRMATION_REQUIRED,
                        summary=planned.summary,
                        changes=planned.changes,
                        warnings=planned.warnings,
                        confirmation_code=challenge.code,
                        expires_in_seconds=challenge.expires_in_seconds,
                        next_step=(
                            "Show this summary and the changes to the user. Only if they "
                            f"approve, call {action} again with the same arguments and "
                            "confirmation_code."
                        ),
                    )
                self._confirmations.consume(
                    confirmation_code,
                    principal=principal,
                    action=action,
                    gateway=gateway,
                    parameters=binding,
                )
            detail = await apply(planned)
        except ToolFailure as failure:
            outcome = "failure" if failure.code == "gateway_timeout" else "rejected"
            await audit(outcome, str(failure))
            raise
        except Exception as exc:
            await audit("failure", f"{type(exc).__name__}: {exc}")
            raise

        await audit("success", planned.summary)
        return OperationResult(
            gateway=gateway,
            action=action,
            risk=effective,
            status=OperationStatus.APPLIED,
            summary=planned.summary,
            changes=planned.changes,
            warnings=planned.warnings,
            detail=detail,
        )


_RISK_ORDER = (Risk.READ, Risk.WRITE, Risk.DANGEROUS)


def _effective_risk(declared: Risk, planned: Risk | None) -> Risk:
    if planned is None:
        return declared
    if _RISK_ORDER.index(planned) > _RISK_ORDER.index(declared):
        raise ValueError(f"planned risk {planned} exceeds the declared risk {declared}")
    if planned is Risk.READ:
        raise ValueError("a change cannot have read risk")
    return planned
