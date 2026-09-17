from __future__ import annotations

from enum import StrEnum

from mcp.types import ToolAnnotations


class Risk(StrEnum):
    """How much harm a tool can do; decides annotations, visibility and confirmation.

    READ      reads state; never refused.
    WRITE     changes node state or transmits on the mesh; refused on read-only gateways.
    DANGEROUS can cut a node off the mesh or lose data (reboot, factory reset, radio or
              key changes); additionally requires a confirmation code from a preview call.
    """

    READ = "read"
    WRITE = "write"
    DANGEROUS = "dangerous"


RISK_LABEL = {
    Risk.READ: "Risk: read-only.",
    Risk.WRITE: "Risk: write.",
    Risk.DANGEROUS: "Risk: dangerous.",
}


def annotations_for(risk: Risk) -> ToolAnnotations:
    if risk is Risk.READ:
        return ToolAnnotations(read_only_hint=True, idempotent_hint=True, open_world_hint=False)
    return ToolAnnotations(
        read_only_hint=False,
        destructive_hint=risk is Risk.DANGEROUS,
        idempotent_hint=False,
        open_world_hint=True,
    )
