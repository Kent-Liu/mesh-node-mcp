from __future__ import annotations

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.firmware import MIN_SUPPORTED_FIRMWARE, format_version
from mesh_node_mcp.gateway.models import GatewayStatus, ReadOnlyReason

_REASON_TEXT = {
    ReadOnlyReason.GLOBAL: "the service is configured read-only",
    ReadOnlyReason.GATEWAY_CONFIG: "this gateway is configured read-only",
    ReadOnlyReason.FIRMWARE_UNSUPPORTED: (
        f"the node firmware is older than {format_version(MIN_SUPPORTED_FIRMWARE)}"
    ),
    ReadOnlyReason.FIRMWARE_UNKNOWN: "the node firmware version could not be determined",
}


def ensure_writable(status: GatewayStatus) -> None:
    """Refuse operations that change node state or transmit, for read-only gateways."""
    if not status.read_only:
        return
    reasons = "; ".join(_REASON_TEXT[r] for r in status.read_only_reasons)
    firmware_related = {ReadOnlyReason.FIRMWARE_UNSUPPORTED, ReadOnlyReason.FIRMWARE_UNKNOWN}
    if firmware_related & set(status.read_only_reasons):
        hint = f"Upgrade the node to firmware {format_version(MIN_SUPPORTED_FIRMWARE)} or later."
    else:
        hint = "Only query tools are available; the operator controls this setting."
    raise ToolFailure("read_only", f"gateway '{status.id}' is read-only: {reasons}", hint=hint)
