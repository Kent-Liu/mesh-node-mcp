from __future__ import annotations

from typing import Annotated

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    ConfirmationCodeArg,
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.security_keys import SecurityKeyService

_KEY_NOTE = """\
The key pair encrypts direct messages and identifies the node to nodes that
accept its remote administration. After a change, other nodes use the old
public key until they hear the new node info, and nodes that list the old key
as an admin key must be updated. The private key is never returned; `detail`
shows the public key the node reports afterwards."""

SECURITY_REGENERATE_KEYS_DESCRIPTION = f"""\
Have a gateway node generate a new Curve25519 key pair, as the phone app's
"regenerate keys" does. Refused in licensed (ham) mode and while the LoRa region
is unset, where the firmware does not generate keys.

{_KEY_NOTE}

Risk: dangerous. The first call returns a preview and a confirmation code; show
it to the user and call again with the code only after they approve. Refused on
read-only gateways and recorded in the audit log.
"""

SECURITY_SET_KEYS_DESCRIPTION = f"""\
Put a known key pair on a gateway node, for example the pair it had before a
firmware update reset it. Only the private key is needed: the public key is
computed from it, as the firmware does. If public_key is given it is checked
against the private key and a mismatch is refused. Keys are base64; the
"base64:" prefix of official CLI exports is accepted.

{_KEY_NOTE}

Risk: dangerous. The first call returns a preview and a confirmation code; show
it to the user and call again with the code only after they approve. Refused on
read-only gateways and recorded in the audit log without the private key.
"""

SECURITY_REGENERATE_KEYS = ToolSpec(
    name="security_regenerate_keys",
    title="Regenerate node key pair",
    description=SECURITY_REGENERATE_KEYS_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
SECURITY_SET_KEYS = ToolSpec(
    name="security_set_keys",
    title="Set node key pair",
    description=SECURITY_SET_KEYS_DESCRIPTION,
    risk=Risk.DANGEROUS,
)

SPECS = (SECURITY_REGENERATE_KEYS, SECURITY_SET_KEYS)


def register(tools: ToolRegistrar, service: SecurityKeyService) -> None:
    @tools.tool(SECURITY_REGENERATE_KEYS)
    async def security_regenerate_keys(
        gateway: GatewayArg,
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.regenerate(
                gateway, principal=principal_of(ctx), confirmation_code=confirmation_code
            )

    @tools.tool(SECURITY_SET_KEYS)
    async def security_set_keys(
        gateway: GatewayArg,
        private_key: Annotated[str, Field(description="Private key, 32 bytes in base64")],
        ctx: Context,
        public_key: Annotated[
            str | None,
            Field(
                description="Optional public key in base64, only checked against the private key"
            ),
        ] = None,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_keys(
                gateway,
                private_key,
                public_key=public_key,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )
