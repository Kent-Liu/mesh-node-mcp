from __future__ import annotations

from typing import Annotated

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.backups import CONFIG_TYPES, MODULE_TYPES
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.remote import (
    RemoteAdminKeyInfo,
    RemoteConfigResult,
    RemoteFavoriteListResult,
    RemoteNodeListResult,
    RemoteProbeResult,
    RemoteService,
)

_REMOTE_NOTE = """\
Remote nodes are reached over LoRa: the gateway sends a PKI encrypted admin
message, and the node only accepts it when the gateway's public key is one of
its admin keys (remote_admin_key_info explains the setup). Answers over several
hops often take 30 seconds or more; the service waits up to the configured
reply timeout (90 seconds by default) per request and never resends."""

_TRANSMIT_RISK = """\
Risk: write. Transmits on the mesh and uses shared airtime; rate limited per
gateway, refused on read-only gateways, and recorded in the audit log."""

REMOTE_ADMIN_KEY_INFO_DESCRIPTION = """\
Show the gateway node's public key and how to make a remote node accept admin
commands from this gateway: the key has to be added to the remote node's
security.admin_key on site or over a direct connection, which this service
cannot do over the mesh.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

REMOTE_NODE_PROBE_DESCRIPTION = f"""\
Ask a remote node for its device metadata through a gateway, to check whether
it accepts this gateway's admin key and which firmware it runs. The result is
kept in the list of manageable nodes (remote_node_list). Remote writes need
firmware 2.7.15 or later; older nodes can only be queried.

{_REMOTE_NOTE}

{_TRANSMIT_RISK}
"""

REMOTE_NODE_LIST_DESCRIPTION = """\
List the remote nodes this gateway has probed or administered, with whether
they accept its admin key, their firmware, and when they last answered or
failed. Trust belongs to the gateway's key pair: entries from an earlier key
pair are counted, not listed.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

REMOTE_CONFIG_GET_DESCRIPTION = f"""\
Read one configuration section from a remote node through a gateway, using
Meshtastic protobuf field names and including default values. One section per
call, since each one is a round trip over LoRa.

Radio config sections: {", ".join(CONFIG_TYPES)}.
Module config sections: {", ".join(MODULE_TYPES)}.

Secrets (private key, Wi-Fi password, MQTT password) are replaced with
'{REDACTED}' and listed in `redacted_fields`. Allowed on any firmware the
node answers on.

{_REMOTE_NOTE}

{_TRANSMIT_RISK}
"""

REMOTE_NODE_SET_FAVORITE_DESCRIPTION = f"""\
Mark or unmark a node as favorite in a remote node's NodeDB, through a gateway,
and record it in the shadow list (remote_favorite_list). The command is always
sent, because the shadow list can be out of date.

Before the first command, and again once its session passkey is two minutes
old, the service asks the node for its device metadata, so a call can take two
round trips; it refuses nodes on firmware older than 2.7.15.

Nodes never acknowledge a command they carried out; only refusals come back.
So the call waits for a refusal for the configured command wait (30 seconds by
default), then reports the command as sent with remote_acknowledged false and
records it as unconfirmed. That is the normal outcome, not an error. A refusal
within 5 minutes reverts the shadow list entry.

{_REMOTE_NOTE}

{_TRANSMIT_RISK}
"""

REMOTE_FAVORITE_LIST_DESCRIPTION = """\
Show a remote node's favorites as far as this service knows them. Remote nodes
cannot be asked for their NodeDB, so this is a shadow list: a snapshot of the
node's own NodeDB taken while it was directly connected to this service, plus
changes made through remote_node_set_favorite. Each entry states its source and
whether the node confirmed it; changes made any other way, for example in the
phone app, are not reflected.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

REMOTE_ADMIN_KEY_INFO = ToolSpec(
    name="remote_admin_key_info",
    title="Show the gateway's admin key setup",
    description=REMOTE_ADMIN_KEY_INFO_DESCRIPTION,
    risk=Risk.READ,
)
REMOTE_NODE_PROBE = ToolSpec(
    name="remote_node_probe",
    title="Check a remote node's admin access",
    description=REMOTE_NODE_PROBE_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_LIST = ToolSpec(
    name="remote_node_list",
    title="List manageable remote nodes",
    description=REMOTE_NODE_LIST_DESCRIPTION,
    risk=Risk.READ,
)
REMOTE_CONFIG_GET = ToolSpec(
    name="remote_config_get",
    title="Get a remote node's config section",
    description=REMOTE_CONFIG_GET_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_SET_FAVORITE = ToolSpec(
    name="remote_node_set_favorite",
    title="Set a favorite on a remote node",
    description=REMOTE_NODE_SET_FAVORITE_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_FAVORITE_LIST = ToolSpec(
    name="remote_favorite_list",
    title="Show a remote node's favorites",
    description=REMOTE_FAVORITE_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (
    REMOTE_ADMIN_KEY_INFO,
    REMOTE_NODE_PROBE,
    REMOTE_NODE_LIST,
    REMOTE_CONFIG_GET,
    REMOTE_NODE_SET_FAVORITE,
    REMOTE_FAVORITE_LIST,
)

RemoteNodeArg = Annotated[
    str,
    Field(description="Remote node: id such as !a1b2c3d4, hex, number or exact name"),
]


def register(tools: ToolRegistrar, service: RemoteService) -> None:
    @tools.tool(REMOTE_ADMIN_KEY_INFO)
    async def remote_admin_key_info(gateway: GatewayArg) -> RemoteAdminKeyInfo:
        with reported_failures():
            return await service.admin_key_info(gateway)

    @tools.tool(REMOTE_NODE_PROBE)
    async def remote_node_probe(
        gateway: GatewayArg, node: RemoteNodeArg, ctx: Context
    ) -> RemoteProbeResult:
        with reported_failures():
            return await service.probe(gateway, node, principal=principal_of(ctx))

    @tools.tool(REMOTE_NODE_LIST)
    async def remote_node_list(gateway: GatewayArg) -> RemoteNodeListResult:
        with reported_failures():
            return await service.list_nodes(gateway)

    @tools.tool(REMOTE_CONFIG_GET)
    async def remote_config_get(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ctx: Context,
        section: Annotated[str, Field(description="One section name, for example lora")],
    ) -> RemoteConfigResult:
        with reported_failures():
            return await service.get_config(gateway, node, section, principal=principal_of(ctx))

    @tools.tool(REMOTE_NODE_SET_FAVORITE)
    async def remote_node_set_favorite(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        favorite_node: Annotated[
            str,
            Field(
                description=(
                    "Node to mark or unmark in the remote node's NodeDB: id such as "
                    "!a1b2c3d4, hex, number or exact name"
                )
            ),
        ],
        ctx: Context,
        favorite: Annotated[bool, Field(description="True to mark, false to unmark")] = True,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_favorite(
                gateway, node, favorite_node, favorite=favorite, principal=principal_of(ctx)
            )

    @tools.tool(REMOTE_FAVORITE_LIST)
    async def remote_favorite_list(
        gateway: GatewayArg, node: RemoteNodeArg
    ) -> RemoteFavoriteListResult:
        with reported_failures():
            return await service.list_favorites(gateway, node)
