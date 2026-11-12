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
from mesh_node_mcp.services.device_actions import ConnectionStatusResult
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.remote import (
    RemoteAdminKeyInfo,
    RemoteConfigResult,
    RemoteFavoriteListResult,
    RemoteNodeListResult,
    RemoteProbeResult,
    RemoteService,
)

REMOTE_NOTE = """\
Remote nodes are reached over LoRa: the gateway sends a PKI encrypted admin
message, and the node only accepts it when the gateway's public key is one of
its admin keys (remote_admin_key_info explains the setup). Answers over several
hops often take 30 seconds or more; the service waits up to the configured
reply timeout (90 seconds by default) per request. Only the reads that prepare
a write are sent once more when nothing comes back."""

TRANSMIT_RISK = """\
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

{REMOTE_NOTE}

{TRANSMIT_RISK}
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

{REMOTE_NOTE}

{TRANSMIT_RISK}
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

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_FAVORITE_LIST_DESCRIPTION = """\
Show a remote node's favorites as far as this service knows them. Remote nodes
cannot be asked for their NodeDB, so this is a shadow list: a snapshot of the
node's own NodeDB taken while it was directly connected to this service, plus
changes made through remote_node_set_favorite, remote_node_remove and
remote_node_add. Each entry states its source and
whether the node confirmed it; changes made any other way, for example in the
phone app, are not reflected.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

COMMAND_NOTE = """\
Before the first command, and again once its session passkey is two minutes
old, the service asks the node for its device metadata, so a call can take two
round trips; it refuses nodes on firmware older than 2.7.15.

Nodes never acknowledge a command they carried out; only refusals come back.
So the call waits for a refusal for the configured command wait (30 seconds by
default), then reports the command as sent with remote_acknowledged false. That
is the normal outcome, not an error."""

REMOTE_NODE_REMOVE_DESCRIPTION = f"""\
Delete one node from a remote node's NodeDB, through a gateway, together with
its favorite mark and stored public key there. The node is added again once
the remote node hears it, so this clears a stale entry, for example an outdated
public key that makes the two nodes unable to read each other's encrypted
messages. Removing the remote node itself or this gateway is refused: without
the gateway's key the remote node cannot read further admin commands.

Remote NodeDBs cannot be read, so the command is always sent and nothing tells
whether the node was there. A favorite in the shadow list (remote_favorite_list)
is recorded as removed.

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_NODE_ADD_DESCRIPTION = f"""\
Add a node to a remote node's NodeDB, or replace the stored entry, through a
gateway: names, hardware model, role and public key, so the remote node can
exchange encrypted direct messages with it before hearing its NodeInfo. Give
either `contact_url` (a contact link https://meshtastic.org/v/#...) or
`node_id` with fields; with node_id, fields left out are taken from this
gateway's own NodeDB entry for that node. Adding this gateway gives the remote
node the gateway's current public key.

The firmware replaces the stored entry as a whole and marks the node as
favorite, which the shadow list records (not on a CLIENT_BASE node, and not
with `ignored`, which drops the key). It silently ignores the command when it
holds a manually verified key that differs, unless `manually_verified` is true.
A wrong public key stays until the entry is removed with remote_node_remove.

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_NODE_SET_TIME_DESCRIPTION = f"""\
Set a remote node's clock to this service's time, through a gateway. Nodes
without GPS or network time start without a correct clock, which skews the
timestamps on their messages, telemetry and positions. The time is taken right
before the command is sent; the LoRa delivery delay is not compensated.

The node takes the time unless its clock already has NTP or GPS quality and was
set within the last 30 minutes, and never takes a time before its firmware
build date; nothing tells which happened.

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_NODE_CONNECTION_STATUS_DESCRIPTION = f"""\
Ask a remote node through a gateway for the status of its own links: Wi-Fi
(SSID, IP address, RSSI), Ethernet, Bluetooth and serial, and whether it is
connected to an MQTT or syslog server. Only interfaces the hardware has are
listed. The Bluetooth pairing PIN is redacted. Allowed on any firmware the node
answers on.

{REMOTE_NOTE}

{TRANSMIT_RISK}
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
REMOTE_NODE_REMOVE = ToolSpec(
    name="remote_node_remove",
    title="Remove a node from a remote NodeDB",
    description=REMOTE_NODE_REMOVE_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_ADD = ToolSpec(
    name="remote_node_add",
    title="Add a node to a remote NodeDB",
    description=REMOTE_NODE_ADD_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_SET_TIME = ToolSpec(
    name="remote_node_set_time",
    title="Set a remote node's clock",
    description=REMOTE_NODE_SET_TIME_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_CONNECTION_STATUS = ToolSpec(
    name="remote_node_connection_status",
    title="Show a remote node's connection status",
    description=REMOTE_NODE_CONNECTION_STATUS_DESCRIPTION,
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
    REMOTE_NODE_REMOVE,
    REMOTE_NODE_ADD,
    REMOTE_NODE_SET_TIME,
    REMOTE_NODE_CONNECTION_STATUS,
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

    @tools.tool(REMOTE_NODE_REMOVE)
    async def remote_node_remove(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        remove_node: Annotated[
            str,
            Field(
                description=(
                    "Node to delete from the remote node's NodeDB: id such as !a1b2c3d4, "
                    "hex, number or exact name"
                )
            ),
        ],
        ctx: Context,
    ) -> OperationResult:
        with reported_failures():
            return await service.remove_node(
                gateway, node, remove_node, principal=principal_of(ctx)
            )

    @tools.tool(REMOTE_NODE_ADD)
    async def remote_node_add(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ctx: Context,
        node_id: Annotated[
            str | None,
            Field(description="Node to add: id such as !a1b2c3d4, 8-digit hex or decimal number"),
        ] = None,
        contact_url: Annotated[
            str | None,
            Field(description="Contact link https://meshtastic.org/v/#...; give nothing else"),
        ] = None,
        long_name: Annotated[
            str | None, Field(description="Long name, up to 39 UTF-8 bytes")
        ] = None,
        short_name: Annotated[
            str | None, Field(description="Short name, up to 4 UTF-8 bytes")
        ] = None,
        public_key: Annotated[
            str | None, Field(description="The node's 32-byte public key in base64")
        ] = None,
        hw_model: Annotated[
            str | None, Field(description="Hardware model enum name, for example HELTEC_V3")
        ] = None,
        role: Annotated[
            str | None, Field(description="Device role enum name, for example CLIENT or ROUTER")
        ] = None,
        ignored: Annotated[
            bool, Field(description="Add the node as ignored; its public key is dropped")
        ] = False,
        manually_verified: Annotated[
            bool, Field(description="Mark the public key as checked with the node's owner")
        ] = False,
    ) -> OperationResult:
        with reported_failures():
            return await service.add_node(
                gateway,
                node,
                node_id=node_id,
                contact_url=contact_url,
                long_name=long_name,
                short_name=short_name,
                public_key=public_key,
                hw_model=hw_model,
                role=role,
                ignored=ignored,
                manually_verified=manually_verified,
                principal=principal_of(ctx),
            )

    @tools.tool(REMOTE_NODE_SET_TIME)
    async def remote_node_set_time(
        gateway: GatewayArg, node: RemoteNodeArg, ctx: Context
    ) -> OperationResult:
        with reported_failures():
            return await service.set_time(gateway, node, principal=principal_of(ctx))

    @tools.tool(REMOTE_NODE_CONNECTION_STATUS)
    async def remote_node_connection_status(
        gateway: GatewayArg, node: RemoteNodeArg, ctx: Context
    ) -> ConnectionStatusResult:
        with reported_failures():
            return await service.connection_status(gateway, node, principal=principal_of(ctx))

    @tools.tool(REMOTE_FAVORITE_LIST)
    async def remote_favorite_list(
        gateway: GatewayArg, node: RemoteNodeArg
    ) -> RemoteFavoriteListResult:
        with reported_failures():
            return await service.list_favorites(gateway, node)
