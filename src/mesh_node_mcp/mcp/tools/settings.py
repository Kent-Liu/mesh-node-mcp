from __future__ import annotations

from typing import Annotated, Any, Literal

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
from mesh_node_mcp.mcp.tools.nodes import NodeRefArg
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.node_settings import (
    DANGEROUS_CONFIG_FIELDS,
    LINK_CONFIG_FIELDS,
    NodeSettingsService,
)
from mesh_node_mcp.services.operations import OperationResult

_ADMIN_NOTE = """\
Changes are sent to the gateway's own node over its USB/TCP link, not over
LoRa. `detail` tells how many admin commands the node acknowledged."""

NODE_SET_OWNER_DESCRIPTION = f"""\
Set the owner names of a gateway node: long name (up to 39 UTF-8 bytes), short
name (up to 4 bytes, often initials or one emoji) and whether it accepts direct
messages. Omitted fields stay unchanged; `no_change` is returned when the values
already match. The node restarts after an owner change; the gateway reconnects
on its own.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

CONFIG_SET_DESCRIPTION = f"""\
Change fields of one radio config section of a gateway node: device (role,
rebroadcast mode, ...), position (GPS mode, broadcast intervals), power,
network, display, lora (region, preset, hop limit, tx power, ...), bluetooth or
security.

`values` uses Meshtastic protobuf field names and enum names exactly as
config_get returns them, for example section "lora" with
{{"hop_limit": 4}} or section "device" with {{"role": "CLIENT_MUTE"}}. Only the
given fields change. Change the key pair with security_set_keys or
security_regenerate_keys instead.

The result lists each changed field with its current and new value. Most
changes apply at once. Changes that can disconnect the node from the mesh or
from this service need confirmation: first call returns a preview and a
confirmation code; show it to the user and call again with the code after they
approve. These are {", ".join(sorted(DANGEROUS_CONFIG_FIELDS))}; on TCP gateways
also {", ".join(sorted(LINK_CONFIG_FIELDS["tcp"]))}; on serial gateways also
{", ".join(sorted(LINK_CONFIG_FIELDS["serial"]))}.

Many settings make the node restart; the gateway reconnects on its own.

{_ADMIN_NOTE}

Risk: dangerous. Radio, admin-key and link changes need a confirmation code;
refused on read-only gateways and recorded in the audit log.
"""

POSITION_SET_FIXED_DESCRIPTION = f"""\
Give a gateway node a fixed position and stop it using GPS for its location.
The node shares this position with the mesh at its position broadcast interval.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

POSITION_CLEAR_FIXED_DESCRIPTION = f"""\
Remove the fixed position of a gateway node, so it uses GPS (when fitted) or a
connected client's location again.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

NODE_SET_FAVORITE_DESCRIPTION = f"""\
Mark or unmark a node as favorite in a gateway's NodeDB. Favorites are kept
when the NodeDB is full and, on routers, their packets are preferred.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

NODE_SET_IGNORED_DESCRIPTION = f"""\
Ignore or stop ignoring a node on a gateway. The gateway drops packets from an
ignored node, including its messages.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

NODE_REMOVE_DESCRIPTION = f"""\
Delete one node from a gateway's NodeDB, together with its favorite or ignored
mark, its stored public key and its last metrics and position. The gateway
itself cannot be removed. The node is added again as soon as the gateway hears
it, so this clears a stale entry (for example a wrong public key) rather than
blocking the node; use node_set_ignored to block it. Removing the whole NodeDB
is device_nodedb_reset.

The result warns about what is lost, such as a favorite mark or a watched node,
which stays on the watch list.

{_ADMIN_NOTE}

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

NODE_ADD_DESCRIPTION = f"""\
Add a node to a gateway's NodeDB without waiting to hear it, or update the
stored entry: names, hardware model, role and public key. Storing the public key
lets the gateway send encrypted direct messages to the node before its NodeInfo
arrives.

Give either `contact_url`, a contact link such as https://meshtastic.org/v/#...
shared from the Meshtastic app, or `node_id` with the fields to set. With
node_id, fields left out keep the value the gateway already holds. `ignored`
adds the node as ignored, which drops its public key.

The firmware marks the node as favorite so a full NodeDB keeps it (not on a
CLIENT_BASE gateway). It refuses to replace a key marked as manually verified
unless `manually_verified` is true; this tool reports that instead of sending.

Replacing a different public key the gateway already holds needs confirmation:
first call returns a preview and a confirmation code; show it to the user and
call again with the code after they approve. A wrong key stays until the node
is removed with node_remove, because the gateway drops NodeInfo carrying
another key.

{_ADMIN_NOTE}

Risk: dangerous. Replacing a stored public key needs a confirmation code;
refused on read-only gateways and recorded in the audit log.
"""

NODE_SET_OWNER = ToolSpec(
    name="node_set_owner",
    title="Set node owner names",
    description=NODE_SET_OWNER_DESCRIPTION,
    risk=Risk.WRITE,
)
CONFIG_SET = ToolSpec(
    name="config_set",
    title="Change node configuration",
    description=CONFIG_SET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
POSITION_SET_FIXED = ToolSpec(
    name="position_set_fixed",
    title="Set fixed position",
    description=POSITION_SET_FIXED_DESCRIPTION,
    risk=Risk.WRITE,
)
POSITION_CLEAR_FIXED = ToolSpec(
    name="position_clear_fixed",
    title="Clear fixed position",
    description=POSITION_CLEAR_FIXED_DESCRIPTION,
    risk=Risk.WRITE,
)
NODE_SET_FAVORITE = ToolSpec(
    name="node_set_favorite",
    title="Set favorite node",
    description=NODE_SET_FAVORITE_DESCRIPTION,
    risk=Risk.WRITE,
)
NODE_SET_IGNORED = ToolSpec(
    name="node_set_ignored",
    title="Set ignored node",
    description=NODE_SET_IGNORED_DESCRIPTION,
    risk=Risk.WRITE,
)

NODE_REMOVE = ToolSpec(
    name="node_remove",
    title="Remove node from NodeDB",
    description=NODE_REMOVE_DESCRIPTION,
    risk=Risk.WRITE,
)
NODE_ADD = ToolSpec(
    name="node_add",
    title="Add node to NodeDB",
    description=NODE_ADD_DESCRIPTION,
    risk=Risk.DANGEROUS,
)

SPECS = (
    NODE_SET_OWNER,
    CONFIG_SET,
    POSITION_SET_FIXED,
    POSITION_CLEAR_FIXED,
    NODE_SET_FAVORITE,
    NODE_SET_IGNORED,
    NODE_REMOVE,
    NODE_ADD,
)


def register(tools: ToolRegistrar, service: NodeSettingsService) -> None:
    @tools.tool(NODE_SET_OWNER)
    async def node_set_owner(
        gateway: GatewayArg,
        ctx: Context,
        long_name: Annotated[
            str | None, Field(description="Long name, up to 39 UTF-8 bytes")
        ] = None,
        short_name: Annotated[
            str | None, Field(description="Short name, up to 4 UTF-8 bytes")
        ] = None,
        is_unmessagable: Annotated[
            bool | None, Field(description="True if the node does not accept direct messages")
        ] = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_owner(
                gateway,
                long_name=long_name,
                short_name=short_name,
                is_unmessagable=is_unmessagable,
                principal=principal_of(ctx),
            )

    @tools.tool(CONFIG_SET)
    async def config_set(
        gateway: GatewayArg,
        section: Annotated[
            Literal[
                "device", "position", "power", "network", "display", "lora", "bluetooth", "security"
            ],
            Field(description="Config section to change"),
        ],
        values: Annotated[
            dict[str, Any],
            Field(description="Fields to change, by protobuf field name, with their new values"),
        ],
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_config(
                gateway,
                section,
                values,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(POSITION_SET_FIXED)
    async def position_set_fixed(
        gateway: GatewayArg,
        latitude: Annotated[float, Field(ge=-90, le=90, description="Degrees, WGS84")],
        longitude: Annotated[float, Field(ge=-180, le=180, description="Degrees, WGS84")],
        ctx: Context,
        altitude: Annotated[
            int, Field(ge=-500, le=10000, description="Meters above sea level")
        ] = 0,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_fixed_position(
                gateway,
                latitude=latitude,
                longitude=longitude,
                altitude=altitude,
                principal=principal_of(ctx),
            )

    @tools.tool(POSITION_CLEAR_FIXED)
    async def position_clear_fixed(gateway: GatewayArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await service.clear_fixed_position(gateway, principal=principal_of(ctx))

    @tools.tool(NODE_SET_FAVORITE)
    async def node_set_favorite(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        favorite: Annotated[bool, Field(description="True to mark, false to unmark")] = True,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_node_flag(
                gateway, node, flag="favorite", value=favorite, principal=principal_of(ctx)
            )

    @tools.tool(NODE_SET_IGNORED)
    async def node_set_ignored(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        ignored: Annotated[
            bool, Field(description="True to ignore, false to stop ignoring")
        ] = True,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_node_flag(
                gateway, node, flag="ignored", value=ignored, principal=principal_of(ctx)
            )

    @tools.tool(NODE_REMOVE)
    async def node_remove(gateway: GatewayArg, node: NodeRefArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await service.remove_node(gateway, node, principal=principal_of(ctx))

    @tools.tool(NODE_ADD)
    async def node_add(
        gateway: GatewayArg,
        ctx: Context,
        node_id: Annotated[
            str | None,
            Field(description="Node id such as !a1b2c3d4, 8-digit hex or decimal node number"),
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
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.add_node(
                gateway,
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
                confirmation_code=confirmation_code,
            )
