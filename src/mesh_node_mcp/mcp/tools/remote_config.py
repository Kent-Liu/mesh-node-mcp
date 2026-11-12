from __future__ import annotations

from typing import Annotated, Any

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.channels import (
    ChannelIndexArg,
    DownlinkArg,
    MutedArg,
    PrecisionArg,
    PskArg,
    UplinkArg,
)
from mesh_node_mcp.mcp.tools.common import (
    ConfirmationCodeArg,
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.mcp.tools.device import DelayArg
from mesh_node_mcp.mcp.tools.remote import (
    COMMAND_NOTE,
    REMOTE_NOTE,
    TRANSMIT_RISK,
    RemoteNodeArg,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.channel_admin import (
    CHANNEL_NAME_MAX_BYTES,
    PSK_DESCRIPTION,
    ChannelSettingsInput,
)
from mesh_node_mcp.services.node_settings import WRITABLE_CONFIG_SECTIONS
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.remote_config import (
    REMOTE_DANGEROUS_FIELDS,
    WRITABLE_MODULE_SECTIONS,
    RemoteChannelListResult,
    RemoteConfigService,
    RemoteOwnerResult,
)

_READBACK_NOTE = """\
Remote nodes do not acknowledge commands, so the service reads the values back.
When the change keeps the node running, the read happens in the same call and
detail.verified tells whether the node holds the new values (null when the read
got no answer; detail.mismatched_fields lists differences). When the change
makes the node restart (detail.expect_restart), the call returns at once with
detail.readback_job_id: a background job reads the values back about a minute
later, up to three times 30 seconds apart; follow it with probe_status."""

_CONFIRM_NOTE = """\
Changes that need confirmation return a preview and a confirmation code first;
show it to the user and call again with the same arguments and the code after
they approve. The second call reads the node again, so the code no longer
matches if its values changed in between."""

REMOTE_CONFIG_SET_DESCRIPTION = f"""\
Change fields of one config or module config section of a remote node through
a gateway. The node replaces the whole section on every write, so the service
first reads the section from the node, merges `values` into it and sends the
result; the preview shows each changed field with its current value, and
`no_change` is returned without sending when nothing differs.

Radio config sections: {", ".join(WRITABLE_CONFIG_SECTIONS)}.
Module config sections: {", ".join(WRITABLE_MODULE_SECTIONS)}.

`values` uses protobuf field names and enum names as remote_config_get returns
them, for example section "lora" with {{"hop_limit": 4}}. Secrets in the
preview are replaced with '<redacted>'.

Refused outright: changing the private or public key (use
remote_security_regenerate_keys), and an admin_key list without this gateway's
public key, which would end its access to the node. LoRa radio settings that
would leave the radio channel this gateway uses are refused unless
leave_gateway_radio is true; use it only when the whole mesh moves, changing the
farthest nodes first. Changes to {", ".join(sorted(REMOTE_DANGEROUS_FIELDS))}
need confirmation, since a wrong value there can cut the node off and usually
takes a visit to fix; other fields apply at once.

{_CONFIRM_NOTE}

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

Risk: dangerous. Radio, power, role and admin changes need a confirmation code;
every call transmits on the mesh, is rate limited per gateway, refused on
read-only gateways and recorded in the audit log.
"""

REMOTE_NODE_GET_OWNER_DESCRIPTION = f"""\
Read a remote node's owner through a gateway: long and short name, hardware
model, role, public key, and whether it is in licensed (ham) mode or refuses
direct messages.

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_NODE_SET_OWNER_DESCRIPTION = f"""\
Set a remote node's long name (up to 39 UTF-8 bytes), short name (up to 4
bytes) or whether it accepts direct messages, through a gateway. The current
owner is read first; omitted fields stay unchanged and licensed (ham) mode is
always sent back as read, because licensed mode turns off encryption and with it
remote administration.

The node restarts after an owner change, so the values are read back by a
background job (detail.readback_job_id, see probe_status).

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_POSITION_SET_FIXED_DESCRIPTION = f"""\
Give a remote node a fixed position through a gateway, so it stops using GPS for
its location and shares this position at its broadcast interval. The node does
not report stored coordinates through admin requests, so the command is always
sent and only the fixed_position flag is read back; position_request shows what
the node shares.

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_POSITION_CLEAR_FIXED_DESCRIPTION = f"""\
Remove the fixed position of a remote node through a gateway, so it uses GPS
(when fitted) or a connected client's location again. Returns no_change when
the node has no fixed position.

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_NODE_SET_IGNORED_DESCRIPTION = f"""\
Ignore or stop ignoring a node on a remote node, through a gateway. The remote
node then drops packets from the ignored node and forgets its public key,
position and metrics. Ignoring the remote node itself or this gateway is
refused: without the gateway's key the node cannot read further admin commands.

The command only acts when the node is in the remote NodeDB, which cannot be
read, so the command is always sent and nothing confirms it.

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_CHANNEL_LIST_DESCRIPTION = f"""\
List a remote node's channels through a gateway: role, name, the kind of
encryption (never the key), uplink and downlink, position precision and mute.
Each channel is one request over LoRa and the reads wait out the per-gateway
rate limit between them. Like the Meshtastic app, reading stops at the first
unused slot, so a node with three channels takes four round trips; pass
`index` to read one channel. When a read fails after the first, the channels
read so far are returned and the rest are listed in `unread`.

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_CHANNEL_ADD_DESCRIPTION = f"""\
Add a secondary channel to a remote node through a gateway, in its first unused
slot. With a remote_channel_list of the node from the last 10 minutes, only
that slot is read again before writing; otherwise the channels are read up to
the first unused slot, one round trip each. A name already in use is refused.
`psk` is required: usually the
key the other nodes on that channel use. 'random' gives the node a key nobody
else has, since keys are never shown, so it only makes sense when the same key
is set elsewhere afterwards.

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

{TRANSMIT_RISK}
"""

REMOTE_CHANNEL_SET_DESCRIPTION = f"""\
Change a channel of a remote node through a gateway: name, key, uplink,
downlink, position precision or mute. Omitted fields stay unchanged; the channel
is read first. A new name or key on a channel in use needs confirmation, because
nodes still using the old values can no longer talk with this node on it; on
the primary channel that includes this gateway, which then no longer hears the
node's broadcasts or its unencrypted refusals.

{_CONFIRM_NOTE}

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

Risk: dangerous. Name or key changes need a confirmation code; transmits on the
mesh, rate limited per gateway, refused on read-only gateways and recorded in
the audit log.
"""

REMOTE_CHANNEL_DELETE_DESCRIPTION = f"""\
Delete a secondary channel of a remote node through a gateway. Later channels
move down one slot, as the Meshtastic app does, so the list stays without gaps;
each moved channel is one more write and read-back. If a write fails halfway
the call stops and says which slots were written; a moved channel may then
appear twice and no channel is lost. The primary channel cannot be deleted.
Its key is lost unless shared elsewhere.

{_CONFIRM_NOTE}

{_READBACK_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

Risk: dangerous. Needs a confirmation code; transmits on the mesh, rate limited
per gateway, refused on read-only gateways and recorded in the audit log.
"""

REMOTE_SECURITY_REGENERATE_KEYS_DESCRIPTION = f"""\
Make a remote node generate a new key pair, through a gateway, for example when
its private key may have leaked. The node's other security settings are read
first and sent back unchanged.

Nodes keep the first public key they learn for a node, so afterwards this
gateway would keep encrypting with the old key and lose access. The service
therefore removes the node from the gateway's NodeDB right after the command
and asks it for its NodeInfo (nodeinfo_request); detail.new_public_key is the
new key when it arrived. Otherwise the gateway learns it from the node's next
NodeInfo broadcast, and remote admin fails until then. Other nodes holding the
old key cannot exchange encrypted direct messages with it until they drop that
key, and nodes listing the old key as an admin key stop accepting its commands.

Setting a given private key on a remote node is not offered, because the key
would travel over the mesh.

{_CONFIRM_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

Risk: dangerous. Needs a confirmation code; transmits on the mesh, rate limited
per gateway, refused on read-only gateways and recorded in the audit log.
"""

REMOTE_DEVICE_REBOOT_DESCRIPTION = f"""\
Restart a remote node through a gateway after `delay_seconds`. The node is off
the mesh while it restarts. A background job (detail.readback_job_id, see
probe_status) asks the node for its device metadata about a minute after the
restart, up to three times, to confirm it came back.

{_CONFIRM_NOTE}

{COMMAND_NOTE}

{REMOTE_NOTE}

Risk: dangerous. Needs a confirmation code; transmits on the mesh, rate limited
per gateway, refused on read-only gateways and recorded in the audit log.
"""

REMOTE_CONFIG_SET = ToolSpec(
    name="remote_config_set",
    title="Change a remote node's config section",
    description=REMOTE_CONFIG_SET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
REMOTE_NODE_GET_OWNER = ToolSpec(
    name="remote_node_get_owner",
    title="Get a remote node's owner",
    description=REMOTE_NODE_GET_OWNER_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_SET_OWNER = ToolSpec(
    name="remote_node_set_owner",
    title="Set a remote node's owner names",
    description=REMOTE_NODE_SET_OWNER_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_POSITION_SET_FIXED = ToolSpec(
    name="remote_position_set_fixed",
    title="Set a remote node's fixed position",
    description=REMOTE_POSITION_SET_FIXED_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_POSITION_CLEAR_FIXED = ToolSpec(
    name="remote_position_clear_fixed",
    title="Clear a remote node's fixed position",
    description=REMOTE_POSITION_CLEAR_FIXED_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_NODE_SET_IGNORED = ToolSpec(
    name="remote_node_set_ignored",
    title="Ignore a node on a remote node",
    description=REMOTE_NODE_SET_IGNORED_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_CHANNEL_LIST = ToolSpec(
    name="remote_channel_list",
    title="List a remote node's channels",
    description=REMOTE_CHANNEL_LIST_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_CHANNEL_ADD = ToolSpec(
    name="remote_channel_add",
    title="Add a channel on a remote node",
    description=REMOTE_CHANNEL_ADD_DESCRIPTION,
    risk=Risk.WRITE,
)
REMOTE_CHANNEL_SET = ToolSpec(
    name="remote_channel_set",
    title="Change a remote node's channel",
    description=REMOTE_CHANNEL_SET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
REMOTE_CHANNEL_DELETE = ToolSpec(
    name="remote_channel_delete",
    title="Delete a remote node's channel",
    description=REMOTE_CHANNEL_DELETE_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
REMOTE_SECURITY_REGENERATE_KEYS = ToolSpec(
    name="remote_security_regenerate_keys",
    title="Regenerate a remote node's keys",
    description=REMOTE_SECURITY_REGENERATE_KEYS_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
REMOTE_DEVICE_REBOOT = ToolSpec(
    name="remote_device_reboot",
    title="Restart a remote node",
    description=REMOTE_DEVICE_REBOOT_DESCRIPTION,
    risk=Risk.DANGEROUS,
)

SPECS = (
    REMOTE_CONFIG_SET,
    REMOTE_NODE_GET_OWNER,
    REMOTE_NODE_SET_OWNER,
    REMOTE_POSITION_SET_FIXED,
    REMOTE_POSITION_CLEAR_FIXED,
    REMOTE_NODE_SET_IGNORED,
    REMOTE_CHANNEL_LIST,
    REMOTE_CHANNEL_ADD,
    REMOTE_CHANNEL_SET,
    REMOTE_CHANNEL_DELETE,
    REMOTE_SECURITY_REGENERATE_KEYS,
    REMOTE_DEVICE_REBOOT,
)

NewNameArg = Annotated[
    str | None,
    Field(description=f"New channel name, up to {CHANNEL_NAME_MAX_BYTES} UTF-8 bytes"),
]


def register(tools: ToolRegistrar, service: RemoteConfigService) -> None:
    @tools.tool(REMOTE_CONFIG_SET)
    async def remote_config_set(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        section: Annotated[str, Field(description="One section name, for example lora")],
        values: Annotated[
            dict[str, Any],
            Field(description="Fields to change, by protobuf field name, with their new values"),
        ],
        ctx: Context,
        leave_gateway_radio: Annotated[
            bool,
            Field(
                description=(
                    "Allow LoRa settings that leave this gateway's radio channel, when the "
                    "whole mesh moves; the gateway can no longer reach the node afterwards"
                )
            ),
        ] = False,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_config(
                gateway,
                node,
                section,
                values,
                leave_gateway_radio=leave_gateway_radio,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(REMOTE_NODE_GET_OWNER)
    async def remote_node_get_owner(
        gateway: GatewayArg, node: RemoteNodeArg, ctx: Context
    ) -> RemoteOwnerResult:
        with reported_failures():
            return await service.get_owner(gateway, node, principal=principal_of(ctx))

    @tools.tool(REMOTE_NODE_SET_OWNER)
    async def remote_node_set_owner(
        gateway: GatewayArg,
        node: RemoteNodeArg,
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
                node,
                long_name=long_name,
                short_name=short_name,
                is_unmessagable=is_unmessagable,
                principal=principal_of(ctx),
            )

    @tools.tool(REMOTE_POSITION_SET_FIXED)
    async def remote_position_set_fixed(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        latitude: Annotated[float, Field(ge=-90, le=90, description="Latitude in degrees")],
        longitude: Annotated[float, Field(ge=-180, le=180, description="Longitude in degrees")],
        ctx: Context,
        altitude: Annotated[int, Field(description="Altitude in metres above sea level")] = 0,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_fixed_position(
                gateway,
                node,
                latitude=latitude,
                longitude=longitude,
                altitude=altitude,
                principal=principal_of(ctx),
            )

    @tools.tool(REMOTE_POSITION_CLEAR_FIXED)
    async def remote_position_clear_fixed(
        gateway: GatewayArg, node: RemoteNodeArg, ctx: Context
    ) -> OperationResult:
        with reported_failures():
            return await service.clear_fixed_position(gateway, node, principal=principal_of(ctx))

    @tools.tool(REMOTE_NODE_SET_IGNORED)
    async def remote_node_set_ignored(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ignored_node: Annotated[
            str,
            Field(
                description=(
                    "Node to ignore on the remote node: id such as !a1b2c3d4, hex, number or "
                    "exact name"
                )
            ),
        ],
        ctx: Context,
        ignored: Annotated[bool, Field(description="True to ignore, false to stop")] = True,
    ) -> OperationResult:
        with reported_failures():
            return await service.set_ignored(
                gateway, node, ignored_node, ignored=ignored, principal=principal_of(ctx)
            )

    @tools.tool(REMOTE_CHANNEL_LIST)
    async def remote_channel_list(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ctx: Context,
        index: Annotated[
            int | None,
            Field(ge=0, le=7, description="Read only this channel index; all eight when omitted"),
        ] = None,
    ) -> RemoteChannelListResult:
        with reported_failures():
            return await service.list_channels(
                gateway, node, index=index, principal=principal_of(ctx)
            )

    @tools.tool(REMOTE_CHANNEL_ADD)
    async def remote_channel_add(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        name: Annotated[
            str,
            Field(
                min_length=1,
                description=f"Channel name, up to {CHANNEL_NAME_MAX_BYTES} UTF-8 bytes",
            ),
        ],
        psk: Annotated[str, Field(min_length=1, description=f"Channel key: {PSK_DESCRIPTION}")],
        ctx: Context,
        uplink_enabled: UplinkArg = None,
        downlink_enabled: DownlinkArg = None,
        position_precision: PrecisionArg = None,
        muted: MutedArg = None,
    ) -> OperationResult:
        settings = ChannelSettingsInput(
            name=name,
            psk=psk,
            uplink_enabled=uplink_enabled,
            downlink_enabled=downlink_enabled,
            position_precision=position_precision,
            muted=muted,
        )
        with reported_failures():
            return await service.add_channel(gateway, node, settings, principal=principal_of(ctx))

    @tools.tool(REMOTE_CHANNEL_SET)
    async def remote_channel_set(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        index: ChannelIndexArg,
        ctx: Context,
        name: NewNameArg = None,
        psk: PskArg = None,
        uplink_enabled: UplinkArg = None,
        downlink_enabled: DownlinkArg = None,
        position_precision: PrecisionArg = None,
        muted: MutedArg = None,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        settings = ChannelSettingsInput(
            name=name,
            psk=psk,
            uplink_enabled=uplink_enabled,
            downlink_enabled=downlink_enabled,
            position_precision=position_precision,
            muted=muted,
        )
        with reported_failures():
            return await service.update_channel(
                gateway,
                node,
                index,
                settings,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(REMOTE_CHANNEL_DELETE)
    async def remote_channel_delete(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        index: ChannelIndexArg,
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.delete_channel(
                gateway,
                node,
                index,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(REMOTE_SECURITY_REGENERATE_KEYS)
    async def remote_security_regenerate_keys(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.regenerate_keys(
                gateway, node, principal=principal_of(ctx), confirmation_code=confirmation_code
            )

    @tools.tool(REMOTE_DEVICE_REBOOT)
    async def remote_device_reboot(
        gateway: GatewayArg,
        node: RemoteNodeArg,
        ctx: Context,
        delay_seconds: DelayArg = 5,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.reboot(
                gateway,
                node,
                delay_seconds=delay_seconds,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )
