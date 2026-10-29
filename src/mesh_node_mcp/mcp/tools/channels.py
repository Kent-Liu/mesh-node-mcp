from __future__ import annotations

from typing import Annotated, Literal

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
from mesh_node_mcp.services.channel_admin import (
    CHANNEL_NAME_MAX_BYTES,
    MAX_CHANNELS,
    PSK_DESCRIPTION,
    ChannelAdminService,
    ChannelSettingsInput,
    ChannelUrlResult,
)
from mesh_node_mcp.services.channels import ChannelListResult, ChannelService
from mesh_node_mcp.services.operations import OperationResult

CHANNEL_LIST_DESCRIPTION = """\
List a gateway's channels with their role, name, uplink/downlink flags, position
precision and the kind of encryption in use.

Channel keys and channel URLs are never returned. `encryption` of
`default_key` or `default_key_variant` means the key is publicly known.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

CHANNEL_ADD_DESCRIPTION = """\
Add a secondary channel to a gateway node in the first unused slot. The name is
required (up to 11 UTF-8 bytes) and must be unique on the node. Without `psk`
the channel gets a new random AES-256 key.

The key is never returned. Other nodes can join the channel through the
Meshtastic apps' channel sharing, or through channel_url_export when the
operator enabled it.

Risk: write. Changes node settings; refused on read-only gateways and recorded
in the audit log.
"""

CHANNEL_SET_DESCRIPTION = """\
Change an existing channel of a gateway node. Omitted fields stay unchanged.

Nodes find each other on a channel by its name and key. Changing either one
leaves every node still using the old values unable to talk with this node on
that channel, so those changes first return a preview and a confirmation code:
show the preview to the user and call again with the code after they approve.
Uplink/downlink, position precision and mute apply at once.

Risk: dangerous. Name and key changes need a confirmation code; refused on
read-only gateways and recorded in the audit log.
"""

CHANNEL_DELETE_DESCRIPTION = """\
Delete a secondary channel from a gateway node. Later channels move up one
index, as in the Meshtastic apps. The primary channel cannot be deleted.

The first call returns a preview and a confirmation code; show the preview to
the user and call again with the code after they approve.

Risk: dangerous. The channel key is lost unless it is kept elsewhere; needs a
confirmation code, refused on read-only gateways and recorded in the audit log.
"""

CHANNEL_URL_IMPORT_DESCRIPTION = """\
Apply a Meshtastic channel URL (https://meshtastic.org/e/#...) to a gateway node.

mode "add" adds the URL's named channels that the node does not have yet, in
free slots, and leaves existing channels and radio settings alone.
mode "replace" makes the node's channels exactly the URL's channels and applies
the URL's radio settings (region, preset, frequency slot); hop limit, transmit
power and other LoRa settings are kept. Replacing can move the node to another
mesh and makes it restart.

When the import changes existing channels or radio settings, the first call
returns a preview and a confirmation code; show the preview to the user and call
again with the code after they approve.

Risk: dangerous. Replacing channels needs a confirmation code; refused on
read-only gateways and recorded in the audit log (without the URL).
"""

CHANNEL_URL_EXPORT_DESCRIPTION = """\
Return a channel URL for a gateway node's primary channel and, by default, its
secondary channels, together with its LoRa settings. Other nodes and the
Meshtastic apps can join the channels with it.

The URL contains the channel keys: share it only with people who should be able
to read those channels, and do not paste it into public places. Each export is
recorded in the audit log.

Risk: read-only. Does not change the node; returns secrets, so the operator must
enable it with safety.expose_channel_keys.
"""

CHANNEL_LIST = ToolSpec(
    name="channel_list",
    title="List channels",
    description=CHANNEL_LIST_DESCRIPTION,
    risk=Risk.READ,
)
CHANNEL_ADD = ToolSpec(
    name="channel_add", title="Add channel", description=CHANNEL_ADD_DESCRIPTION, risk=Risk.WRITE
)
CHANNEL_SET = ToolSpec(
    name="channel_set",
    title="Change channel",
    description=CHANNEL_SET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
CHANNEL_DELETE = ToolSpec(
    name="channel_delete",
    title="Delete channel",
    description=CHANNEL_DELETE_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
CHANNEL_URL_IMPORT = ToolSpec(
    name="channel_url_import",
    title="Import channel URL",
    description=CHANNEL_URL_IMPORT_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
CHANNEL_URL_EXPORT = ToolSpec(
    name="channel_url_export",
    title="Export channel URL",
    description=CHANNEL_URL_EXPORT_DESCRIPTION,
    risk=Risk.READ,
    exposes_channel_keys=True,
)

SPECS = (
    CHANNEL_LIST,
    CHANNEL_ADD,
    CHANNEL_SET,
    CHANNEL_DELETE,
    CHANNEL_URL_IMPORT,
    CHANNEL_URL_EXPORT,
)

ChannelIndexArg = Annotated[
    int, Field(ge=0, le=MAX_CHANNELS - 1, description="Channel index, as listed by channel_list")
]
PskArg = Annotated[str | None, Field(description=f"Channel key: {PSK_DESCRIPTION}")]
UplinkArg = Annotated[bool | None, Field(description="Forward this channel's messages to MQTT")]
DownlinkArg = Annotated[
    bool | None, Field(description="Deliver this channel's MQTT messages to the mesh")
]
PrecisionArg = Annotated[
    int | None,
    Field(ge=0, le=32, description="Bits of position precision shared; 0 disables position"),
]
MutedArg = Annotated[bool | None, Field(description="Silence notifications for this channel")]


def register(
    tools: ToolRegistrar, service: ChannelService, admin_service: ChannelAdminService
) -> None:
    @tools.tool(CHANNEL_LIST)
    async def channel_list(
        gateway: GatewayArg,
        include_disabled: Annotated[
            bool, Field(description="Also list unused channel slots")
        ] = False,
    ) -> ChannelListResult:
        with reported_failures():
            return await service.list_channels(gateway, include_disabled=include_disabled)

    @tools.tool(CHANNEL_ADD)
    async def channel_add(
        gateway: GatewayArg,
        name: Annotated[
            str,
            Field(
                min_length=1,
                description=f"Channel name, up to {CHANNEL_NAME_MAX_BYTES} UTF-8 bytes",
            ),
        ],
        ctx: Context,
        psk: PskArg = None,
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
            return await admin_service.add_channel(gateway, settings, principal=principal_of(ctx))

    @tools.tool(CHANNEL_SET)
    async def channel_set(
        gateway: GatewayArg,
        index: ChannelIndexArg,
        ctx: Context,
        name: Annotated[
            str | None,
            Field(description=f"New channel name, up to {CHANNEL_NAME_MAX_BYTES} UTF-8 bytes"),
        ] = None,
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
            return await admin_service.update_channel(
                gateway,
                index,
                settings,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(CHANNEL_DELETE)
    async def channel_delete(
        gateway: GatewayArg,
        index: ChannelIndexArg,
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await admin_service.delete_channel(
                gateway, index, principal=principal_of(ctx), confirmation_code=confirmation_code
            )

    @tools.tool(CHANNEL_URL_IMPORT)
    async def channel_url_import(
        gateway: GatewayArg,
        url: Annotated[str, Field(min_length=1, description="Meshtastic channel URL")],
        ctx: Context,
        mode: Annotated[
            Literal["add", "replace"],
            Field(description="add: only add new channels; replace: replace all channels"),
        ] = "add",
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await admin_service.import_url(
                gateway,
                url,
                mode,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(CHANNEL_URL_EXPORT)
    async def channel_url_export(
        gateway: GatewayArg,
        ctx: Context,
        include_secondary: Annotated[
            bool, Field(description="Include secondary channels, not only the primary")
        ] = True,
    ) -> ChannelUrlResult:
        with reported_failures():
            return await admin_service.export_url(
                gateway, include_secondary=include_secondary, principal=principal_of(ctx)
            )
