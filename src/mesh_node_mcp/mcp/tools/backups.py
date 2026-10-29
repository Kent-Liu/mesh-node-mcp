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
from mesh_node_mcp.services.backups import (
    ALL_PARTS,
    BackupCreated,
    BackupListResult,
    BackupService,
)
from mesh_node_mcp.services.operations import OperationResult

CONFIG_BACKUP_DESCRIPTION = """\
Take a full backup of a gateway node and keep it in the service's database:
owner names and flags, fixed position, every config and module config section,
all eight channel slots with their keys, canned messages and ringtone, the same
scope as the official CLI's configuration export. Use it before firmware
updates and larger changes; restore with config_restore.

Everything is read from the node itself over the gateway's USB/TCP link, which
takes a few seconds. The backup includes secrets (private key, Wi-Fi password,
channel and MQTT keys); they stay in the service and are never returned.
`secrets_stored` names them and `missing` lists parts the node did not provide.

Risk: read-only. Reads the node without changing it and sends nothing over LoRa;
the backup is recorded in the audit log.
"""

CONFIG_BACKUP_LIST_DESCRIPTION = """\
List the backups kept by the service, newest first, optionally for one node.
Backups belong to a node, not to a gateway id.

Risk: read-only. Reads the service's database only.
"""

CONFIG_BACKUP_DELETE_DESCRIPTION = """\
Delete a backup from the service's database, including the secrets it holds.
The node itself is not touched.

Risk: write. Removes stored data from the service; recorded in the audit log.
"""

CONFIG_RESTORE_DESCRIPTION = f"""\
Write a backup taken with config_backup back to the same node, for example
after a firmware update reset its settings or key pair. Only parts that differ
from the node are written, all in one edit transaction, so the node restarts at
most once. A backup of another node is refused, because restoring it would copy
that node's identity and keys.

`parts` limits the restore; omit it to restore everything. Use "config" or
"module_config" for all their sections, or single parts: {", ".join(ALL_PARTS)}.
For example ["config.security"] puts back the key pair and admin keys only.

The preview lists each value that changes; secrets appear as '<redacted>' and
channel keys by kind.

Risk: dangerous. The first call returns a preview and a confirmation code; show
it to the user and call again with the code only after they approve. Refused on
read-only gateways and recorded in the audit log.
"""

CONFIG_BACKUP = ToolSpec(
    name="config_backup",
    title="Back up node configuration",
    description=CONFIG_BACKUP_DESCRIPTION,
    risk=Risk.READ,
)
CONFIG_BACKUP_LIST = ToolSpec(
    name="config_backup_list",
    title="List configuration backups",
    description=CONFIG_BACKUP_LIST_DESCRIPTION,
    risk=Risk.READ,
)
CONFIG_BACKUP_DELETE = ToolSpec(
    name="config_backup_delete",
    title="Delete a configuration backup",
    description=CONFIG_BACKUP_DELETE_DESCRIPTION,
    risk=Risk.WRITE,
)
CONFIG_RESTORE = ToolSpec(
    name="config_restore",
    title="Restore node configuration",
    description=CONFIG_RESTORE_DESCRIPTION,
    risk=Risk.DANGEROUS,
)

SPECS = (CONFIG_BACKUP, CONFIG_BACKUP_LIST, CONFIG_BACKUP_DELETE, CONFIG_RESTORE)

BackupIdArg = Annotated[int, Field(ge=1, description="Backup id from config_backup_list")]


def register(tools: ToolRegistrar, service: BackupService) -> None:
    @tools.tool(CONFIG_BACKUP)
    async def config_backup(
        gateway: GatewayArg,
        ctx: Context,
        note: Annotated[
            str | None, Field(max_length=200, description="Why the backup was taken")
        ] = None,
    ) -> BackupCreated:
        with reported_failures():
            return await service.create(gateway, note=note, principal=principal_of(ctx))

    @tools.tool(CONFIG_BACKUP_LIST)
    async def config_backup_list(
        node: Annotated[
            str | None, Field(description="Only backups of this node id, such as !a1b2c3d4")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=200, description="Maximum backups to return")] = 50,
    ) -> BackupListResult:
        with reported_failures():
            return await service.list_stored(node=node, limit=limit)

    @tools.tool(CONFIG_BACKUP_DELETE)
    async def config_backup_delete(backup_id: BackupIdArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await service.delete(backup_id, principal=principal_of(ctx))

    @tools.tool(CONFIG_RESTORE)
    async def config_restore(
        gateway: GatewayArg,
        backup_id: BackupIdArg,
        ctx: Context,
        parts: Annotated[
            list[str] | None, Field(description="Parts to restore; omit for all")
        ] = None,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.restore(
                gateway,
                backup_id,
                parts=parts,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )
