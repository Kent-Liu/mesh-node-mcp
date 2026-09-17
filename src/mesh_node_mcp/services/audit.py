from __future__ import annotations

import logging
import time
from typing import Any

from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import AuditOutcome, insert_audit

logger = logging.getLogger(__name__)


class AuditLog:
    """Records every operation that changes node state or transmits on the mesh."""

    def __init__(self, database: Database) -> None:
        self._database = database

    async def record(
        self,
        *,
        action: str,
        principal: str | None,
        gateway_id: str | None,
        outcome: AuditOutcome,
        target: str | None = None,
        parameters: dict[str, Any] | None = None,
        detail: str | None = None,
    ) -> None:
        logger.info(
            "audit action=%s principal=%s gateway=%s target=%s outcome=%s detail=%s",
            action,
            principal,
            gateway_id,
            target,
            outcome,
            detail,
        )
        await self._database.run(
            lambda conn: insert_audit(
                conn,
                time=int(time.time()),
                principal=principal,
                action=action,
                gateway_id=gateway_id,
                target=target,
                parameters=parameters,
                outcome=outcome,
                detail=detail,
            )
        )
