"""Administering remote nodes through a gateway: trust checks, config and
connection status reads, clock, favorites and NodeDB entries, with the list of
manageable nodes and a shadow copy of their favorites (F-26..F-29, F-33..F-35,
F-39, F-45).

Every request here transmits on the mesh, so it is refused on read-only
gateways, rate limited and audited even when it only reads. Answers over
several hops can arrive after the caller stopped waiting; they are still
recorded for a few minutes, see run(). Key and passkey rules are described in
remote_admin.
"""

from __future__ import annotations

import base64
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import anyio
from meshtastic.protobuf import admin_pb2, config_pb2, mesh_pb2
from pydantic import BaseModel, Field

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.connection import MeshInterfaceLike
from mesh_node_mcp.gateway.firmware import (
    MIN_SUPPORTED_FIRMWARE,
    format_version,
    is_supported,
    parse_firmware_version,
)
from mesh_node_mcp.gateway.models import ConnectionState, GatewayStatus
from mesh_node_mcp.safety.diff import FieldChange
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.redaction import (
    SENSITIVE_CONFIG_FIELDS,
    SENSITIVE_MODULE_FIELDS,
    redact_sections,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.access import GatewayCaller, call_gateway, lookup_status
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.backups import CONFIG_TYPES, MODULE_TYPES
from mesh_node_mcp.services.device_actions import (
    SET_TIME_NOTE,
    ConnectionStatusResult,
    read_connection_status,
)
from mesh_node_mcp.services.node_settings import (
    ContactRequest,
    contact_arguments,
    merge_contact,
    parse_contact_request,
    read_stored_user,
)
from mesh_node_mcp.services.nodes import parse_node_id, resolve_node, snapshot_nodes
from mesh_node_mcp.services.operations import OperationPlan, OperationResult, OperationRunner
from mesh_node_mcp.services.protobuf import message_to_dict
from mesh_node_mcp.services.remote_admin import (
    KEY_UNKNOWN_HINT,
    UNACKNOWLEDGED_REASONS,
    RemoteAdminSender,
    RemoteAnswer,
    RemoteTarget,
)
from mesh_node_mcp.services.responses import REPLY_RETENTION_SECONDS
from mesh_node_mcp.storage.database import Database
from mesh_node_mcp.storage.repositories import (
    FavoriteSource,
    FavoriteState,
    RemoteFavorite,
    RemoteNodeRecord,
    count_remote_nodes_of_other_keys,
    delete_remote_favorite,
    get_favorite_snapshot,
    get_remote_favorite,
    get_remote_node,
    list_remote_favorites,
    list_remote_nodes,
    replace_direct_favorites,
    upsert_remote_favorite,
    upsert_remote_node,
)

logger = logging.getLogger(__name__)

# Replies are kept this long by the response tracker, so a late answer can
# still be matched until then.
LATE_ANSWER_SECONDS = REPLY_RETENTION_SECONDS
LATE_BUFFER = 64

UNTRUSTED_REASONS = frozenset({"ADMIN_PUBLIC_KEY_UNAUTHORIZED", "NOT_AUTHORIZED"})
# Reads that prepare a write are sent once more when nothing came back or the
# gateway could not deliver them: over several hops one lost packet is common,
# and the Meshtastic app's users simply try again. A refusal or a key problem
# would only repeat.
PRE_WRITE_ATTEMPTS = 2
# Refusals the firmware gives only after the sender passed the admin key check.
AUTHORIZED_REFUSALS = frozenset({"ADMIN_BAD_SESSION_KEY", "BAD_REQUEST"})

# The firmware does not mark the administering node as a favorite in this role.
NO_AUTO_FAVORITE_ROLE = "CLIENT_BASE"

TRUST_HINT = (
    "Add the gateway's public key (remote_admin_key_info) to the node's security.admin_key "
    "on site or over a direct connection, then call remote_node_probe."
)
# Refusals from a node that received the request but could not decrypt it
# (ReliableRouter::sniffReceived): it has no public key for the gateway, or it
# has a different one. NodeDB::updateUser keeps the first key it learned for a
# node and drops NodeInfo carrying another, so an outdated key stays until that
# node entry is removed.
NODE_LACKS_KEY = "PKI_UNKNOWN_PUBKEY"
KEY_MISMATCH = "NO_CHANNEL"

NODE_LACKS_KEY_HINT = (
    "The node does not have the gateway's public key yet. The gateway sends its NodeInfo "
    "to the node when refused this way, so retry in a minute or two."
)
KEY_MISMATCH_HINT = (
    "The node received the request but could not decrypt it: it and the gateway disagree "
    "on a public key, and neither replaces a key it already holds. Remove the gateway from "
    "the node's node list (on site or in the app), or the node from the gateway's, so the "
    "current key is learned from the next NodeInfo."
)
UNREACHABLE_HINT = (
    "The node may be out of range or switched off; traceroute shows whether a route "
    "exists. Retry later."
)
SHADOW_NOTE = (
    "Shadow list: built from the node's own NodeDB while it was directly connected to "
    "this service, plus changes made through remote_node_set_favorite, remote_node_remove "
    "and remote_node_add. Changes made any other way, for example in the phone app, are "
    "not reflected."
)
UNKNOWN_NODE_WARNING = (
    "When the favorite node is missing from the remote node's own NodeDB, the command "
    "changes nothing and the node does not say so."
)
NO_ACK_WARNING = (
    "Nodes do not acknowledge a command they carried out, so this cannot be confirmed; "
    "no refusal arrived within {seconds:.0f} seconds. A refusal within 5 minutes reverts "
    "the shadow list entry (remote_favorite_list)."
)
NO_ACK_COMMAND_WARNING = (
    "Nodes do not acknowledge a command they carried out, so this cannot be confirmed; "
    "no refusal arrived within {seconds:.0f} seconds."
)
MAX_RETRANSMIT_WARNING = (
    "The gateway reported MAX_RETRANSMIT. That is expected when no neighbour relays the "
    "packet, because the node does not acknowledge commands; the command may still have "
    "been carried out."
)
REMOVE_WARNING = (
    "When the node is missing from the remote node's NodeDB, the command changes nothing "
    "and the node does not say so. A removed node is added again once the remote node "
    "hears it."
)
ADD_WARNING = (
    "The remote node's NodeDB cannot be read, so fields left out are taken from this "
    "gateway's own entry for the node, and the result cannot be previewed. The firmware "
    "replaces the stored entry as a whole, marks the node as favorite (not on a "
    "CLIENT_BASE node), and ignores the command if it holds a manually verified key that "
    "differs. A wrong public key stays until the entry is removed."
)
AUTO_FAVORITE_WARNING = (
    "The node now accepts this gateway's admin commands and, as the firmware does for a "
    "node that administers it, has marked this gateway as a favorite on its side."
)

type ProbeOutcome = Literal["trusted", "not_trusted", "failed", "no_response"]
type LateKind = Literal["contact", "probe", "favorite", "command"]

PROBE_OUTCOME_DESCRIPTION = (
    "trusted: the node answered, so it accepts this gateway's admin key; not_trusted: the "
    "node refused this gateway (see error_reason); failed: the request did not reach the "
    "node (see error_reason, e.g. MAX_RETRANSMIT); no_response: nothing arrived in time, "
    "a later answer is still recorded in remote_node_list"
)
TRUST_DESCRIPTION = (
    "trusted: the node accepted this gateway's admin key; not_trusted: it refused it; "
    "unknown: no answer that tells either way yet"
)
FAVORITE_STATE_DESCRIPTION = (
    "confirmed: read from the node's own NodeDB while directly connected; unconfirmed: "
    "the command was sent and not refused, which is as far as current firmware allows, "
    "since it does not acknowledge commands; accepted: the node acknowledged the command; "
    "inferred: the firmware marks the gateway that administers it as a favorite"
)


class GatewayStatusSource(Protocol):
    def get_status(self, gateway_id: str) -> GatewayStatus: ...

    def list_status(self) -> list[GatewayStatus]: ...


class RemoteAdminKeyInfo(BaseModel):
    gateway: str
    public_key: str | None = Field(
        description="The gateway node's public key, base64; add it to a remote node's admin keys"
    )
    remote_admin_available: bool = Field(
        description="Whether this gateway can send PKI encrypted admin messages"
    )
    problems: list[str] = Field(default_factory=list)
    instructions: list[str]


class RemoteProbeResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    outcome: ProbeOutcome = Field(description=PROBE_OUTCOME_DESCRIPTION)
    error_reason: str | None = None
    firmware_version: str | None = None
    writable: bool | None = Field(
        default=None,
        description=(
            f"Whether remote writes are allowed: firmware {format_version(MIN_SUPPORTED_FIRMWARE)} "
            "or later; null while the version is unknown"
        ),
    )
    hw_model: str | None = None
    role: str | None = None
    elapsed_seconds: float
    warnings: list[str] = Field(default_factory=list)
    next_step: str | None = None


class RemoteNodeEntry(BaseModel):
    node: str
    node_name: str | None = None
    trust: Literal["trusted", "not_trusted", "unknown"] = Field(description=TRUST_DESCRIPTION)
    firmware_version: str | None = None
    writable: bool | None = None
    hw_model: str | None = None
    role: str | None = None
    last_probe_at: datetime | None = None
    last_success_at: datetime | None = Field(
        default=None, description="Last time the node answered or accepted a command"
    )
    last_error: str | None = None
    last_error_at: datetime | None = None


class RemoteNodeListResult(BaseModel):
    gateway: str
    gateway_public_key: str | None
    nodes: list[RemoteNodeEntry]
    entries_for_other_keys: int = Field(
        description=(
            "Entries kept from an earlier key pair of this gateway; that trust no longer "
            "applies after the keys changed"
        )
    )


class RemoteConfigResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    section: str
    values: dict[str, Any] = Field(description="Section values with protobuf field names")
    redacted_fields: list[str]
    elapsed_seconds: float
    warnings: list[str] = Field(default_factory=list)


class ShadowFavorite(BaseModel):
    node: str
    name: str | None = None
    source: FavoriteSource
    state: FavoriteState = Field(description=FAVORITE_STATE_DESCRIPTION)
    updated_at: datetime


class RemoteFavoriteListResult(BaseModel):
    gateway: str
    node: str
    node_name: str | None = None
    favorites: list[ShadowFavorite]
    removed: list[ShadowFavorite] = Field(
        description="Favorites removed through this service since the last direct snapshot"
    )
    snapshot_at: datetime | None = Field(
        default=None, description="When the node's own NodeDB was last read directly"
    )
    last_change_at: datetime | None = Field(
        default=None, description="Last change made through this service"
    )
    note: str = SHADOW_NOTE


@dataclass(frozen=True, slots=True)
class _Late:
    kind: LateKind
    target: RemoteTarget
    packet_id: int
    sent_at: float
    answer: str | None
    # For favorites: the shadow entry written for the command and the one it replaced.
    written: RemoteFavorite | None = None
    previous: RemoteFavorite | None = None


@dataclass(frozen=True, slots=True)
class SentCommand:
    target: RemoteTarget
    answer: RemoteAnswer
    record: RemoteNodeRecord
    became_trusted: bool
    acknowledged: bool
    # The gateway gave up retransmitting (MAX_RETRANSMIT), which says nothing either way.
    unacknowledged: bool


@dataclass(frozen=True, slots=True)
class Queried:
    target: RemoteTarget
    message: admin_pb2.AdminMessage
    warnings: list[str]
    started: float


class RemoteService:
    def __init__(
        self,
        caller: GatewayCaller,
        statuses: GatewayStatusSource,
        sender: RemoteAdminSender,
        runner: OperationRunner,
        database: Database,
        audit: AuditLog,
        *,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._caller = caller
        self._statuses = statuses
        self._sender = sender
        self._runner = runner
        self._database = database
        self._audit = audit
        self._clock = clock
        self._now = now
        self._send_late, self._late = anyio.create_memory_object_stream[_Late](LATE_BUFFER)

    @property
    def sender(self) -> RemoteAdminSender:
        return self._sender

    async def admin_key_info(self, gateway: str) -> RemoteAdminKeyInfo:
        return await call_gateway(self._caller, gateway, lambda i: read_key_info(i, gateway))

    async def probe(self, gateway: str, node: str, *, principal: str | None) -> RemoteProbeResult:
        action = "remote_node_probe"
        parameters = {"node": node}
        started = self._clock()
        try:
            target = await self.prepare(gateway, node)
            answer = await self._sender.request(
                target,
                admin_pb2.AdminMessage(get_device_metadata_request=True),
                answer="get_device_metadata_response",
            )
        except ToolFailure as failure:
            await self.record_failure(action, gateway, node, parameters, principal, failure)
            raise
        record, became_trusted = await self._record_contact(target, answer, probe=True)
        if answer.state == "no_response":
            self._watch(_Late("probe", target, answer.packet_id, answer.sent_at, _METADATA))
        outcome = _probe_outcome(answer)
        result = RemoteProbeResult(
            gateway=gateway,
            node=target.id,
            node_name=target.long_name,
            outcome=outcome,
            error_reason=answer.error_reason,
            firmware_version=record.firmware,
            writable=_writable(record.firmware),
            hw_model=record.hw_model,
            role=record.role,
            elapsed_seconds=round(self._clock() - started, 1),
            warnings=_contact_warnings(record, became_trusted),
            next_step=_probe_next_step(outcome, answer.error_reason, record.firmware),
        )
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=gateway,
            target=target.id,
            parameters=parameters,
            outcome="failure" if outcome in ("not_trusted", "failed") else "success",
            detail=outcome + (f" ({answer.error_reason})" if answer.error_reason else ""),
        )
        return result

    async def list_nodes(self, gateway: str) -> RemoteNodeListResult:
        gateway_num, gateway_key = await call_gateway(self._caller, gateway, read_gateway_key)

        def load(conn: Any) -> tuple[list[RemoteNodeRecord], int]:
            if gateway_key is None:
                return [], count_remote_nodes_of_other_keys(conn, gateway_num, "")
            return (
                list_remote_nodes(conn, gateway_num, gateway_key),
                count_remote_nodes_of_other_keys(conn, gateway_num, gateway_key),
            )

        records, others = await self._database.run(load)
        return RemoteNodeListResult(
            gateway=gateway,
            gateway_public_key=gateway_key,
            nodes=[_entry(record) for record in records],
            entries_for_other_keys=others,
        )

    async def get_config(
        self, gateway: str, node: str, section: str, *, principal: str | None
    ) -> RemoteConfigResult:
        action = "remote_config_get"
        parameters = {"node": node, "section": section}
        request, answer_field, prefix = config_request(section)
        queried = await self.query(action, gateway, node, parameters, principal, request)
        container = getattr(queried.message, answer_field)
        warnings = queried.warnings
        if container.HasField(section):
            values = message_to_dict(getattr(container, section))
        else:
            values = {}
            warnings.append(
                "The node returned no data for this section; its firmware may not include it."
            )
        sensitive = SENSITIVE_CONFIG_FIELDS if prefix == "config" else SENSITIVE_MODULE_FIELDS
        sections = {section: values}
        redacted = redact_sections(sections, sensitive, prefix=prefix)
        await self.record_read(
            action, gateway, queried.target, parameters, principal, f"read {prefix}.{section}"
        )
        return RemoteConfigResult(
            gateway=gateway,
            node=queried.target.id,
            node_name=queried.target.long_name,
            section=section,
            values=sections[section],
            redacted_fields=redacted,
            elapsed_seconds=round(self._clock() - queried.started, 1),
            warnings=warnings,
        )

    async def connection_status(
        self, gateway: str, node: str, *, principal: str | None
    ) -> ConnectionStatusResult:
        action = "remote_node_connection_status"
        parameters = {"node": node}
        queried = await self.query(
            action,
            gateway,
            node,
            parameters,
            principal,
            admin_pb2.AdminMessage(get_device_connection_status_request=True),
        )
        interfaces, redacted = read_connection_status(
            queried.message.get_device_connection_status_response
        )
        await self.record_read(
            action, gateway, queried.target, parameters, principal, "read connection status"
        )
        return ConnectionStatusResult(
            gateway=gateway,
            node=queried.target.id,
            node_name=queried.target.long_name,
            interfaces=interfaces,
            redacted_fields=redacted,
            elapsed_seconds=round(self._clock() - queried.started, 1),
            warnings=queried.warnings,
        )

    async def set_time(self, gateway: str, node: str, *, principal: str | None) -> OperationResult:
        """Set the remote node's clock to the service's time (set_time_only)."""
        planned_target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            target = await self._sender.resolve(gateway, node)
            planned_target["target"] = target
            return OperationPlan(
                summary=(
                    f"set the clock of remote node {target.id} to the service's time "
                    f"through gateway '{gateway}'"
                ),
                is_action=True,
                warnings=[SET_TIME_NOTE],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            target: RemoteTarget = planned_target["target"]
            sent_time: list[int] = []

            def message() -> admin_pb2.AdminMessage:
                # Taken right before each send, after any passkey round trip.
                sent_time.append(int(self._now()))
                return admin_pb2.AdminMessage(set_time_only=sent_time[-1])

            sent = await self.send_command(target, message)
            self.watch_command(sent)
            planned.warnings.extend(self.command_warnings(sent, shadow=False))
            return {
                "remote_acknowledged": sent.acknowledged,
                "time_sent": sent_time[-1],
                "firmware_version": sent.record.firmware,
            }

        return await self._runner.run(
            action="remote_node_set_time",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def set_favorite(
        self,
        gateway: str,
        node: str,
        favorite_node: str,
        *,
        favorite: bool,
        principal: str | None,
    ) -> OperationResult:
        """Mark or unmark favorite_node as a favorite in the remote node's NodeDB."""
        planned_target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            target = await self._sender.resolve(gateway, node)
            favorite_num, favorite_id = await call_gateway(
                self._caller, gateway, lambda i: resolve_favorite(i, favorite_node)
            )
            if favorite_num == target.num:
                raise ToolFailure("invalid_argument", "a node cannot be its own favorite")
            shadow = await self._database.run(
                lambda conn: get_remote_favorite(conn, target.num, favorite_num)
            )
            planned_target.update(target=target, num=favorite_num, previous=shadow)
            verb = "mark" if favorite else "unmark"
            return OperationPlan(
                summary=(
                    f"{verb} {favorite_id} as favorite on remote node {target.id} "
                    f"through gateway '{gateway}'"
                ),
                changes=[
                    FieldChange(
                        path=f"{target.id}.favorites.{favorite_id}",
                        current=shadow.is_favorite if shadow is not None else None,
                        new=favorite,
                    )
                ],
                # The shadow list may be out of date, so the command is always sent.
                is_action=True,
                warnings=[UNKNOWN_NODE_WARNING],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            target: RemoteTarget = planned_target["target"]
            favorite_num: int = planned_target["num"]
            if favorite:
                message = admin_pb2.AdminMessage(set_favorite_node=favorite_num)
            else:
                message = admin_pb2.AdminMessage(remove_favorite_node=favorite_num)
            sent = await self.send_command(target, message)
            written = await self._write_shadow(
                sent, favorite_num, favorite, planned_target["previous"], principal
            )
            planned.warnings.extend(self.command_warnings(sent, shadow=True))
            return {
                "remote_acknowledged": sent.acknowledged,
                "shadow_state": written.state,
                "firmware_version": sent.record.firmware,
            }

        return await self._runner.run(
            action="remote_node_set_favorite",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, "favorite_node": favorite_node, "favorite": favorite},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def remove_node(
        self,
        gateway: str,
        node: str,
        remove_node: str,
        *,
        principal: str | None,
    ) -> OperationResult:
        """Delete remove_node from the remote node's NodeDB (remove_by_nodenum)."""
        planned_target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            target = await self._sender.resolve(gateway, node)
            removed_num, removed_id = await call_gateway(
                self._caller, gateway, lambda i: resolve_favorite(i, remove_node)
            )
            if removed_num == target.num:
                raise ToolFailure("invalid_argument", "a node cannot remove itself from its NodeDB")
            if removed_num == target.gateway_num:
                raise ToolFailure(
                    "invalid_argument",
                    "removing the gateway from the remote node's NodeDB drops the gateway's "
                    "public key there, and remote admin fails until the node learns it again",
                )
            shadow = await self._database.run(
                lambda conn: get_remote_favorite(conn, target.num, removed_num)
            )
            planned_target.update(target=target, num=removed_num, previous=shadow)
            return OperationPlan(
                summary=(
                    f"remove {removed_id} from the NodeDB of remote node {target.id} "
                    f"through gateway '{gateway}'"
                ),
                changes=[
                    FieldChange(path=f"{target.id}.nodedb.{removed_id}", current=None, new=False)
                ],
                # The remote NodeDB cannot be read, so the command is always sent.
                is_action=True,
                warnings=[REMOVE_WARNING],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            target: RemoteTarget = planned_target["target"]
            removed_num: int = planned_target["num"]
            previous: RemoteFavorite | None = planned_target["previous"]
            sent = await self.send_command(
                target, admin_pb2.AdminMessage(remove_by_nodenum=removed_num)
            )
            detail: dict[str, Any] = {
                "remote_acknowledged": sent.acknowledged,
                "firmware_version": sent.record.firmware,
            }
            # The favorite mark lives in the entry, so it goes with it.
            if previous is not None and previous.is_favorite:
                written = await self._write_shadow(sent, removed_num, False, previous, principal)
                detail["shadow_state"] = written.state
            else:
                self.watch_command(sent)
            planned.warnings.extend(self.command_warnings(sent, shadow="shadow_state" in detail))
            return detail

        return await self._runner.run(
            action="remote_node_remove",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters={"node": node, "remove_node": remove_node},
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def add_node(
        self,
        gateway: str,
        node: str,
        *,
        node_id: str | None = None,
        contact_url: str | None = None,
        long_name: str | None = None,
        short_name: str | None = None,
        public_key: str | None = None,
        hw_model: str | None = None,
        role: str | None = None,
        ignored: bool = False,
        manually_verified: bool = False,
        principal: str | None,
    ) -> OperationResult:
        """Add or update a node in the remote node's NodeDB (add_contact)."""
        user_fields, contact_args = contact_arguments(
            node_id=node_id,
            contact_url=contact_url,
            long_name=long_name,
            short_name=short_name,
            public_key=public_key,
            hw_model=hw_model,
            role=role,
            ignored=ignored,
            manually_verified=manually_verified,
        )
        arguments = {"node": node, **contact_args}
        planned_target: dict[str, Any] = {}

        async def plan() -> OperationPlan:
            request = parse_contact_request(
                node_id=node_id,
                contact_url=contact_url,
                user_fields=user_fields,
                ignored=ignored,
                manually_verified=manually_verified,
            )
            target = await self._sender.resolve(gateway, node)
            contact = await call_gateway(
                self._caller, gateway, lambda i: _remote_contact(i, request)
            )
            if contact.node_num == target.num:
                raise ToolFailure("invalid_argument", "a node cannot add itself to its NodeDB")
            shadow = await self._database.run(
                lambda conn: get_remote_favorite(conn, target.num, contact.node_num)
            )
            planned_target.update(target=target, contact=contact, previous=shadow)
            added_id = contact.user.id
            user = contact.user
            new = {
                "long_name": user.long_name or None,
                "short_name": user.short_name or None,
                "public_key": (
                    base64.b64encode(user.public_key).decode()
                    if user.public_key and not contact.should_ignore
                    else None
                ),
                "ignored": contact.should_ignore,
            }
            if contact.manually_verified:
                new["key_manually_verified"] = True
            return OperationPlan(
                summary=(
                    f"add {added_id} to the NodeDB of remote node {target.id} "
                    f"through gateway '{gateway}'"
                    + (" as an ignored node" if contact.should_ignore else "")
                ),
                changes=[
                    FieldChange(path=f"{target.id}.nodedb.{added_id}.{key}", current=None, new=v)
                    for key, v in new.items()
                ],
                is_action=True,
                warnings=[ADD_WARNING],
            )

        async def apply(planned: OperationPlan) -> dict[str, Any]:
            target: RemoteTarget = planned_target["target"]
            contact: admin_pb2.SharedContact = planned_target["contact"]
            previous: RemoteFavorite | None = planned_target["previous"]
            sent = await self.send_command(target, admin_pb2.AdminMessage(add_contact=contact))
            detail: dict[str, Any] = {
                "remote_acknowledged": sent.acknowledged,
                "firmware_version": sent.record.firmware,
            }
            # NodeDB::addFromContact favorites the node unless it is ignored or the
            # remote node is a CLIENT_BASE.
            if contact.should_ignore:
                favorite: bool | None = False if previous is not None else None
            elif sent.record.role != NO_AUTO_FAVORITE_ROLE:
                favorite = True
            else:
                favorite = None
            if favorite is not None:
                written = await self._write_shadow(
                    sent, contact.node_num, favorite, previous, principal
                )
                detail["shadow_state"] = written.state
            else:
                self.watch_command(sent)
            planned.warnings.extend(self.command_warnings(sent, shadow="shadow_state" in detail))
            return detail

        return await self._runner.run(
            action="remote_node_add",
            risk=Risk.WRITE,
            gateway=gateway,
            parameters=arguments,
            principal=principal,
            confirmation_code=None,
            plan=plan,
            apply=apply,
            target=node,
        )

    async def list_favorites(self, gateway: str, node: str) -> RemoteFavoriteListResult:
        await self._refresh_direct_snapshots()
        num, node_id, names = await call_gateway(
            self._caller, gateway, lambda i: read_node_names(i, node)
        )

        def load(conn: Any) -> tuple[list[RemoteFavorite], tuple[int, str] | None]:
            return list_remote_favorites(conn, num), get_favorite_snapshot(conn, num)

        rows, snapshot = await self._database.run(load)
        changes = [row.updated_at for row in rows if row.source != "direct"]
        return RemoteFavoriteListResult(
            gateway=gateway,
            node=node_id,
            node_name=names.get(num),
            favorites=[_shadow(row, names) for row in rows if row.is_favorite],
            removed=[_shadow(row, names) for row in rows if not row.is_favorite],
            snapshot_at=_time(snapshot[0]) if snapshot is not None else None,
            last_change_at=_time(max(changes)) if changes else None,
        )

    async def run(self) -> None:
        """Records answers that arrive after their caller stopped waiting."""
        async with self._late, anyio.create_task_group() as tg:
            async for late in self._late:
                tg.start_soon(self._record_late, late)

    async def _record_late(self, late: _Late) -> None:
        remaining = late.sent_at + LATE_ANSWER_SECONDS - self._clock()
        if remaining <= 0:
            return
        try:
            answer = await self._sender.await_answer(
                late.target,
                late.packet_id,
                late.sent_at,
                answer=late.answer,
                timeout_seconds=remaining,
            )
            if answer.state == "no_response":
                return
            await self._record_contact(
                late.target,
                answer,
                probe=late.kind == "probe",
                command=late.kind in ("favorite", "command"),
            )
            if late.kind == "favorite" and late.written is not None:
                await self._settle_favorite(late, answer)
        except Exception:
            logger.exception(
                "failed to record a late answer from %s to packet %#x",
                late.target.id,
                late.packet_id,
            )

    async def _settle_favorite(self, late: _Late, answer: RemoteAnswer) -> None:
        written = late.written
        assert written is not None

        def settle(conn: Any) -> None:
            current = get_remote_favorite(conn, written.node_num, written.favorite_num)
            if current != written:
                return  # changed again since; the newer entry wins
            if answer.state == "answered":
                upsert_remote_favorite(conn, replace(written, state="accepted"))
            elif answer.state != "rejected":
                return  # a gateway report such as MAX_RETRANSMIT says nothing either way
            elif late.previous is not None:
                upsert_remote_favorite(conn, late.previous)
            else:
                delete_remote_favorite(conn, written.node_num, written.favorite_num)

        await self._database.run(settle)

    async def send_command(
        self,
        target: RemoteTarget,
        message: admin_pb2.AdminMessage | Callable[[], admin_pb2.AdminMessage],
        *,
        wait_for_airtime: bool = False,
    ) -> SentCommand:
        """Send one admin command and raise unless it was sent and not refused.

        `message` can be a function building the command, called right before
        each send, for commands carrying the current time. wait_for_airtime is
        for commands that continue a series of requests, such as a write after
        the reads that planned it: those reads used up the rate limit, so the
        command waits for it instead of failing.
        """
        build = message if callable(message) else lambda: message
        became_trusted = await self._ensure_write_session(target, wait_for_airtime)
        answer = await self._sender.request(target, build(), wait_for_airtime=wait_for_airtime)
        if answer.state == "rejected" and answer.error_reason == "ADMIN_BAD_SESSION_KEY":
            # The node restarted or dropped the passkey early; get a new one once.
            self._sender.forget_session(target)
            became_trusted |= await self._ensure_write_session(target, wait_for_airtime)
            answer = await self._sender.request(target, build(), wait_for_airtime=wait_for_airtime)
        record, trusted_now = await self._record_contact(target, answer, command=True)
        unacknowledged = answer.state == "failed" and answer.error_reason in UNACKNOWLEDGED_REASONS
        if answer.state == "rejected" or (answer.state == "failed" and not unacknowledged):
            raise _failure(answer, target, self._sender.command_wait_seconds)
        return SentCommand(
            target=target,
            answer=answer,
            record=record,
            became_trusted=became_trusted or trusted_now,
            acknowledged=answer.state == "answered",
            unacknowledged=unacknowledged,
        )

    async def _write_shadow(
        self,
        sent: SentCommand,
        favorite_num: int,
        is_favorite: bool,
        previous: RemoteFavorite | None,
        principal: str | None,
    ) -> RemoteFavorite:
        written = RemoteFavorite(
            node_num=sent.target.num,
            favorite_num=favorite_num,
            is_favorite=is_favorite,
            source="service",
            state="accepted" if sent.acknowledged else "unconfirmed",
            updated_at=int(self._now()),
            gateway_id=sent.target.gateway,
            principal=principal,
        )
        await self._database.run(lambda conn: upsert_remote_favorite(conn, written))
        if not sent.acknowledged and not sent.unacknowledged:
            self._watch(
                _Late(
                    "favorite",
                    sent.target,
                    sent.answer.packet_id,
                    sent.answer.sent_at,
                    None,
                    written=written,
                    previous=previous,
                )
            )
        return written

    def watch_command(self, sent: SentCommand) -> None:
        if not sent.acknowledged and not sent.unacknowledged:
            self._watch(
                _Late("command", sent.target, sent.answer.packet_id, sent.answer.sent_at, None)
            )

    def command_warnings(self, sent: SentCommand, *, shadow: bool) -> list[str]:
        warnings = []
        if sent.unacknowledged:
            warnings.append(MAX_RETRANSMIT_WARNING)
        elif not sent.acknowledged:
            template = NO_ACK_WARNING if shadow else NO_ACK_COMMAND_WARNING
            warnings.append(template.format(seconds=self._sender.command_wait_seconds))
        warnings.extend(_contact_warnings(sent.record, sent.became_trusted))
        return warnings

    def _watch(self, late: _Late) -> None:
        try:
            self._send_late.send_nowait(late)
        except anyio.WouldBlock:
            logger.warning("not watching for a late answer from %s", late.target.id)

    async def prepare(self, gateway: str, node: str) -> RemoteTarget:
        ensure_writable(lookup_status(self._statuses, gateway))
        return await self._sender.resolve(gateway, node)

    async def _ensure_write_session(
        self, target: RemoteTarget, wait_for_airtime: bool = False
    ) -> bool:
        """Make sure there is a current passkey and the node's firmware allows writes (F-29).

        Returns whether this made the node trusted for the first time.
        """
        record = await self._database.run(
            lambda conn: get_remote_node(conn, target.gateway_num, target.gateway_key, target.num)
        )
        became_trusted = False
        if not self._sender.has_session(target) or record is None or record.firmware is None:
            attempt = 1
            while True:
                answer = await self._sender.request(
                    target,
                    admin_pb2.AdminMessage(get_device_metadata_request=True),
                    answer=_METADATA,
                    wait_for_airtime=wait_for_airtime or attempt > 1,
                )
                record, trusted_now = await self._record_contact(target, answer, probe=True)
                became_trusted |= trusted_now
                if answer.state == "no_response":
                    self._watch(_Late("probe", target, answer.packet_id, answer.sent_at, _METADATA))
                if answer.state == "answered":
                    break
                if attempt == PRE_WRITE_ATTEMPTS or not _lost(answer):
                    raise _failure(answer, target, self._sender.reply_timeout_seconds)
                attempt += 1
        if not is_supported(parse_firmware_version(record.firmware)):
            raise ToolFailure(
                "remote_firmware_unsupported",
                f"remote node {target.id} runs firmware {record.firmware or 'of unknown version'}; "
                f"remote writes need {format_version(MIN_SUPPORTED_FIRMWARE)} or later",
                hint=(
                    "Nodes on older firmware can only be queried (remote_node_probe, "
                    "remote_config_get); update the firmware on site."
                ),
            )
        return became_trusted

    async def _record_contact(
        self,
        target: RemoteTarget,
        answer: RemoteAnswer,
        *,
        probe: bool = False,
        command: bool = False,
    ) -> tuple[RemoteNodeRecord, bool]:
        """Update the node's entry in the list of manageable nodes from an answer.

        For a command, silence and MAX_RETRANSMIT are also what success looks
        like, so they are not recorded as errors. Returns the entry and whether
        the node became trusted with this answer.
        """
        silent = answer.state == "no_response" or answer.error_reason in UNACKNOWLEDGED_REASONS
        now = int(self._now())

        def update(conn: Any) -> tuple[RemoteNodeRecord, bool]:
            old = get_remote_node(
                conn, target.gateway_num, target.gateway_key, target.num
            ) or RemoteNodeRecord(
                gateway_num=target.gateway_num,
                gateway_key=target.gateway_key,
                node_num=target.num,
                node_id=target.id,
            )
            new = replace(
                old,
                node_id=target.id,
                long_name=target.long_name or old.long_name,
                last_probe_at=now if probe else old.last_probe_at,
            )
            reason = answer.error_reason
            if answer.state == "answered":
                new = replace(new, trust="trusted", last_success_at=now)
                metadata = answer.message
                if metadata is not None and metadata.HasField("get_device_metadata_response"):
                    new = replace(new, **_metadata_fields(metadata.get_device_metadata_response))
            elif answer.state == "rejected" and reason in UNTRUSTED_REASONS:
                new = replace(new, trust="not_trusted", last_error=reason, last_error_at=now)
            elif answer.state == "rejected" and reason in AUTHORIZED_REFUSALS:
                new = replace(new, trust="trusted", last_error=reason, last_error_at=now)
            elif command and silent:
                pass
            else:
                new = replace(new, last_error=reason or "no_response", last_error_at=now)
            upsert_remote_node(conn, new)
            became_trusted = old.trust != "trusted" and new.trust == "trusted"
            if became_trusted and new.role is not None and new.role != NO_AUTO_FAVORITE_ROLE:
                _record_auto_favorite(conn, target, now)
            return new, became_trusted

        return await self._database.run(update)

    async def _refresh_direct_snapshots(self) -> None:
        """Take the favorites of every connected gateway's own node as its shadow list."""
        for status in self._statuses.list_status():
            if status.state is not ConnectionState.CONNECTED:
                continue
            try:
                own_num, favorites = await call_gateway(self._caller, status.id, read_own_favorites)
            except ToolFailure:
                continue
            taken_at = int(self._now())
            await self._database.run(
                lambda conn, n=own_num, f=favorites, t=taken_at, g=status.id: (
                    replace_direct_favorites(conn, n, f, taken_at=t, gateway_id=g)
                )
            )

    async def query(
        self,
        action: str,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        principal: str | None,
        request: admin_pb2.AdminMessage,
    ) -> Queried:
        """Send one get request and return the node's answer, or raise and audit why not."""
        started = self._clock()
        try:
            target = await self.prepare(gateway, node)
            message, warnings = await self.read(target, request)
        except ToolFailure as failure:
            await self.record_failure(action, gateway, node, parameters, principal, failure)
            raise
        return Queried(target, message, warnings, started)

    async def read(
        self,
        target: RemoteTarget,
        request: admin_pb2.AdminMessage,
        *,
        wait_for_airtime: bool = False,
        before_write: bool = False,
    ) -> tuple[admin_pb2.AdminMessage, list[str]]:
        """Send one get request; return the answer and warnings, or raise why there is none.

        The answer field is the request's oneof field with _request replaced by
        _response. An answer arriving after the wait still updates the list of
        manageable nodes. Nothing is audited here. before_write marks a read
        that plans a write: it is sent again once when lost (PRE_WRITE_ATTEMPTS).
        """
        variant = request.WhichOneof("payload_variant") or ""
        answer_field = variant.removesuffix("_request") + "_response"
        attempts = PRE_WRITE_ATTEMPTS if before_write else 1
        attempt = 1
        while True:
            answer = await self._sender.request(
                target,
                request,
                answer=answer_field,
                # A second try follows a request already sent in this call.
                wait_for_airtime=wait_for_airtime or attempt > 1,
            )
            record, became_trusted = await self._record_contact(target, answer)
            if answer.state == "no_response":
                self._watch(
                    _Late("contact", target, answer.packet_id, answer.sent_at, answer_field)
                )
            if answer.state == "answered" and answer.message is not None:
                return answer.message, _contact_warnings(record, became_trusted)
            if attempt == attempts or not _lost(answer):
                raise _failure(answer, target, self._sender.reply_timeout_seconds)
            attempt += 1

    async def record_read(
        self,
        action: str,
        gateway: str,
        target: RemoteTarget,
        parameters: dict[str, Any],
        principal: str | None,
        detail: str,
    ) -> None:
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=gateway,
            target=target.id,
            parameters=parameters,
            outcome="success",
            detail=detail,
        )

    async def record_failure(
        self,
        action: str,
        gateway: str,
        node: str,
        parameters: dict[str, Any],
        principal: str | None,
        failure: ToolFailure,
    ) -> None:
        await self._audit.record(
            action=action,
            principal=principal,
            gateway_id=gateway,
            target=node,
            parameters=parameters,
            outcome="failure" if failure.code == "gateway_timeout" else "rejected",
            detail=str(failure),
        )


_METADATA = "get_device_metadata_response"


def read_key_info(interface: MeshInterfaceLike, gateway: str) -> RemoteAdminKeyInfo:
    _, key = read_gateway_key(interface)
    licensed = bool(_own_user(interface).get("isLicensed"))
    problems = []
    if key is None:
        problems.append("The gateway node has no key pair; see security_regenerate_keys.")
    if licensed:
        problems.append(
            "The gateway node is in licensed (ham) mode, which turns encryption off, so it "
            "cannot administer other nodes."
        )
    shown = key or "<public key>"
    return RemoteAdminKeyInfo(
        gateway=gateway,
        public_key=key,
        remote_admin_available=not problems,
        problems=problems,
        instructions=[
            "Connect to the remote node directly (USB, Bluetooth or its own Wi-Fi), on site.",
            f"Official CLI: meshtastic --set security.admin_key base64:{shown} (adds the key; a "
            "node holds up to three admin keys). In the Meshtastic app the field is under the "
            "node's Security settings, Admin Key.",
            "Both nodes must have heard each other's NodeInfo: the remote node needs the "
            "gateway's public key to decrypt, and the gateway needs the remote node's key to "
            "encrypt. node_list shows whether the gateway has heard it.",
            "Then call remote_node_probe to check that the node accepts this gateway.",
            "Changing this gateway's key pair (security_regenerate_keys, security_set_keys) ends "
            "remote administration on every node that holds the old key.",
        ],
    )


def read_gateway_key(interface: MeshInterfaceLike) -> tuple[int, str | None]:
    own_num = int(interface.myInfo.my_node_num)
    key = bytes(interface.localNode.localConfig.security.public_key)
    return own_num, base64.b64encode(key).decode() if len(key) == 32 else None


def resolve_favorite(interface: MeshInterfaceLike, ref: str) -> tuple[int, str]:
    """Find the node to (un)favorite; a !id the gateway has never heard is accepted as is."""
    nodes, _ = snapshot_nodes(interface)
    try:
        raw = resolve_node(nodes, ref)
    except ToolFailure:
        if (num := parse_node_id(ref)) is not None:
            return num, f"!{num:08x}"
        raise
    num = int(raw["num"])
    return num, (raw.get("user") or {}).get("id") or f"!{num:08x}"


def read_node_names(
    interface: MeshInterfaceLike, ref: str
) -> tuple[int, str, dict[int, str | None]]:
    nodes, _ = snapshot_nodes(interface)
    raw = resolve_node(nodes, ref)
    num = int(raw["num"])
    names = {int(n["num"]): (n.get("user") or {}).get("longName") for n in nodes.values()}
    return num, (raw.get("user") or {}).get("id") or f"!{num:08x}", names


def read_own_favorites(interface: MeshInterfaceLike) -> tuple[int, list[int]]:
    nodes, own_num = snapshot_nodes(interface)
    favorites = sorted(
        int(n["num"]) for n in nodes.values() if n.get("isFavorite") and int(n["num"]) != own_num
    )
    return own_num, favorites


def _own_user(interface: MeshInterfaceLike) -> dict[str, Any]:
    nodes, own_num = snapshot_nodes(interface)
    for entry in nodes.values():
        if int(entry.get("num", -1)) == own_num:
            return entry.get("user") or {}
    return {}


def _record_auto_favorite(conn: Any, target: RemoteTarget, now: int) -> None:
    existing = get_remote_favorite(conn, target.num, target.gateway_num)
    if existing is not None and existing.is_favorite:
        return
    upsert_remote_favorite(
        conn,
        RemoteFavorite(
            node_num=target.num,
            favorite_num=target.gateway_num,
            is_favorite=True,
            source="auto_admin",
            state="inferred",
            updated_at=now,
            gateway_id=target.gateway,
        ),
    )


def _metadata_fields(metadata: mesh_pb2.DeviceMetadata) -> dict[str, Any]:
    role = config_pb2.Config.DeviceConfig.Role
    return {
        "firmware": metadata.firmware_version or None,
        "hw_model": _enum_name(mesh_pb2.HardwareModel, metadata.hw_model),
        "role": _enum_name(role, metadata.role),
    }


def _enum_name(enum_type: Any, value: int) -> str:
    try:
        return str(enum_type.Name(value))
    except ValueError:
        return str(value)


def config_request(section: str) -> tuple[admin_pb2.AdminMessage, str, str]:
    """The get request for a section, its answer field and the section's prefix."""
    if section in CONFIG_TYPES:
        return (
            admin_pb2.AdminMessage(get_config_request=CONFIG_TYPES[section]),
            "get_config_response",
            "config",
        )
    if section in MODULE_TYPES:
        return (
            admin_pb2.AdminMessage(get_module_config_request=MODULE_TYPES[section]),
            "get_module_config_response",
            "module_config",
        )
    raise ToolFailure(
        "invalid_argument",
        f"unknown config section: {section}",
        hint="Valid sections: " + ", ".join((*CONFIG_TYPES, *MODULE_TYPES)),
    )


def _lost(answer: RemoteAnswer) -> bool:
    """Whether the request or its answer was lost on the way, rather than refused."""
    if answer.state == "no_response":
        return True
    return answer.state == "failed" and answer.error_reason != "PKI_FAILED"


def _failure(answer: RemoteAnswer, target: RemoteTarget, timeout: float) -> ToolFailure:
    reason = answer.error_reason
    if answer.state == "no_response":
        return ToolFailure(
            "remote_no_response",
            f"remote node {target.id} did not answer within {timeout:.0f} seconds",
            hint=(
                "Answers over several hops can take longer; one arriving within 5 minutes is "
                "still recorded (remote_node_list). A node that never answers may be out of "
                "range, or its refusals may be lost because it uses another primary channel."
            ),
        )
    if answer.state == "rejected":
        if reason in UNTRUSTED_REASONS:
            return ToolFailure(
                "remote_not_trusted",
                f"remote node {target.id} does not accept admin commands from this gateway "
                f"({reason})",
                hint=TRUST_HINT,
            )
        if reason == NODE_LACKS_KEY:
            return ToolFailure(
                "remote_key_unknown",
                f"remote node {target.id} does not have the gateway's public key ({reason})",
                hint=NODE_LACKS_KEY_HINT,
            )
        if reason == KEY_MISMATCH:
            return ToolFailure(
                "remote_key_mismatch",
                f"remote node {target.id} could not decrypt the command ({reason})",
                hint=KEY_MISMATCH_HINT,
            )
        return ToolFailure(
            "node_rejected",
            f"remote node {target.id} rejected the command: {reason}",
            hint="Check the values and the node firmware version.",
        )
    if reason == "PKI_FAILED":
        return ToolFailure(
            "remote_key_unknown",
            f"the gateway could not encrypt the command for {target.id} ({reason})",
            hint=KEY_UNKNOWN_HINT,
        )
    return ToolFailure(
        "remote_unreachable",
        f"the command did not reach remote node {target.id} ({reason})",
        hint=UNREACHABLE_HINT,
    )


def _probe_outcome(answer: RemoteAnswer) -> ProbeOutcome:
    if answer.state == "answered":
        return "trusted"
    if answer.state == "rejected":
        return "not_trusted" if answer.error_reason in UNTRUSTED_REASONS else "failed"
    return "failed" if answer.state == "failed" else "no_response"


def _probe_next_step(outcome: ProbeOutcome, reason: str | None, firmware: str | None) -> str | None:
    if outcome == "not_trusted":
        return TRUST_HINT
    if outcome == "failed":
        return {
            "PKI_FAILED": KEY_UNKNOWN_HINT,
            NODE_LACKS_KEY: NODE_LACKS_KEY_HINT,
            KEY_MISMATCH: KEY_MISMATCH_HINT,
        }.get(reason or "", UNREACHABLE_HINT)
    if outcome == "no_response":
        return (
            "Wait and check remote_node_list: an answer within 5 minutes is still recorded. "
            "A node that never answers may be out of range, or its refusals may be lost "
            "because it uses another primary channel."
        )
    if not _writable(firmware):
        return (
            f"Remote writes need firmware {format_version(MIN_SUPPORTED_FIRMWARE)} or later; "
            "queries still work."
        )
    return None


def _contact_warnings(record: RemoteNodeRecord, became_trusted: bool) -> list[str]:
    if became_trusted and record.role is not None and record.role != NO_AUTO_FAVORITE_ROLE:
        return [AUTO_FAVORITE_WARNING]
    return []


def _writable(firmware: str | None) -> bool | None:
    version = parse_firmware_version(firmware)
    return None if version is None else is_supported(version)


def _entry(record: RemoteNodeRecord) -> RemoteNodeEntry:
    return RemoteNodeEntry(
        node=record.node_id,
        node_name=record.long_name,
        trust=record.trust,
        firmware_version=record.firmware,
        writable=_writable(record.firmware),
        hw_model=record.hw_model,
        role=record.role,
        last_probe_at=_time(record.last_probe_at),
        last_success_at=_time(record.last_success_at),
        last_error=record.last_error,
        last_error_at=_time(record.last_error_at),
    )


def _shadow(row: RemoteFavorite, names: dict[int, str | None]) -> ShadowFavorite:
    return ShadowFavorite(
        node=f"!{row.favorite_num:08x}",
        name=names.get(row.favorite_num),
        source=row.source,
        state=row.state,
        updated_at=datetime.fromtimestamp(row.updated_at, UTC),
    )


def _time(epoch: int | None) -> datetime | None:
    return datetime.fromtimestamp(epoch, UTC) if epoch else None


def _remote_contact(
    interface: MeshInterfaceLike, request: ContactRequest
) -> admin_pb2.SharedContact:
    """Fill a contact for a remote node from what this gateway knows about the node."""
    current = read_stored_user(interface, request.contact.node_num)
    return merge_contact(request, current)
