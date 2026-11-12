from __future__ import annotations

import base64
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import anyio
import pytest
from mcp import Client
from meshtastic.protobuf import admin_pb2, config_pb2, portnums_pb2

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.remote import (
    AUTO_FAVORITE_WARNING,
    MAX_RETRANSMIT_WARNING,
    UNKNOWN_NODE_WARNING,
    RemoteService,
)
from mesh_node_mcp.services.remote_admin import RemoteAdminSender
from mesh_node_mcp.services.responses import TOPIC_ROUTING, ResponseTracker
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    GATEWAY_NUM,
    DirectCaller,
    FakeInterface,
    FakeRemoteNode,
    ManualClock,
    StaticStatusSource,
    add_remote,
    answer_admin,
    connected_status,
    make_fixture,
    make_message_service,
)

REMOTE_NUM = 0xB5C6D7E8
REMOTE_ID = "!b5c6d7e8"
GATEWAY_KEY = bytes(range(32, 64))
REPLY_TIMEOUT = 0.05


@dataclass
class Remote:
    service: RemoteService
    iface: FakeInterface
    node: FakeRemoteNode
    clock: ManualClock
    fixture: Any

    @property
    def sent(self) -> list[dict[str, Any]]:
        return [
            call
            for call in self.iface.sent
            if call["portNum"] == portnums_pb2.PortNum.ADMIN_APP
            and call["destinationId"] == REMOTE_NUM
        ]

    def variants(self) -> list[str | None]:
        return [call["data"].WhichOneof("payload_variant") for call in self.sent]

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)


def remote_fixture(
    *,
    trusted: bool = True,
    firmware: str = "2.7.15.567b8ea",
    role: int = config_pb2.Config.DeviceConfig.Role.CLIENT,
    read_only: bool = False,
    rate_limit: RateLimitConfig | None = None,
    reply_timeout: float = REPLY_TIMEOUT,
) -> Remote:
    iface = FakeInterface()
    clock = ManualClock()
    node = FakeRemoteNode(
        REMOTE_NUM,
        clock,
        admin_keys=[GATEWAY_KEY] if trusted else [],
        firmware=firmware,
        role=role,
        nodedb={0xA001, 0xA002, GATEWAY_NUM},
    )
    add_remote(iface, node, name="Hill Site")
    caller = DirectCaller({"gw": iface})
    reasons = [ReadOnlyReason.GATEWAY_CONFIG] if read_only else None
    statuses = [connected_status("gw", read_only_reasons=reasons)]
    fx = make_message_service(caller, statuses, rate_limit=rate_limit)
    answer_admin(iface, fx.acks)
    sender = RemoteAdminSender(
        caller,
        fx.acks,
        fx.limiter,
        reply_timeout_seconds=reply_timeout,
        command_wait_seconds=REPLY_TIMEOUT,
        clock=clock,
    )
    service = RemoteService(
        caller,
        StaticStatusSource(statuses),
        sender,
        fx.runner,
        fx.database,
        AuditLog(fx.database),
        clock=clock,
        now=lambda: 1_789_600_000 + clock.now,
    )
    return Remote(service, iface, node, clock, fx)


def run[T](fn: Callable[[], Awaitable[T]]) -> T:
    return anyio.run(fn)


async def with_late_recorder[T](service: RemoteService, body: Callable[[], Awaitable[T]]) -> T:
    """Run body while the service records late answers in the background."""
    results: list[T] = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(service.run)
        results.append(await body())
        tg.cancel_scope.cancel()
    return results[0]


async def poll[T](read: Callable[[], Awaitable[T]], done: Callable[[T], bool]) -> T:
    """Read until done or about half a second has passed; return the last value."""
    value = await read()
    for _ in range(50):
        if done(value):
            break
        await anyio.sleep(0.01)
        value = await read()
    return value


def test_probe_reports_a_trusted_node_and_records_it() -> None:
    rm = remote_fixture()

    result = run(lambda: rm.service.probe("gw", "Hill Site", principal="agent"))

    assert result.outcome == "trusted"
    assert result.node == REMOTE_ID
    assert result.firmware_version == "2.7.15.567b8ea"
    assert result.writable is True
    assert result.role == "CLIENT"
    assert result.hw_model == "HELTEC_V3"
    assert result.warnings == [AUTO_FAVORITE_WARNING]
    call = rm.sent[0]
    assert call["pkiEncrypted"] is True
    assert call["channelIndex"] == 0
    assert call["wantAck"] is True and call["wantResponse"] is True
    listed = run(lambda: rm.service.list_nodes("gw"))
    assert listed.gateway_public_key == base64.b64encode(GATEWAY_KEY).decode()
    assert [(n.node, n.trust, n.writable) for n in listed.nodes] == [(REMOTE_ID, "trusted", True)]
    assert listed.nodes[0].last_success_at is not None
    audit = rm.audit()[0]
    assert (audit["action"], audit["outcome"], audit["target"]) == (
        "remote_node_probe",
        "success",
        REMOTE_ID,
    )


def test_probe_reports_a_node_that_does_not_hold_the_gateway_key() -> None:
    rm = remote_fixture(trusted=False)

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert result.outcome == "not_trusted"
    assert result.error_reason == "ADMIN_PUBLIC_KEY_UNAUTHORIZED"
    assert result.next_step is not None and "remote_admin_key_info" in result.next_step
    listed = run(lambda: rm.service.list_nodes("gw"))
    assert listed.nodes[0].trust == "not_trusted"
    assert listed.nodes[0].last_error == "ADMIN_PUBLIC_KEY_UNAUTHORIZED"
    assert rm.audit()[0]["outcome"] == "failure"


def test_probe_ignores_the_implicit_ack_of_the_gateway() -> None:
    rm = remote_fixture()
    rm.node.silent = True

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    # The gateway's own NONE routing reply only means a neighbour relayed it.
    assert result.outcome == "no_response"
    assert run(lambda: rm.service.list_nodes("gw")).nodes[0].trust == "unknown"


def test_probe_reports_delivery_failures_without_changing_trust() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.reachable = False

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert result.outcome == "failed"
    assert result.error_reason == "MAX_RETRANSMIT"
    entry = run(lambda: rm.service.list_nodes("gw")).nodes[0]
    assert (entry.trust, entry.last_error) == ("trusted", "MAX_RETRANSMIT")


def test_probe_refuses_a_node_whose_public_key_the_gateway_lacks() -> None:
    rm = remote_fixture()
    del rm.iface.nodesByNum[REMOTE_NUM]["user"]["publicKey"]

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert info.value.code == "remote_key_unknown"
    assert rm.sent == []
    assert rm.audit()[0]["outcome"] == "rejected"


def test_probe_tells_a_node_without_the_gateways_key_from_an_unreachable_one() -> None:
    rm = remote_fixture()
    rm.node.gateway_key = "missing"

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    # The node answered, so range and power are not the problem.
    assert (result.outcome, result.error_reason) == ("failed", "PKI_UNKNOWN_PUBKEY")
    assert result.next_step is not None and "NodeInfo" in result.next_step
    assert "out of range" not in result.next_step


def test_probe_reports_a_node_holding_an_outdated_key_for_the_gateway() -> None:
    rm = remote_fixture()
    rm.node.gateway_key = "outdated"

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert (result.outcome, result.error_reason) == ("failed", "NO_CHANNEL")
    assert result.next_step is not None and "public key" in result.next_step
    assert "out of range" not in result.next_step


def test_remote_requests_name_the_key_problem_in_the_error_code() -> None:
    codes = {}
    for key in ("missing", "outdated"):
        rm = remote_fixture()
        rm.node.gateway_key = key  # type: ignore[assignment]
        with pytest.raises(ToolFailure) as info:
            run(lambda rm=rm: rm.service.get_config("gw", REMOTE_ID, "lora", principal=None))
        codes[key] = info.value.code

    assert codes == {"missing": "remote_key_unknown", "outdated": "remote_key_mismatch"}


def test_gateway_pki_failure_is_reported_as_unknown_key() -> None:
    rm = remote_fixture()
    target = run(lambda: rm.service._sender.resolve("gw", REMOTE_ID))
    del rm.iface.nodesByNum[REMOTE_NUM]["user"]["publicKey"]

    answer = run(
        lambda: rm.service._sender.request(
            target,
            admin_pb2.AdminMessage(get_device_metadata_request=True),
            answer="get_device_metadata_response",
        )
    )

    assert (answer.state, answer.error_reason) == ("failed", "PKI_FAILED")


def test_remote_tools_refuse_read_only_gateways() -> None:
    rm = remote_fixture(read_only=True)

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert info.value.code == "read_only"
    assert rm.sent == []


def test_remote_requests_are_rate_limited_per_packet() -> None:
    rm = remote_fixture(rate_limit=RateLimitConfig(burst=1, per_minute=1))
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert info.value.code == "rate_limited"


def test_target_cannot_be_the_gateway_itself() -> None:
    rm = remote_fixture()

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.probe("gw", f"!{GATEWAY_NUM:08x}", principal=None))

    assert info.value.code == "invalid_argument"


def test_late_probe_answer_is_still_recorded() -> None:
    rm = remote_fixture()
    rm.node.hold = True

    async def scenario() -> Any:
        first = await rm.service.probe("gw", REMOTE_ID, principal=None)
        rm.node.release()
        listed = await poll(
            lambda: rm.service.list_nodes("gw"), lambda r: r.nodes[0].trust == "trusted"
        )
        return first, listed

    first, listed = run(lambda: with_late_recorder(rm.service, scenario))

    assert first.outcome == "no_response"
    entry = listed.nodes[0]
    assert (entry.trust, entry.firmware_version) == ("trusted", "2.7.15.567b8ea")


def test_set_favorite_gets_a_passkey_first_and_records_the_shadow_entry() -> None:
    rm = remote_fixture()

    result = run(
        lambda: rm.service.set_favorite(
            "gw", REMOTE_ID, "Ridge Relay", favorite=True, principal="agent"
        )
    )

    assert result.status == "applied"
    assert rm.variants() == ["get_device_metadata_request", "set_favorite_node"]
    assert rm.sent[1]["data"].session_passkey == rm.node._passkey
    assert 0xA001 in rm.node.favorites
    assert result.detail is not None and result.detail["remote_acknowledged"] is False
    assert result.changes[0].current is None and result.changes[0].new is True
    assert UNKNOWN_NODE_WARNING in result.warnings
    assert AUTO_FAVORITE_WARNING in result.warnings
    assert any("Nodes do not acknowledge" in w for w in result.warnings)
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    entries = {(f.node, f.source, f.state) for f in shadow.favorites}
    assert entries == {
        ("!0000a001", "service", "unconfirmed"),
        (f"!{GATEWAY_NUM:08x}", "auto_admin", "inferred"),
    }
    assert shadow.last_change_at is not None
    assert shadow.snapshot_at is None
    audit = rm.audit()[0]
    assert (audit["action"], audit["outcome"]) == ("remote_node_set_favorite", "success")


def test_set_favorite_reuses_the_passkey_until_it_is_two_minutes_old() -> None:
    rm = remote_fixture()

    def set_favorite(ref: str, value: bool = True) -> Any:
        return run(
            lambda: rm.service.set_favorite("gw", REMOTE_ID, ref, favorite=value, principal=None)
        )

    set_favorite("Ridge Relay")
    rm.clock.advance(60)
    set_favorite("!0000a002")
    rm.clock.advance(70)
    set_favorite("Ridge Relay", False)

    assert rm.variants() == [
        "get_device_metadata_request",
        "set_favorite_node",
        "set_favorite_node",
        "get_device_metadata_request",
        "remove_favorite_node",
    ]
    assert rm.node.favorites == {0xA002, GATEWAY_NUM}


def test_set_favorite_gets_a_new_passkey_once_when_the_node_lost_it() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.drop_session()

    result = run(
        lambda: rm.service.set_favorite("gw", REMOTE_ID, "!0000a002", favorite=True, principal=None)
    )

    assert result.status == "applied"
    assert rm.variants() == [
        "get_device_metadata_request",
        "set_favorite_node",
        "get_device_metadata_request",
        "set_favorite_node",
    ]
    assert 0xA002 in rm.node.favorites


def test_set_favorite_waits_only_the_command_wait_and_records_no_error() -> None:
    # Silence is what success looks like, so the long reply timeout must not apply.
    rm = remote_fixture(reply_timeout=30.0)

    async def scenario() -> Any:
        with anyio.fail_after(5):
            await rm.service.set_favorite(
                "gw", REMOTE_ID, "!0000a001", favorite=True, principal=None
            )
        return await rm.service.list_nodes("gw")

    listed = run(scenario)

    assert 0xA001 in rm.node.favorites
    assert (listed.nodes[0].trust, listed.nodes[0].last_error) == ("trusted", None)


def test_set_favorite_on_a_direct_neighbour_is_not_failed_by_max_retransmit() -> None:
    rm = remote_fixture()
    rm.node.direct = True

    result = run(
        lambda: rm.service.set_favorite("gw", REMOTE_ID, "!0000a001", favorite=True, principal=None)
    )

    assert result.status == "applied"
    assert MAX_RETRANSMIT_WARNING in result.warnings
    assert 0xA001 in rm.node.favorites
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert {f.node: f.state for f in shadow.favorites}["!0000a001"] == "unconfirmed"
    listed = run(lambda: rm.service.list_nodes("gw"))
    assert listed.nodes[0].last_error is None


def test_late_max_retransmit_leaves_the_shadow_entry_alone() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.direct = True
    rm.node.hold = True

    async def scenario() -> Any:
        await rm.service.set_favorite("gw", REMOTE_ID, "!0000a001", favorite=True, principal=None)
        rm.node.release()
        await anyio.sleep(0.2)
        return await rm.service.list_favorites("gw", REMOTE_ID)

    after = run(lambda: with_late_recorder(rm.service, scenario))

    assert {f.node: f.state for f in after.favorites}["!0000a001"] == "unconfirmed"


def test_set_favorite_does_not_take_the_gateways_implicit_ack_as_acceptance() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.acknowledges_commands = True
    rm.node.silent = True

    result = run(
        lambda: rm.service.set_favorite("gw", REMOTE_ID, "!0000a001", favorite=True, principal=None)
    )

    assert result.detail is not None and result.detail["remote_acknowledged"] is False
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert {f.node: f.state for f in shadow.favorites}["!0000a001"] == "unconfirmed"


def test_set_favorite_refuses_firmware_older_than_2_7_15_but_reads_still_work() -> None:
    rm = remote_fixture(firmware="2.6.11.60ec05e")

    with pytest.raises(ToolFailure) as info:
        run(
            lambda: rm.service.set_favorite(
                "gw", REMOTE_ID, "!0000a001", favorite=True, principal=None
            )
        )

    assert info.value.code == "remote_firmware_unsupported"
    assert rm.variants() == ["get_device_metadata_request"]
    config = run(lambda: rm.service.get_config("gw", REMOTE_ID, "lora", principal=None))
    assert config.values["region"] == "TW"


def test_set_favorite_on_a_node_that_does_not_trust_the_gateway() -> None:
    rm = remote_fixture(trusted=False)

    with pytest.raises(ToolFailure) as info:
        run(
            lambda: rm.service.set_favorite(
                "gw", REMOTE_ID, "!0000a001", favorite=True, principal=None
            )
        )

    assert info.value.code == "remote_not_trusted"
    assert rm.variants() == ["get_device_metadata_request"]
    assert rm.audit()[0]["outcome"] == "rejected"
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert shadow.favorites == []


def test_favorite_node_unknown_to_the_gateway_is_accepted_by_id() -> None:
    rm = remote_fixture()

    run(
        lambda: rm.service.set_favorite("gw", REMOTE_ID, "!00c0ffee", favorite=True, principal=None)
    )

    assert rm.sent[-1]["data"].set_favorite_node == 0x00C0FFEE


def test_client_base_nodes_do_not_favorite_the_gateway() -> None:
    rm = remote_fixture(role=config_pb2.Config.DeviceConfig.Role.CLIENT_BASE)

    result = run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))

    assert result.warnings == []
    assert GATEWAY_NUM not in rm.node.favorites
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert shadow.favorites == []


def test_late_favorite_ack_moves_the_shadow_entry_to_accepted() -> None:
    # Firmware that sends the acknowledgement AdminModule intends to.
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.acknowledges_commands = True
    rm.node.hold = True

    async def scenario() -> Any:
        result = await rm.service.set_favorite(
            "gw", REMOTE_ID, "!0000a001", favorite=True, principal=None
        )
        before = await rm.service.list_favorites("gw", REMOTE_ID)
        rm.node.release()
        after = await poll(
            lambda: rm.service.list_favorites("gw", REMOTE_ID),
            lambda r: any(f.state == "accepted" for f in r.favorites),
        )
        return result, before, after

    result, before, after = run(lambda: with_late_recorder(rm.service, scenario))

    assert result.detail is not None and result.detail["remote_acknowledged"] is False
    assert any("Nodes do not acknowledge" in w for w in result.warnings)
    states = {f.node: f.state for f in before.favorites}
    assert states["!0000a001"] == "unconfirmed"
    assert {f.node: f.state for f in after.favorites}["!0000a001"] == "accepted"


def test_late_refusal_restores_the_previous_shadow_entry() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.node.hold = True

    async def scenario() -> Any:
        await rm.service.set_favorite("gw", REMOTE_ID, "!0000a001", favorite=True, principal=None)
        before = await rm.service.list_favorites("gw", REMOTE_ID)
        rm.node.admin_keys = []
        rm.node.release()
        after = await poll(
            lambda: rm.service.list_favorites("gw", REMOTE_ID),
            lambda r: "!0000a001" not in {f.node for f in r.favorites},
        )
        return before, after, await rm.service.list_nodes("gw")

    before, after, listed = run(lambda: with_late_recorder(rm.service, scenario))

    assert "!0000a001" in {f.node for f in before.favorites}
    assert "!0000a001" not in {f.node for f in after.favorites}
    assert listed.nodes[0].trust == "not_trusted"


def test_remote_remove_sends_remove_by_nodenum_and_drops_the_shadow_favorite() -> None:
    rm = remote_fixture()
    run(
        lambda: rm.service.set_favorite("gw", REMOTE_ID, "!0000a001", favorite=True, principal=None)
    )

    result = run(lambda: rm.service.remove_node("gw", REMOTE_ID, "Ridge Relay", principal="agent"))

    assert result.status == "applied"
    assert rm.variants()[-1] == "remove_by_nodenum"
    assert rm.sent[-1]["data"].session_passkey == rm.node._passkey
    assert 0xA001 not in rm.node.nodedb and 0xA001 not in rm.node.favorites
    assert result.detail is not None and result.detail["shadow_state"] == "unconfirmed"
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert [f.node for f in shadow.removed] == ["!0000a001"]
    assert rm.audit()[0]["action"] == "remote_node_remove"


def test_remote_remove_of_a_node_without_shadow_entry_writes_none() -> None:
    rm = remote_fixture()

    result = run(lambda: rm.service.remove_node("gw", REMOTE_ID, "!0000a002", principal=None))

    assert result.detail is not None and "shadow_state" not in result.detail
    assert any("cannot be confirmed" in w for w in result.warnings)
    assert 0xA002 not in rm.node.nodedb
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert shadow.removed == []


@pytest.mark.parametrize("ref", [REMOTE_ID, f"!{GATEWAY_NUM:08x}"])
def test_remote_remove_refuses_the_node_itself_and_the_gateway(ref: str) -> None:
    rm = remote_fixture()

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.remove_node("gw", REMOTE_ID, ref, principal=None))

    assert info.value.code == "invalid_argument" and rm.sent == []


def test_remote_add_fills_fields_from_the_gateways_entry() -> None:
    rm = remote_fixture()
    key = base64.b64encode(bytes(range(1, 33))).decode()

    result = run(
        lambda: rm.service.add_node(
            "gw", REMOTE_ID, node_id="!0000a002", public_key=key, principal=None
        )
    )

    assert result.status == "applied"
    contact = rm.node.contacts[0xA002]
    assert (contact.user.long_name, contact.user.short_name) == ("Valley Base", "VB")
    assert contact.user.role == config_pb2.Config.DeviceConfig.Role.ROUTER
    assert contact.user.public_key == bytes(range(1, 33))
    assert 0xA002 in rm.node.favorites
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert {f.node: f.state for f in shadow.favorites}["!0000a002"] == "unconfirmed"


def test_remote_add_of_the_gateway_sends_its_current_key() -> None:
    rm = remote_fixture()
    rm.iface.nodes[f"!{GATEWAY_NUM:08x}"]["user"]["publicKey"] = base64.b64encode(
        GATEWAY_KEY
    ).decode()

    run(lambda: rm.service.add_node("gw", REMOTE_ID, node_id=f"!{GATEWAY_NUM:08x}", principal=None))

    assert rm.node.contacts[GATEWAY_NUM].user.public_key == GATEWAY_KEY


def test_remote_add_on_client_base_or_as_ignored_writes_no_new_favorite() -> None:
    rm = remote_fixture(role=config_pb2.Config.DeviceConfig.Role.CLIENT_BASE)

    result = run(
        lambda: rm.service.add_node(
            "gw", REMOTE_ID, node_id="!0000b001", long_name="Hill Top", principal=None
        )
    )
    assert result.detail is not None and "shadow_state" not in result.detail

    result = run(
        lambda: rm.service.add_node(
            "gw", REMOTE_ID, node_id="!0000b002", ignored=True, principal=None
        )
    )
    assert rm.node.contacts[0xB002].should_ignore is True
    shadow = run(lambda: rm.service.list_favorites("gw", REMOTE_ID))
    assert shadow.favorites == [] and shadow.removed == []


@pytest.mark.parametrize(
    "arguments",
    [
        {"node_id": REMOTE_ID},
        {"node_id": "!0000b003", "contact_url": "https://meshtastic.org/v/#AA"},
        {"node_id": "!0000b003", "short_name": "TOOLONG"},
    ],
)
def test_remote_add_rejects_bad_arguments_before_sending(arguments: dict[str, Any]) -> None:
    rm = remote_fixture()

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.add_node("gw", REMOTE_ID, principal=None, **arguments))

    assert info.value.code == "invalid_argument" and rm.sent == []


def test_remote_add_refused_by_an_untrusting_node() -> None:
    rm = remote_fixture(trusted=False)

    with pytest.raises(ToolFailure) as info:
        run(
            lambda: rm.service.add_node(
                "gw", REMOTE_ID, node_id="!0000b001", long_name="Hill Top", principal=None
            )
        )

    assert info.value.code == "remote_not_trusted"
    assert rm.variants() == ["get_device_metadata_request"]


def test_remote_config_get_returns_one_section_with_secrets_redacted() -> None:
    rm = remote_fixture()

    security = run(lambda: rm.service.get_config("gw", REMOTE_ID, "security", principal=None))
    mqtt = run(lambda: rm.service.get_config("gw", REMOTE_ID, "mqtt", principal=None))

    assert security.values["private_key"] == REDACTED
    assert security.redacted_fields == ["config.security.private_key"]
    assert mqtt.values["password"] == REDACTED
    assert mqtt.values["address"] == "mqtt.example.org"
    assert [call["data"].WhichOneof("payload_variant") for call in rm.sent] == [
        "get_config_request",
        "get_module_config_request",
    ]
    assert rm.audit()[0]["action"] == "remote_config_get"


def test_remote_config_get_rejects_unknown_sections_before_sending() -> None:
    rm = remote_fixture()

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.get_config("gw", REMOTE_ID, "radio", principal=None))

    assert info.value.code == "invalid_argument"
    assert rm.sent == []


def test_remote_config_get_without_an_answer() -> None:
    rm = remote_fixture()
    rm.node.silent = True

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.get_config("gw", REMOTE_ID, "lora", principal=None))

    assert info.value.code == "remote_no_response"


def test_shadow_list_of_a_connected_gateway_is_its_own_nodedb() -> None:
    rm = remote_fixture()

    shadow = run(lambda: rm.service.list_favorites("gw", f"!{GATEWAY_NUM:08x}"))

    assert [(f.node, f.source, f.state) for f in shadow.favorites] == [
        ("!0000a001", "direct", "confirmed")
    ]
    assert shadow.favorites[0].name == "Ridge Relay"
    assert shadow.snapshot_at is not None


def test_node_list_counts_entries_of_an_earlier_gateway_key() -> None:
    rm = remote_fixture()
    run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    rm.iface.localNode.localConfig.security.public_key = bytes(range(96, 128))

    listed = run(lambda: rm.service.list_nodes("gw"))

    assert listed.nodes == []
    assert listed.entries_for_other_keys == 1


def test_admin_key_info_shows_the_key_and_the_cli_command() -> None:
    rm = remote_fixture()

    info = run(lambda: rm.service.admin_key_info("gw"))

    key = base64.b64encode(GATEWAY_KEY).decode()
    assert info.public_key == key
    assert info.remote_admin_available is True
    assert any(f"security.admin_key base64:{key}" in step for step in info.instructions)


def test_admin_key_info_reports_licensed_gateways() -> None:
    rm = remote_fixture()
    rm.iface.nodesByNum[GATEWAY_NUM]["user"]["isLicensed"] = True

    info = run(lambda: rm.service.admin_key_info("gw"))

    assert info.remote_admin_available is False
    assert any("licensed" in problem for problem in info.problems)
    with pytest.raises(ToolFailure) as failure:
        run(lambda: rm.service.probe("gw", REMOTE_ID, principal=None))
    assert failure.value.code == "remote_admin_unavailable"


def test_wait_for_remote_tells_refusals_from_delivery_failures() -> None:
    tracker = ResponseTracker()

    def routing(packet_id: int, from_num: int, reason: str) -> None:
        packet = {
            "from": from_num,
            "decoded": {"requestId": packet_id, "routing": {"errorReason": reason}},
        }
        tracker.on_event(MeshEvent("gw", TOPIC_ROUTING, {"packet": packet}))

    routing(1, GATEWAY_NUM, "NONE")
    routing(1, REMOTE_NUM, "ADMIN_BAD_SESSION_KEY")
    routing(2, GATEWAY_NUM, "MAX_RETRANSMIT")

    async def wait(packet_id: int) -> Any:
        return await tracker.wait_for_remote(
            "gw", packet_id, topic=TOPIC_ROUTING, target_num=REMOTE_NUM, timeout_seconds=0.05
        )

    refused = run(lambda: wait(1))
    undelivered = run(lambda: wait(2))

    assert (refused.error_reason, refused.error_from_target) == ("ADMIN_BAD_SESSION_KEY", True)
    assert (undelivered.error_reason, undelivered.error_from_target) == ("MAX_RETRANSMIT", False)


def test_remote_tools_over_mcp() -> None:
    iface = FakeInterface()
    services, _ = make_fixture(DirectCaller({"gw": iface}))
    server = create_mcp_server(services)

    async def scenario() -> Any:
        async with Client(server) as client:
            return await client.call_tool("remote_admin_key_info", {"gateway": "gw"})

    result = run(scenario)

    assert result.is_error is False
    assert result.structured_content["public_key"] == base64.b64encode(GATEWAY_KEY).decode()


def test_remote_set_time_sends_the_time_after_the_passkey_round_trip() -> None:
    rm = remote_fixture()
    rm.clock.advance(40)

    result = run(lambda: rm.service.set_time("gw", REMOTE_ID, principal="agent"))

    assert result.status == "applied" and result.risk == "write"
    assert rm.variants() == ["get_device_metadata_request", "set_time_only"]
    assert rm.sent[-1]["data"].session_passkey == rm.node._passkey
    assert result.detail is not None
    assert result.detail["time_sent"] == rm.node.clock_set_to == 1_789_600_000 + rm.clock.now
    assert result.detail["remote_acknowledged"] is False
    assert any("cannot be confirmed" in w for w in result.warnings)
    assert any("30 minutes" in w for w in result.warnings)
    assert rm.audit()[0]["action"] == "remote_node_set_time"


def test_remote_set_time_refused_by_an_untrusting_node() -> None:
    rm = remote_fixture(trusted=False)

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.set_time("gw", REMOTE_ID, principal=None))

    assert info.value.code == "remote_not_trusted"
    assert rm.node.clock_set_to is None


def test_remote_connection_status_shares_the_get_flow() -> None:
    rm = remote_fixture()

    result = run(lambda: rm.service.connection_status("gw", REMOTE_ID, principal=None))

    assert (result.node, result.node_name) == (REMOTE_ID, "Hill Site")
    assert result.interfaces["wifi"]["status"]["ip_address"] == "192.168.1.30"
    assert result.interfaces["bluetooth"]["pin"] == REDACTED
    assert rm.variants() == ["get_device_connection_status_request"]
    assert rm.audit()[0]["action"] == "remote_node_connection_status"
    listed = run(lambda: rm.service.list_nodes("gw"))
    assert [n.trust for n in listed.nodes] == ["trusted"]


def test_remote_connection_status_without_an_answer() -> None:
    rm = remote_fixture()
    rm.node.silent = True

    with pytest.raises(ToolFailure) as info:
        run(lambda: rm.service.connection_status("gw", REMOTE_ID, principal=None))

    assert info.value.code == "remote_no_response"
    assert rm.audit()[0]["action"] == "remote_node_connection_status"
