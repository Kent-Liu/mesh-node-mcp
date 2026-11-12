from __future__ import annotations

import base64
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import anyio
import pytest
from meshtastic.protobuf import admin_pb2, channel_pb2, config_pb2, portnums_pb2

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.services.audit import AuditLog
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.probes import ProbeJobService, ProbeJobStatus
from mesh_node_mcp.services.remote import RemoteService
from mesh_node_mcp.services.remote_admin import RemoteAdminSender
from mesh_node_mcp.services.remote_config import (
    CHANNEL_LIST_REUSE_SECONDS,
    CHANNEL_SHIFT_NOTE,
    LEAVES_RADIO_WARNING,
    PRIMARY_CHANNEL_WARNING,
    RemoteConfigService,
    expects_restart,
)
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    GATEWAY_NUM,
    PRIVATE_KEY,
    REGENERATED_PUBLIC_KEY,
    REMOTE_PUBLIC_KEY,
    DirectCaller,
    FakeInterface,
    FakeRemoteNode,
    ManualClock,
    StaticStatusSource,
    add_remote,
    answer_admin,
    connected_status,
    make_message_service,
)

REMOTE_NUM = 0xB5C6D7E8
REMOTE_ID = "!b5c6d7e8"
GATEWAY_KEY = bytes(range(32, 64))
WAIT = 0.05


@dataclass
class Setup:
    service: RemoteConfigService
    jobs: ProbeJobService
    iface: FakeInterface
    node: FakeRemoteNode
    fixture: Any
    clock: ManualClock

    def variants(self) -> list[str | None]:
        return [
            call["data"].WhichOneof("payload_variant")
            for call in self.iface.sent
            if call["portNum"] == portnums_pb2.PortNum.ADMIN_APP
            and call["destinationId"] == REMOTE_NUM
        ]

    def commands(self) -> list[admin_pb2.AdminMessage]:
        return [
            call["data"]
            for call in self.iface.sent
            if call["portNum"] == portnums_pb2.PortNum.ADMIN_APP
            and call["destinationId"] == REMOTE_NUM
            and not call["data"].WhichOneof("payload_variant").startswith("get_")
        ]

    def audit(self) -> list[dict[str, Any]]:
        return self.fixture.database.run_sync(recent_audit)


def setup(*, readback_delay: float = 0, rate_limit: RateLimitConfig | None = None) -> Setup:
    iface = FakeInterface()
    clock = ManualClock()
    node = FakeRemoteNode(
        REMOTE_NUM, clock, admin_keys=[GATEWAY_KEY], nodedb={0xA001, 0xA002, GATEWAY_NUM}
    )
    add_remote(iface, node, name="Hill Site")
    caller = DirectCaller({"gw": iface})
    statuses = [connected_status("gw")]
    fx = make_message_service(caller, statuses, rate_limit=rate_limit)
    answer_admin(iface, fx.acks)
    audit = AuditLog(fx.database)
    remote = RemoteService(
        caller,
        StaticStatusSource(statuses),
        RemoteAdminSender(
            caller,
            fx.acks,
            fx.limiter,
            reply_timeout_seconds=WAIT,
            command_wait_seconds=WAIT,
            clock=clock,
        ),
        fx.runner,
        fx.database,
        audit,
        clock=clock,
        now=lambda: 1_789_600_000 + clock.now,
    )
    jobs = ProbeJobService(caller, StaticStatusSource(statuses), fx.database, fx.diagnostics, audit)
    service = RemoteConfigService(
        caller,
        remote,
        fx.runner,
        fx.admin,
        fx.diagnostics,
        jobs,
        audit,
        readback_delay_seconds=readback_delay,
        readback_spacing_seconds=0,
        clock=clock,
    )
    return Setup(service, jobs, iface, node, fx, clock)


def run[T](fn: Callable[[], Awaitable[T]]) -> T:
    return anyio.run(fn)


def with_jobs[T](s: Setup, body: Callable[[], Awaitable[T]]) -> tuple[T, ProbeJobStatus | None]:
    """Run body while read-back jobs run, then wait for the job it started, if any."""

    async def scenario() -> tuple[T, ProbeJobStatus | None]:
        outcome: list[tuple[T, ProbeJobStatus | None]] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(s.jobs.run)
            result = await body()
            status = None
            job_id = (getattr(result, "detail", None) or {}).get("readback_job_id")
            if job_id is not None:
                for _ in range(200):
                    status = await s.jobs.status(job_id, detail="full")
                    if status.state != "running":
                        break
                    await anyio.sleep(0.01)
            outcome.append((result, status))
            tg.cancel_scope.cancel()
        return outcome[0]

    return anyio.run(scenario)


def confirmed(call: Callable[[str | None], Awaitable[OperationResult]]) -> OperationResult:
    """Preview, check that confirmation is asked for, then confirm."""
    preview = run(lambda: call(None))
    assert preview.status == "confirmation_required"
    assert preview.confirmation_code is not None
    return run(lambda: call(preview.confirmation_code))


# --- config sections ---------------------------------------------------------


def test_config_set_merges_into_the_section_read_from_the_node() -> None:
    s = setup()

    result = run(
        lambda: s.service.set_config("gw", REMOTE_ID, "lora", {"hop_limit": 4}, principal="agent")
    )

    assert result.status == "applied" and result.risk == "write"
    assert [(c.path, c.current, c.new) for c in result.changes] == [("lora.hop_limit", 5, 4)]
    sent = s.commands()[0].set_config.lora
    # The firmware replaces the whole section, so the other values go back unchanged.
    assert (sent.hop_limit, sent.region, sent.tx_power) == (4, config_pb2.Config.LoRaConfig.TW, 14)
    assert s.node.config.lora.hop_limit == 4
    assert result.detail is not None
    assert result.detail["expect_restart"] is False
    assert result.detail["verified"] is True
    assert s.variants() == [
        "get_config_request",
        "get_device_metadata_request",
        "set_config",
        "get_config_request",
    ]
    actions = [row["action"] for row in s.audit()]
    assert actions[:2] == ["remote_config_set", "remote_readback"]


def test_config_set_with_current_values_sends_nothing() -> None:
    s = setup()

    result = run(
        lambda: s.service.set_config("gw", REMOTE_ID, "lora", {"hop_limit": 5}, principal=None)
    )

    assert result.status == "no_change"
    assert s.variants() == ["get_config_request"]


def test_config_set_reports_values_the_node_did_not_take() -> None:
    s = setup()
    s.node.drops_settings = True

    result = run(
        lambda: s.service.set_config("gw", REMOTE_ID, "lora", {"hop_limit": 4}, principal=None)
    )

    assert result.status == "applied"
    assert result.detail is not None
    assert result.detail["verified"] is False
    assert result.detail["mismatched_fields"] == ["lora.hop_limit"]
    assert any("lora.hop_limit" in warning for warning in result.warnings)


def test_dangerous_fields_need_confirmation_and_restarting_writes_are_read_back_later() -> None:
    s = setup()

    def call(code: str | None) -> Awaitable[OperationResult]:
        return s.service.set_config(
            "gw", REMOTE_ID, "lora", {"tx_power": 20}, principal="agent", confirmation_code=code
        )

    preview = run(lambda: call(None))
    assert preview.status == "confirmation_required"
    assert s.commands() == []

    result, job = with_jobs(s, lambda: call(preview.confirmation_code))

    assert result.status == "applied" and result.risk == "dangerous"
    assert result.detail is not None and result.detail["expect_restart"] is True
    assert "verified" not in result.detail
    assert job is not None and job.operation == "remote_readback"
    assert (job.state, job.readback, job.nodes) == ("done", "config.lora", 1)
    assert job.results is not None
    item = job.results[0]
    assert (item.outcome, item.attempts, item.verified) == ("received", 1, True)


def test_readback_job_gives_up_after_three_unanswered_reads() -> None:
    s = setup()
    handle = s.node.handle

    def handle_then_go_quiet(message: Any, key: bytes, num: int) -> Any:
        answer = handle(message, key, num)
        if message.WhichOneof("payload_variant") == "set_owner":
            s.node.silent = True  # it never comes back from the restart
        return answer

    s.node.handle = handle_then_go_quiet  # type: ignore[method-assign]

    result, job = with_jobs(
        s,
        lambda: s.service.set_owner(
            "gw",
            REMOTE_ID,
            long_name="Hill Top",
            short_name=None,
            is_unmessagable=None,
            principal=None,
        ),
    )

    assert result.detail is not None and result.detail["expect_restart"] is True
    assert job is not None and job.results is not None
    item = job.results[0]
    assert (item.outcome, item.attempts, item.verified) == ("no_response", 3, None)


def test_lora_change_leaving_the_gateway_radio_needs_an_explicit_flag() -> None:
    s = setup()
    values = {"modem_preset": "LONG_FAST"}

    with pytest.raises(ToolFailure) as refused:
        run(lambda: s.service.set_config("gw", REMOTE_ID, "lora", values, principal=None))
    assert refused.value.code == "leaves_gateway_radio"

    preview = run(
        lambda: s.service.set_config(
            "gw", REMOTE_ID, "lora", values, leave_gateway_radio=True, principal=None
        )
    )
    assert preview.status == "confirmation_required"
    assert LEAVES_RADIO_WARNING in preview.warnings


def test_lora_change_to_the_gateway_radio_is_allowed_without_the_flag() -> None:
    s = setup()
    s.node.config.lora.modem_preset = config_pb2.Config.LoRaConfig.LONG_FAST

    preview = run(
        lambda: s.service.set_config(
            "gw", REMOTE_ID, "lora", {"modem_preset": "MEDIUM_FAST"}, principal=None
        )
    )

    assert preview.status == "confirmation_required"
    assert LEAVES_RADIO_WARNING not in preview.warnings


def test_keys_cannot_be_set_through_config_set() -> None:
    s = setup()
    key = base64.b64encode(bytes(32)).decode()

    with pytest.raises(ToolFailure) as refused:
        run(
            lambda: s.service.set_config(
                "gw", REMOTE_ID, "security", {"private_key": key}, principal=None
            )
        )

    assert refused.value.code == "invalid_argument"
    assert "remote_security_regenerate_keys" in (refused.value.hint or "")


def test_admin_keys_must_keep_the_gateway() -> None:
    s = setup()
    other = base64.b64encode(bytes(range(200, 232))).decode()
    gateway = base64.b64encode(GATEWAY_KEY).decode()

    with pytest.raises(ToolFailure) as refused:
        run(
            lambda: s.service.set_config(
                "gw", REMOTE_ID, "security", {"admin_key": [other]}, principal=None
            )
        )
    assert refused.value.code == "remote_lockout"

    result = confirmed(
        lambda code: s.service.set_config(
            "gw",
            REMOTE_ID,
            "security",
            {"admin_key": [gateway, other]},
            principal=None,
            confirmation_code=code,
        )
    )
    assert result.status == "applied"
    sent = s.commands()[0].set_config.security
    # The node would make a new key pair if the private key were left out.
    assert sent.private_key == PRIVATE_KEY
    assert s.node.config.security.public_key == REMOTE_PUBLIC_KEY


def test_secrets_are_hidden_in_previews_and_audit() -> None:
    s = setup()

    result, job = with_jobs(
        s,
        lambda: s.service.set_config(
            "gw", REMOTE_ID, "network", {"wifi_psk": "new-secret-1"}, principal=None
        ),
    )

    assert [(c.path, c.current, c.new) for c in result.changes] == [
        ("network.wifi_psk", REDACTED, REDACTED)
    ]
    assert s.node.config.network.wifi_psk == "new-secret-1"
    assert job is not None and job.results is not None and job.results[0].verified is True
    stored = s.fixture.database.run_sync(
        lambda conn: conn.execute("SELECT readback FROM probe_jobs").fetchone()[0]
    )
    assert "new-secret-1" not in stored and "sha256:" in stored
    written = next(row for row in s.audit() if row["action"] == "remote_config_set")
    assert "new-secret-1" not in str(written["parameters"])


def test_module_config_is_merged_too() -> None:
    s = setup()

    result, job = with_jobs(
        s,
        lambda: s.service.set_config(
            "gw", REMOTE_ID, "mqtt", {"address": "broker.example.net"}, principal=None
        ),
    )

    sent = s.commands()[0].set_module_config.mqtt
    assert (sent.address, sent.username) == ("broker.example.net", "meshdev")
    assert result.detail is not None and result.detail["expect_restart"] is True
    assert job is not None and job.readback == "module_config.mqtt"


def test_restart_rules() -> None:
    assert expects_restart("config", "lora", {"hop_limit"}) is False
    assert expects_restart("config", "lora", {"hop_limit", "tx_power"}) is True
    assert expects_restart("config", "device", {"role"}) is True
    assert expects_restart("config", "device", {"node_info_broadcast_secs"}) is False
    assert expects_restart("config", "position", {"gps_update_interval"}) is True
    assert expects_restart("config", "security", {"admin_key"}) is False
    assert expects_restart("module_config", "mqtt", {"address"}) is True
    assert expects_restart("module_config", "statusmessage", {"node_status"}) is False


# --- owner and position ------------------------------------------------------


def test_owner_is_read_and_set_keeping_licensed_mode() -> None:
    s = setup()

    owner = run(lambda: s.service.get_owner("gw", REMOTE_ID, principal=None))
    assert owner.owner["long_name"] == "Hill Site"
    assert "macaddr" not in owner.owner

    result, job = with_jobs(
        s,
        lambda: s.service.set_owner(
            "gw",
            REMOTE_ID,
            long_name="Hill Top",
            short_name=None,
            is_unmessagable=None,
            principal=None,
        ),
    )

    assert [(c.path, c.new) for c in result.changes] == [("owner.long_name", "Hill Top")]
    sent = s.commands()[0].set_owner
    assert (sent.long_name, sent.short_name, sent.is_licensed) == ("Hill Top", "Hill", False)
    assert not sent.HasField("is_unmessagable")
    assert job is not None and job.results is not None and job.results[0].verified is True


def test_fixed_position_is_set_and_cleared() -> None:
    s = setup()
    s.node.config.position.fixed_position = False

    result = run(
        lambda: s.service.set_fixed_position(
            "gw", REMOTE_ID, latitude=25.0330, longitude=121.5654, altitude=10, principal=None
        )
    )

    assert result.status == "applied"
    assert s.node.fixed_position is not None
    assert s.node.fixed_position.latitude_i == 250330000
    assert result.detail is not None and result.detail["verified"] is True

    cleared = run(lambda: s.service.clear_fixed_position("gw", REMOTE_ID, principal=None))
    assert cleared.status == "applied" and s.node.fixed_position is None
    again = run(lambda: s.service.clear_fixed_position("gw", REMOTE_ID, principal=None))
    assert again.status == "no_change"


def test_ignoring_the_gateway_or_the_node_itself_is_refused() -> None:
    s = setup()

    for ref in (f"!{GATEWAY_NUM:08x}", REMOTE_ID):
        with pytest.raises(ToolFailure):
            run(
                lambda r=ref: s.service.set_ignored(
                    "gw", REMOTE_ID, r, ignored=True, principal=None
                )
            )

    result = run(
        lambda: s.service.set_ignored("gw", REMOTE_ID, "!0000a001", ignored=True, principal=None)
    )
    assert result.status == "applied"
    assert s.node.ignored == {0xA001}


# --- channels ------------------------------------------------------------------


def channel_reads(s: Setup) -> int:
    return s.variants().count("get_channel_request")


def add_secondary(s: Setup, index: int, name: str) -> None:
    channel = s.node.channels[index]
    channel.role = channel_pb2.Channel.SECONDARY
    channel.settings.name = name
    channel.settings.psk = bytes(range(16))


def test_channel_list_stops_at_the_first_unused_slot() -> None:
    s = setup()

    listed = run(lambda: s.service.list_channels("gw", REMOTE_ID, index=None, principal=None))

    # Like the Meshtastic app: slots after the first unused one are not read.
    assert [c.role for c in listed.channels] == ["PRIMARY", "SECONDARY", "DISABLED"]
    assert (listed.channels[1].name, listed.channels[1].encryption) == ("Team", "aes256")
    assert listed.unread == []
    assert channel_reads(s) == 3

    one = run(lambda: s.service.list_channels("gw", REMOTE_ID, index=1, principal=None))
    assert [c.index for c in one.channels] == [1]


def test_channel_add_takes_the_first_free_slot() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()
    key = base64.b64encode(bytes(range(16))).decode()

    with pytest.raises(ToolFailure):
        run(
            lambda: s.service.add_channel(
                "gw", REMOTE_ID, ChannelSettingsInput(name="Team", psk="default"), principal=None
            )
        )

    result = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk=f"base64:{key}"), principal=None
        )
    )

    assert result.status == "applied" and result.risk == "write"
    channel = s.node.channels[2]
    assert (channel.role, channel.settings.name) == (channel_pb2.Channel.SECONDARY, "Ops")
    assert result.detail is not None and result.detail["verified"] is True
    written = next(row for row in s.audit() if row["action"] == "remote_channel_add")
    assert key not in str(written["parameters"])


def test_channel_add_waits_for_airtime_after_reading_every_slot() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    # The default burst of 3 is spent by the channel reads, so the write
    # has to wait for the bucket to refill. A fast refill keeps the test short.
    s = setup(rate_limit=RateLimitConfig(burst=3, per_minute=600))

    result = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )

    assert result.status == "applied"
    assert s.node.channels[2].settings.name == "Ops"


def test_channel_add_reads_up_to_the_first_unused_slot_without_a_recent_list() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()

    result = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )

    assert result.status == "applied"
    # Slots 0, 1 and the free slot 2, then the read-back of slot 2.
    assert channel_reads(s) == 4


def test_channel_add_after_a_list_reads_only_the_slot_it_writes() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()
    run(lambda: s.service.list_channels("gw", REMOTE_ID, index=None, principal=None))
    before = channel_reads(s)

    first = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )
    second = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Field", psk="random"), principal=None
        )
    )

    assert (first.status, second.status) == ("applied", "applied")
    assert [c.settings.name for c in s.node.channels[2:4]] == ["Ops", "Field"]
    # Each add: the free slot once before the write and once to read it back.
    assert channel_reads(s) - before == 4
    with pytest.raises(ToolFailure):
        run(
            lambda: s.service.add_channel(
                "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
            )
        )


def test_channel_add_reads_everything_again_when_the_list_is_out_of_date() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()
    run(lambda: s.service.list_channels("gw", REMOTE_ID, index=None, principal=None))
    # Another admin took slot 2 since the list was read.
    add_secondary(s, 2, "Theirs")

    result = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )

    assert result.status == "applied"
    assert [c.settings.name for c in s.node.channels[2:4]] == ["Theirs", "Ops"]


def test_channel_list_is_not_reused_after_ten_minutes() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()
    run(lambda: s.service.list_channels("gw", REMOTE_ID, index=None, principal=None))
    s.clock.advance(CHANNEL_LIST_REUSE_SECONDS + 1)
    before = channel_reads(s)

    run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )

    assert channel_reads(s) - before == 4


def test_channel_set_on_the_primary_name_needs_confirmation() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()

    plain = run(
        lambda: s.service.update_channel(
            "gw",
            REMOTE_ID,
            1,
            ChannelSettingsInput(uplink_enabled=False),
            principal=None,
            confirmation_code=None,
        )
    )
    assert plain.status == "applied" and plain.risk == "write"

    preview = run(
        lambda: s.service.update_channel(
            "gw",
            REMOTE_ID,
            0,
            ChannelSettingsInput(name="Valley"),
            principal=None,
            confirmation_code=None,
        )
    )
    assert preview.status == "confirmation_required"
    assert PRIMARY_CHANNEL_WARNING in preview.warnings


def test_channel_delete_moves_later_channels_down() -> None:
    s = setup()
    add_secondary(s, 2, "Ops")
    add_secondary(s, 3, "Field")
    ops = bytes(s.node.channels[2].settings.SerializeToString())
    field = bytes(s.node.channels[3].settings.SerializeToString())

    with pytest.raises(ToolFailure):
        run(
            lambda: s.service.delete_channel(
                "gw", REMOTE_ID, 0, principal=None, confirmation_code=None
            )
        )

    result = confirmed(
        lambda code: s.service.delete_channel(
            "gw", REMOTE_ID, 1, principal=None, confirmation_code=code
        )
    )

    assert CHANNEL_SHIFT_NOTE in result.warnings
    moved = [bytes(c.settings.SerializeToString()) for c in s.node.channels[1:3]]
    assert moved == [ops, field]
    assert [c.role for c in s.node.channels[1:4]] == [
        channel_pb2.Channel.SECONDARY,
        channel_pb2.Channel.SECONDARY,
        channel_pb2.Channel.DISABLED,
    ]
    assert {c.path.split(".")[0] for c in result.changes} == {
        "channel[1]",
        "channel[2]",
        "channel[3]",
    }
    assert result.detail is not None and result.detail["verified"] is True
    assert [w["index"] for w in result.detail["writes"]] == [1, 2, 3]


def test_deleting_the_last_channel_writes_one_slot() -> None:
    s = setup()

    result = confirmed(
        lambda code: s.service.delete_channel(
            "gw", REMOTE_ID, 1, principal=None, confirmation_code=code
        )
    )

    assert CHANNEL_SHIFT_NOTE not in result.warnings
    assert s.node.channels[1].role == channel_pb2.Channel.DISABLED
    assert len(s.commands()) == 1
    again = run(
        lambda: s.service.delete_channel("gw", REMOTE_ID, 1, principal=None, confirmation_code=None)
    )
    assert again.status == "no_change"


def test_channel_delete_stopped_halfway_reports_what_was_written() -> None:
    s = setup()
    add_secondary(s, 2, "Ops")
    add_secondary(s, 3, "Field")
    handle = s.node.handle
    writes: list[int] = []

    def refuse_second_write(message: admin_pb2.AdminMessage, *args: Any) -> Any:
        if message.WhichOneof("payload_variant") == "set_channel":
            writes.append(message.set_channel.index)
            if len(writes) == 2:
                return "BAD_REQUEST", None
        return handle(message, *args)

    s.node.handle = refuse_second_write  # type: ignore[method-assign]
    preview = run(
        lambda: s.service.delete_channel("gw", REMOTE_ID, 1, principal=None, confirmation_code=None)
    )

    with pytest.raises(ToolFailure) as failed:
        run(
            lambda: s.service.delete_channel(
                "gw", REMOTE_ID, 1, principal=None, confirmation_code=preview.confirmation_code
            )
        )

    assert "slots 1 were already written, 2, 3 were not" in failed.value.message
    assert failed.value.hint is not None and "remote_channel_list" in failed.value.hint
    # Ops now sits in slots 1 and 2; Field was never touched.
    assert [c.settings.name for c in s.node.channels[1:4]] == ["Ops", "Ops", "Field"]


# --- reads before a write ------------------------------------------------------


def test_a_lost_answer_to_a_planning_read_is_asked_for_again() -> None:
    s = setup()
    s.node.lost_answers = 1

    result = run(
        lambda: s.service.set_config("gw", REMOTE_ID, "lora", {"hop_limit": 4}, principal=None)
    )

    assert result.status == "applied"
    assert s.variants() == [
        "get_config_request",
        "get_config_request",
        "get_device_metadata_request",
        "set_config",
        "get_config_request",
    ]


def test_a_planning_read_lost_twice_writes_nothing() -> None:
    s = setup()
    s.node.lost_answers = 2

    with pytest.raises(ToolFailure) as failed:
        run(lambda: s.service.set_config("gw", REMOTE_ID, "lora", {"hop_limit": 4}, principal=None))

    assert failed.value.code == "remote_no_response"
    assert s.variants() == ["get_config_request", "get_config_request"]


def test_a_lost_answer_to_the_session_request_is_asked_for_again() -> None:
    s = setup()
    s.node.lost_answers = 1

    preview = run(
        lambda: s.service.reboot(
            "gw", REMOTE_ID, delay_seconds=0, principal=None, confirmation_code=None
        )
    )
    with_jobs(
        s,
        lambda: s.service.reboot(
            "gw",
            REMOTE_ID,
            delay_seconds=0,
            principal=None,
            confirmation_code=preview.confirmation_code,
        ),
    )

    assert s.node.reboots == [0]
    assert s.variants()[:3] == [
        "get_device_metadata_request",
        "get_device_metadata_request",
        "reboot_seconds",
    ]


def test_channel_list_alone_is_not_asked_for_again() -> None:
    s = setup()
    s.node.lost_answers = 1

    with pytest.raises(ToolFailure) as failed:
        run(lambda: s.service.list_channels("gw", REMOTE_ID, index=None, principal=None))

    assert failed.value.code == "remote_no_response"
    assert channel_reads(s) == 1


def test_a_lost_channel_read_before_an_add_is_asked_for_again() -> None:
    from mesh_node_mcp.services.channel_admin import ChannelSettingsInput

    s = setup()
    s.node.lost_answers = 1

    result = run(
        lambda: s.service.add_channel(
            "gw", REMOTE_ID, ChannelSettingsInput(name="Ops", psk="random"), principal=None
        )
    )

    assert result.status == "applied"
    # Slot 0 twice, slots 1 and 2, then the read-back of slot 2.
    assert channel_reads(s) == 5


# --- keys and reboot -----------------------------------------------------------


def test_regenerated_keys_are_learned_by_the_gateway_again() -> None:
    s = setup()
    old = base64.b64encode(REMOTE_PUBLIC_KEY).decode()
    new = base64.b64encode(REGENERATED_PUBLIC_KEY).decode()

    result = confirmed(
        lambda code: s.service.regenerate_keys(
            "gw", REMOTE_ID, principal=None, confirmation_code=code
        )
    )

    assert [(c.path, c.current) for c in result.changes] == [("security.public_key", old)]
    sent = s.commands()[0].set_config.security
    assert (sent.private_key, sent.public_key) == (b"", b"")
    assert list(sent.admin_key) == [GATEWAY_KEY]
    # The gateway dropped the old entry and learned the new key from the NodeInfo.
    local = [
        m for m in s.iface.admin_messages if m.WhichOneof("payload_variant") == "remove_by_nodenum"
    ]
    assert [m.remove_by_nodenum for m in local] == [REMOTE_NUM]
    assert s.iface.nodesByNum[REMOTE_NUM]["user"]["publicKey"] == new
    assert result.detail is not None and result.detail["new_public_key"] == new


def test_reboot_is_confirmed_and_checked_by_a_job() -> None:
    s = setup()

    preview = run(
        lambda: s.service.reboot(
            "gw", REMOTE_ID, delay_seconds=0, principal=None, confirmation_code=None
        )
    )
    assert preview.status == "confirmation_required"

    _, job = with_jobs(
        s,
        lambda: s.service.reboot(
            "gw",
            REMOTE_ID,
            delay_seconds=0,
            principal=None,
            confirmation_code=preview.confirmation_code,
        ),
    )

    assert s.node.reboots == [0]
    assert job is not None and job.readback == "device_metadata"
    assert job.results is not None and job.results[0].outcome == "received"


def test_readback_job_can_be_cancelled() -> None:
    s = setup(readback_delay=60)

    async def scenario() -> tuple[str, str]:
        states: list[str] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(s.jobs.run)
            result = await s.service.set_config(
                "gw", REMOTE_ID, "mqtt", {"address": "broker.example.net"}, principal=None
            )
            assert result.detail is not None
            job_id = result.detail["readback_job_id"]
            cancelled = await s.jobs.cancel(job_id)
            status = await s.jobs.status(job_id, detail="compact")
            states.extend([cancelled.state, status.state])
            tg.cancel_scope.cancel()
        return states[0], states[1]

    assert run(scenario) == ("cancelled", "cancelled")
