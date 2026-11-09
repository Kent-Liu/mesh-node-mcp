"""The watch list, the samples kept for it, and retention."""

import time
from typing import Any

import anyio
import pytest
from mcp import Client

from mesh_node_mcp.config import DEFAULT_WATCH_RETENTION_DAYS
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.services.watch import (
    SampleRecorder,
    WatchService,
    WatchSet,
    sample_from_packet,
)
from mesh_node_mcp.storage.repositories import (
    SampleRecord,
    delete_samples_before,
    insert_sample,
)
from tests.fakes import (
    DirectCaller,
    FakeInterface,
    StaticStatusSource,
    connected_status,
    make_fixture,
    make_services,
)

RELAY = 0xA001
RELAY_ID = "!0000a001"
RECEIVED_AT = 1_789_600_000


def packet(kind_payload: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "from": RELAY,
        "to": 0xFFFFFFFF,
        "id": 0x4242,
        "channel": 1,
        "rxSnr": 6.25,
        "rxRssi": -92,
        "hopStart": 3,
        "hopLimit": 2,
        "decoded": kind_payload,
    }
    base.update(overrides)
    return base


def test_position_sample_keeps_the_reception_details() -> None:
    record = sample_from_packet(
        "gw",
        "position",
        packet({"position": {"latitudeI": 250300000, "latitude": 25.03, "altitude": 12}}),
        RECEIVED_AT,
    )
    assert record is not None
    assert record.kind == "position" and record.variant is None
    assert record.payload == {"latitude_i": 250300000, "latitude": 25.03, "altitude": 12}
    assert (record.rx_snr, record.rx_rssi, record.hops, record.channel_index) == (
        6.25,
        -92,
        1,
        1,
    )
    assert record.time == RECEIVED_AT
    assert record.via_mqtt is False


def test_telemetry_variant_is_taken_from_the_packet() -> None:
    record = sample_from_packet(
        "gw",
        "telemetry",
        packet(
            {
                "telemetry": {
                    "time": 1_789_000_000,
                    "deviceMetrics": {"batteryLevel": 84, "voltage": 3.9, "raw": object()},
                }
            }
        ),
        RECEIVED_AT,
    )
    assert record is not None
    assert record.variant == "device"
    # The protobuf object the SDK attaches is not storable and not wanted.
    assert record.payload == {"battery_level": 84, "voltage": 3.9}


def test_a_telemetry_variant_this_release_does_not_know_is_still_stored() -> None:
    """W-5: firmware moves metrics between variants and adds new ones."""
    record = sample_from_packet(
        "gw",
        "telemetry",
        packet({"telemetry": {"soilWaterMetrics": {"soilMoisture": 41, "soilTemperature": 18.5}}}),
        RECEIVED_AT,
    )
    assert record is not None
    assert record.variant == "soil_water"
    # The field names are what queries use, whichever variant carries them.
    assert record.payload == {"soil_moisture": 41, "soil_temperature": 18.5}


def test_empty_and_unparsed_packets_are_not_stored() -> None:
    assert sample_from_packet("gw", "position", packet({}), RECEIVED_AT) is None
    assert sample_from_packet("gw", "telemetry", packet({"telemetry": {}}), RECEIVED_AT) is None
    assert sample_from_packet("gw", "position", packet({"position": {}}), RECEIVED_AT) is None


def test_nested_contents_are_cleaned() -> None:
    record = sample_from_packet(
        "gw",
        "neighborinfo",
        packet(
            {
                "neighborinfo": {
                    "nodeId": RELAY,
                    "neighbors": [{"nodeId": 7, "snr": -3.5, "raw": object()}],
                }
            }
        ),
        RECEIVED_AT,
    )
    assert record is not None
    assert record.payload == {
        "node_id": RELAY,
        "neighbors": [{"node_id": 7, "snr": -3.5}],
    }


def test_missing_hop_fields_leave_hops_unknown() -> None:
    record = sample_from_packet(
        "gw",
        "routing",
        packet({"routing": {"errorReason": "NONE"}}, hopStart=None, hopLimit=None, id=None),
        RECEIVED_AT,
    )
    assert record is not None
    assert record.hops is None and record.packet_id is None


class Recorded:
    """A watch service, its in-memory list and a database, wired as the app does."""

    def __init__(self) -> None:
        self.iface = FakeInterface()
        caller = DirectCaller({"gw": self.iface})
        _, fixture = make_fixture(caller)
        self.database = fixture.database
        self.watched = WatchSet()
        self.watch = WatchService(
            caller,
            StaticStatusSource([connected_status("gw")]),
            fixture.database,
            fixture.runner,
            self.watched,
            retention_days=DEFAULT_WATCH_RETENTION_DAYS,
        )

    async def drain(self, events: list[MeshEvent]) -> None:
        """Feed events through a recorder and wait for them to be stored."""
        recorder = SampleRecorder(self.database, self.watched)
        async with anyio.create_task_group() as tg:
            tg.start_soon(recorder.run)
            for event in events:
                recorder.on_event(event)
            await anyio.sleep(0.05)
            tg.cancel_scope.cancel()

    def rows(self) -> list[dict[str, Any]]:
        return self.database.run_sync(
            lambda conn: [dict(r) for r in conn.execute("SELECT * FROM node_samples")]
        )


def telemetry_event(gateway_id: str, *, packet_id: int, battery: int) -> MeshEvent:
    return MeshEvent(
        gateway_id,
        "meshtastic.receive.telemetry",
        {
            "packet": packet(
                {"telemetry": {"deviceMetrics": {"batteryLevel": battery}}}, id=packet_id
            )
        },
    )


def test_only_watched_nodes_are_recorded() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    events = [
        telemetry_event("gw", packet_id=1, battery=90),
        # Same node, but through a gateway that does not watch it.
        telemetry_event("other", packet_id=2, battery=90),
        MeshEvent(
            "gw",
            "meshtastic.receive.telemetry",
            {
                "packet": packet(
                    {"telemetry": {"deviceMetrics": {"batteryLevel": 50}}}, **{"from": 0xB002}
                )
            },
        ),
        # Text messages are the message recorder's job, not the sample recorder's.
        MeshEvent("gw", "meshtastic.receive.text", {"packet": packet({"text": "hi"})}),
    ]
    anyio.run(setup.drain, events)
    rows = setup.rows()
    assert [(row["gateway_id"], row["node_num"], row["kind"]) for row in rows] == [
        ("gw", RELAY, "telemetry")
    ]


def test_a_resent_packet_is_stored_once() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    anyio.run(
        setup.drain,
        [
            telemetry_event("gw", packet_id=7, battery=90),
            telemetry_event("gw", packet_id=7, battery=90),
            telemetry_event("gw", packet_id=8, battery=89),
        ],
    )
    assert len(setup.rows()) == 2


def test_add_lists_and_remove() -> None:
    setup = Recorded()
    watch = setup.watch

    async def body() -> None:
        added = await watch.add("gw", "Ridge Relay", label="solar node", principal="desktop")
        assert added.status is OperationStatus.APPLIED
        assert added.detail == {
            "node": RELAY_ID,
            "name": "Ridge Relay",
            "note": "Only packets received from now on are stored.",
        }
        again = await watch.add("gw", RELAY_ID)
        assert again.status is OperationStatus.NO_CHANGE

        listed = await watch.list_entries("gw")
        assert listed.retention_days == 90
        assert listed.kinds == [
            "neighborinfo",
            "nodeinfo",
            "position",
            "routing",
            "telemetry",
            "traceroute",
        ]
        entry = listed.entries[0]
        assert (entry.node, entry.node_num, entry.name) == (RELAY_ID, RELAY, "Ridge Relay")
        assert entry.label == "solar node"
        assert entry.samples == 0 and entry.last_sample is None

        removed = await watch.remove("gw", RELAY_ID)
        assert removed.status is OperationStatus.APPLIED
        assert (await watch.list_entries("gw")).entries == []
        assert (await watch.remove("gw", RELAY_ID)).status is OperationStatus.NO_CHANGE

    anyio.run(body)


def test_samples_are_counted_per_entry_and_survive_removal() -> None:
    setup = Recorded()
    watch = setup.watch

    async def body() -> None:
        await watch.add("gw", RELAY_ID)
        setup.watched.add("gw", RELAY)
        await setup.drain([telemetry_event("gw", packet_id=11, battery=80)])
        entry = (await watch.list_entries()).entries[0]
        assert entry.samples == 1
        assert entry.first_sample is not None and entry.last_sample == entry.first_sample

        await watch.remove("gw", RELAY_ID)
        # Taking a node off the list keeps what was already stored.
        assert len(setup.rows()) == 1

    anyio.run(body)


def battery_event(packet_id: int, battery: int, *, mqtt: bool = False) -> MeshEvent:
    event = telemetry_event("gw", packet_id=packet_id, battery=battery)
    if mqtt:
        event.data["packet"]["viaMqtt"] = True
    return event


def test_list_reports_health_over_the_window() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        await setup.drain(
            [
                battery_event(1, 90),
                battery_event(2, 85, mqtt=True),
                battery_event(3, 80),
            ]
        )
        listed = await setup.watch.list_entries("gw", since_hours=24)
        assert listed.window_hours == 24
        entry = listed.entries[0]
        assert (entry.window_samples, entry.window_lora, entry.window_mqtt) == (3, 2, 1)
        assert entry.battery_percent == 80 and entry.external_power is False
        assert entry.battery_change == -10
        assert entry.battery_updated_at is not None
        assert entry.nodedb_present is True

    anyio.run(body)


def test_external_power_is_reported_and_left_out_of_the_battery_change() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        await setup.drain([battery_event(1, 90), battery_event(2, 70), battery_event(3, 101)])
        entry = (await setup.watch.list_entries("gw")).entries[0]
        assert entry.battery_percent is None and entry.external_power is True
        assert entry.battery_change == -20

    anyio.run(body)


def test_samples_older_than_the_window_do_not_count() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        old = sample_from_packet(
            "gw",
            "telemetry",
            packet({"telemetry": {"deviceMetrics": {"batteryLevel": 50}}}, id=9),
            int(time.time()) - 5 * 3600,
        )
        assert old is not None
        await setup.database.run(lambda conn: insert_sample(conn, old))
        await setup.drain([battery_event(1, 90)])
        entry = (await setup.watch.list_entries("gw", since_hours=1)).entries[0]
        assert entry.window_samples == 1 and entry.battery_change is None
        assert entry.samples == 2

    anyio.run(body)


def test_name_and_last_contact_survive_the_node_leaving_the_nodedb() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        await setup.drain([battery_event(1, 90)])
        present = (await setup.watch.list_entries("gw")).entries[0]
        assert present.nodedb_present is True and present.name == "Ridge Relay"

        del setup.iface.nodes[RELAY_ID]
        del setup.iface.nodesByNum[RELAY]
        gone = (await setup.watch.list_entries("gw")).entries[0]
        assert gone.nodedb_present is False
        assert gone.name == "Ridge Relay"
        assert gone.last_heard == gone.last_sample
        assert gone.via_mqtt is None

    anyio.run(body)


def test_a_name_missing_from_an_older_entry_is_filled_in_from_the_nodedb() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        await setup.database.run(
            lambda conn: conn.execute("UPDATE watch_list SET long_name = NULL")
        )
        assert (await setup.watch.list_entries("gw")).entries[0].name == "Ridge Relay"
        del setup.iface.nodes[RELAY_ID]
        del setup.iface.nodesByNum[RELAY]
        assert (await setup.watch.list_entries("gw")).entries[0].name == "Ridge Relay"

    anyio.run(body)


def test_a_node_info_packet_refreshes_the_stored_name() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", RELAY_ID)
        info = MeshEvent(
            "gw",
            "meshtastic.receive.user",
            {"packet": packet({"user": {"longName": "Ridge Relay 2", "shortName": "RR2"}}, id=5)},
        )
        await setup.drain([info])
        del setup.iface.nodes[RELAY_ID]
        del setup.iface.nodesByNum[RELAY]
        entry = (await setup.watch.list_entries("gw")).entries[0]
        assert entry.name == "Ridge Relay 2"

    anyio.run(body)


def test_a_node_never_heard_has_no_health_to_report() -> None:
    setup = Recorded()

    async def body() -> None:
        await setup.watch.add("gw", "!0000dead", label="to deploy")
        entry = (await setup.watch.list_entries("gw")).entries[0]
        assert entry.name is None and entry.nodedb_present is False
        assert entry.last_heard is None and entry.battery_percent is None
        assert entry.external_power is False and entry.battery_change is None
        assert entry.window_samples == 0 and entry.window_lora == 0

    anyio.run(body)


def test_a_node_outside_the_nodedb_can_be_watched_by_id() -> None:
    setup = Recorded()
    watch = setup.watch

    async def body() -> None:
        result = await watch.add("gw", "!0000dead")
        assert result.status is OperationStatus.APPLIED
        assert result.detail is not None and result.detail["name"] is None
        with pytest.raises(ToolFailure) as info:
            await watch.add("gw", "Nowhere Node")
        assert info.value.code == "node_not_found"

    anyio.run(body)


def test_removing_a_gateway_forgets_its_watch_list() -> None:
    setup = Recorded()
    watch = setup.watch

    async def body() -> None:
        await watch.add("gw", RELAY_ID)
        await watch.forget_gateway("gw")
        assert (await watch.list_entries()).entries == []
        assert ("gw", RELAY) not in setup.watched

    anyio.run(body)


def test_retention_removes_old_samples_only() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    old = RECEIVED_AT - 100 * 86400

    async def body() -> None:
        await setup.drain([telemetry_event("gw", packet_id=21, battery=70)])
        setup.database.run_sync(
            lambda conn: conn.execute("UPDATE node_samples SET time = ?", (old,))
        )
        await setup.drain([telemetry_event("gw", packet_id=22, battery=71)])
        cutoff = RECEIVED_AT - 90 * 86400
        removed = setup.database.run_sync(lambda conn: delete_samples_before(conn, cutoff))
        assert removed == 1
        assert len(setup.rows()) == 1

    anyio.run(body)


def stored_sample(
    setup: Recorded, *, minutes_ago: int, kind: str = "telemetry", **values: Any
) -> None:
    """Write one sample directly, so a history can span days without waiting."""
    record = SampleRecord(
        gateway_id="gw",
        node_num=RELAY,
        time=RECEIVED_AT - minutes_ago * 60,
        kind=kind,
        variant="device" if kind == "telemetry" else None,
        packet_id=None,
        rx_snr=-7.5,
        hops=1,
        payload=values,
    )
    setup.database.run_sync(lambda conn: insert_sample(conn, record))


def test_history_returns_a_series_and_a_summary_per_field() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    for minutes, battery, voltage in (
        (24 * 60, 95, 4.1),
        (18 * 60, 88, 4.0),
        (12 * 60, 80, 3.9),
        (6 * 60, 71, 3.8),
        (30, 64, 3.7),
    ):
        stored_sample(setup, minutes_ago=minutes, battery_level=battery, voltage=voltage)

    async def body() -> None:
        result = await setup.watch.history(
            "gw",
            RELAY_ID,
            fields=["batteryLevel", "voltage", "temperature"],
            since_hours=48,
            now=RECEIVED_AT,
        )
        assert result.total_samples == 5
        assert result.watched is True
        # Field names are accepted in either spelling.
        battery = next(s for s in result.summary if s.field == "battery_level")
        assert (battery.samples, battery.min, battery.max) == (5, 64.0, 95.0)
        assert (battery.first, battery.last, battery.change) == (95.0, 64.0, -31.0)
        assert battery.average == 79.6
        assert [s.field for s in result.summary] == ["battery_level", "voltage"]
        # A field none of the samples carry is named rather than silently absent.
        assert result.missing_fields == ["temperature"]
        assert result.interval_minutes == 48 * 60 // 60
        assert 1 < len(result.series) <= 60
        assert result.series[0].time < result.series[-1].time
        assert result.series[-1].values["battery_level"] == 64.0
        assert result.samples == []

    anyio.run(body)


def test_series_intervals_average_what_falls_into_them() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    stored_sample(setup, minutes_ago=50, battery_level=80)
    stored_sample(setup, minutes_ago=40, battery_level=70)
    stored_sample(setup, minutes_ago=10, battery_level=60)

    async def body() -> None:
        result = await setup.watch.history(
            "gw",
            RELAY_ID,
            fields=["battery_level"],
            since_hours=1,
            interval_minutes=30,
            now=RECEIVED_AT,
        )
        assert result.interval_minutes == 30
        assert [point.values["battery_level"] for point in result.series] == [75.0, 60.0]

    anyio.run(body)


def test_history_without_fields_returns_the_newest_samples() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    stored_sample(setup, minutes_ago=30, battery_level=70)
    stored_sample(setup, minutes_ago=10, battery_level=69)
    stored_sample(setup, minutes_ago=5, kind="position", latitude=25.03)

    async def body() -> None:
        result = await setup.watch.history("gw", RELAY_ID, limit=2, now=RECEIVED_AT)
        assert result.total_samples == 3
        assert result.truncated is True
        assert [item.kind for item in result.samples] == ["position", "telemetry"]
        assert result.samples[0].values == {"latitude": 25.03}
        assert (result.samples[0].snr, result.samples[0].hops) == (-7.5, 1)
        assert result.series == [] and result.summary == []

        only_telemetry = await setup.watch.history(
            "gw", RELAY_ID, kind="telemetry", now=RECEIVED_AT
        )
        assert only_telemetry.total_samples == 2
        assert only_telemetry.truncated is False

    anyio.run(body)


def test_history_of_an_unwatched_node_says_so() -> None:
    setup = Recorded()

    async def body() -> None:
        result = await setup.watch.history("gw", RELAY_ID, now=RECEIVED_AT)
        assert result.watched is False
        assert result.total_samples == 0
        assert result.note is not None and "watch_add" in result.note

    anyio.run(body)


def test_history_ignores_samples_outside_the_period_and_non_numeric_fields() -> None:
    setup = Recorded()
    setup.watched.add("gw", RELAY)
    stored_sample(setup, minutes_ago=5 * 24 * 60, battery_level=99)
    stored_sample(setup, minutes_ago=30, battery_level=50)
    stored_sample(setup, minutes_ago=20, kind="routing", error_reason="NONE")

    async def body() -> None:
        result = await setup.watch.history(
            "gw",
            RELAY_ID,
            fields=["battery_level", "error_reason"],
            since_hours=24,
            now=RECEIVED_AT,
        )
        assert result.total_samples == 2
        summary = {s.field: s for s in result.summary}
        assert summary["battery_level"].samples == 1
        # A reason code has no trend, so it is not turned into a number.
        assert result.missing_fields == ["error_reason"]

    anyio.run(body)


def test_watch_tools_through_an_mcp_client() -> None:
    server = create_mcp_server(make_services(DirectCaller({"gw": FakeInterface()})))

    async def scenario() -> None:
        async with Client(server) as client:
            added = await client.call_tool("watch_add", {"gateway": "gw", "node": RELAY_ID})
            assert added.is_error is False
            assert added.structured_content is not None
            assert added.structured_content["status"] == "applied"

            listed = await client.call_tool("watch_list", {})
            assert listed.structured_content is not None
            assert listed.structured_content["entries"][0]["node"] == RELAY_ID

            history = await client.call_tool(
                "watch_history",
                {"gateway": "gw", "node": RELAY_ID, "fields": ["battery_level"]},
            )
            assert history.is_error is False
            assert history.structured_content is not None
            assert history.structured_content["watched"] is True
            assert history.structured_content["missing_fields"] == ["battery_level"]

            removed = await client.call_tool("watch_remove", {"gateway": "gw", "node": RELAY_ID})
            assert removed.structured_content is not None
            assert removed.structured_content["status"] == "applied"

    anyio.run(scenario)
