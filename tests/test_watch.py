"""The watch list, the samples kept for it, and retention."""

from typing import Any

import anyio
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.services.operations import OperationStatus
from mesh_node_mcp.services.watch import (
    SampleRecorder,
    WatchSet,
    sample_from_packet,
)
from mesh_node_mcp.storage.repositories import delete_samples_before
from tests.fakes import DirectCaller, FakeInterface, make_fixture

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
    def __init__(self) -> None:
        services, fixture = make_fixture(DirectCaller({"gw": FakeInterface()}))
        self.services = services
        self.database = fixture.database
        self.watched = WatchSet()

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
    watch = setup.services.watch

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
    watch = setup.services.watch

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


def test_a_node_outside_the_nodedb_can_be_watched_by_id() -> None:
    setup = Recorded()
    watch = setup.services.watch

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
    watch = setup.services.watch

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
