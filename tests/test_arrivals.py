from datetime import UTC, datetime

import anyio

from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.services.arrivals import BUCKET_SECONDS, ArrivalIndex
from mesh_node_mcp.services.nodes import HeardTracker, NodeService
from mesh_node_mcp.storage.database import IN_MEMORY, Database
from mesh_node_mcp.storage.repositories import delete_arrivals_before
from tests.fakes import NOW_EPOCH, DirectCaller, FakeInterface

NOW = datetime.fromtimestamp(NOW_EPOCH, UTC)


def database() -> Database:
    db = Database(IN_MEMORY)
    db.open()
    return db


def packet_event(num: int, *, mqtt: bool = False, gateway: str = "gw") -> MeshEvent:
    packet: dict = {"from": num}
    if mqtt:
        packet["viaMqtt"] = True
    return MeshEvent(gateway, "meshtastic.receive.position", {"packet": packet})


def index_at(db: Database, now: float) -> tuple[ArrivalIndex, list[float]]:
    clock = [now]
    return ArrivalIndex(db, clock=lambda: clock[0]), clock


def test_counts_each_path_within_the_window() -> None:
    async def scenario():
        index, _ = index_at(database(), NOW_EPOCH)
        index.on_event(packet_event(0xA001))
        index.on_event(packet_event(0xA001))
        index.on_event(packet_event(0xA001, mqtt=True))
        index.on_event(packet_event(0xA002, mqtt=True))
        return await index.window("gw", 60)

    window = anyio.run(scenario)
    assert window.counts == {0xA001: (2, 1), 0xA002: (0, 1)}


def test_pending_counts_survive_a_flush_and_a_new_index() -> None:
    async def scenario():
        db = database()
        index, _ = index_at(db, NOW_EPOCH)
        index.on_event(packet_event(0xA001))
        await index.flush()
        index.on_event(packet_event(0xA001))
        fresh, _ = index_at(db, NOW_EPOCH)
        return (await index.window("gw", 60)).counts, (await fresh.window("gw", 60)).counts

    live, restarted = anyio.run(scenario)
    assert live == {0xA001: (2, 0)}
    assert restarted == {0xA001: (1, 0)}


def test_packets_older_than_the_window_are_not_counted() -> None:
    async def scenario():
        index, clock = index_at(database(), NOW_EPOCH - 3 * 3600)
        index.on_event(packet_event(0xA001))
        clock[0] = NOW_EPOCH
        index.on_event(packet_event(0xA002))
        return await index.window("gw", 60)

    assert anyio.run(scenario).counts == {0xA002: (1, 0)}


def test_window_is_complete_only_when_data_reaches_back_to_its_start() -> None:
    async def scenario():
        index, clock = index_at(database(), NOW_EPOCH - 2 * 3600)
        index.on_event(packet_event(0xA001))
        clock[0] = NOW_EPOCH
        return await index.window("gw", 60), await index.window("gw", 4 * 60)

    short, long = anyio.run(scenario)
    assert short.complete is True
    assert long.complete is False


def test_window_is_complete_when_data_starts_in_its_first_bucket() -> None:
    first = (int(NOW_EPOCH) - 3600) // BUCKET_SECONDS * BUCKET_SECONDS

    async def scenario():
        index, clock = index_at(database(), first)
        index.on_event(packet_event(0xA001))
        clock[0] = NOW_EPOCH
        return await index.window("gw", 60)

    assert anyio.run(scenario).complete is True


def test_empty_index_is_never_complete() -> None:
    index, _ = index_at(database(), NOW_EPOCH)
    assert anyio.run(index.window, "gw", 60).complete is False


def test_gateways_are_kept_apart_and_can_be_forgotten() -> None:
    async def scenario():
        index, _ = index_at(database(), NOW_EPOCH)
        index.on_event(packet_event(0xA001, gateway="gw"))
        index.on_event(packet_event(0xA001, gateway="other"))
        await index.flush()
        await index.forget_gateway("gw")
        return await index.window("gw", 60), await index.window("other", 60)

    gone, kept = anyio.run(scenario)
    assert gone.counts == {} and kept.counts == {0xA001: (1, 0)}


def test_other_events_and_packets_without_sender_are_ignored() -> None:
    async def scenario():
        index, _ = index_at(database(), NOW_EPOCH)
        index.on_event(MeshEvent("gw", "meshtastic.node.updated", {"packet": {"from": 1}}))
        index.on_event(MeshEvent("gw", "meshtastic.receive.text", {"packet": {}}))
        return await index.window("gw", 60)

    assert anyio.run(scenario).counts == {}


def test_old_buckets_are_pruned() -> None:
    async def scenario():
        db = database()
        index, clock = index_at(db, NOW_EPOCH - 10 * 86400)
        index.on_event(packet_event(0xA001))
        clock[0] = NOW_EPOCH
        index.on_event(packet_event(0xA002))
        await index.flush()
        removed = await db.run(lambda c: delete_arrivals_before(c, int(NOW_EPOCH) - 7 * 86400))
        return removed, await index.window("gw", 20 * 24 * 60)

    removed, window = anyio.run(scenario)
    assert removed == 1
    assert window.counts == {0xA002: (1, 0)}


def test_pruning_keeps_the_bucket_the_cutoff_falls_in() -> None:
    # The window starts at the bucket holding its start time, so pruning that bucket
    # right after a retention pass made a window as long as the retention incomplete.
    async def scenario():
        db = database()
        index, clock = index_at(db, NOW_EPOCH - 10 * 86400)
        while clock[0] < NOW_EPOCH:
            index.on_event(packet_event(0xA001))
            clock[0] += 300
        await index.flush()
        clock[0] = NOW_EPOCH + 123
        cutoff = int(clock[0]) - 7 * 86400
        await db.run(lambda c: delete_arrivals_before(c, cutoff))
        return await index.window("gw", 7 * 24 * 60)

    window = anyio.run(scenario)
    assert window.complete is True
    assert window.counts[0xA001][0] >= 7 * 24 * 12


class ForgetDuringWrite:
    """A database that removes the gateway while a flush is writing its counts."""

    def __init__(self, db: Database) -> None:
        self.db = db
        self.index: ArrivalIndex | None = None

    async def run(self, fn):
        index, self.index = self.index, None
        if index is not None:
            await index.forget_gateway("gw")
        return await self.db.run(fn)


def test_counts_of_a_gateway_removed_during_a_flush_are_not_written_back() -> None:
    async def scenario():
        db = database()
        racing = ForgetDuringWrite(db)
        index = ArrivalIndex(racing, clock=lambda: NOW_EPOCH)  # pyright: ignore[reportArgumentType]
        index.on_event(packet_event(0xA001))
        racing.index = index
        await index.flush()
        return await ArrivalIndex(db, clock=lambda: NOW_EPOCH).window("gw", 60)

    assert anyio.run(scenario).counts == {}


def test_bucket_is_ten_minutes() -> None:
    assert BUCKET_SECONDS == 600


def test_node_list_classifies_paths_over_the_window() -> None:
    async def scenario():
        index, _ = index_at(database(), NOW_EPOCH)
        tracker = HeardTracker()
        events = [
            packet_event(0xA001),
            packet_event(0xA002, mqtt=True),
            packet_event(0xA002),
            packet_event(0xA002, mqtt=True),
        ]
        for event in events:
            event.data["packet"]["rxTime"] = NOW_EPOCH
            index.on_event(event)
            tracker.on_event(event)
        service = NodeService(DirectCaller({"gw": FakeInterface()}), tracker, index)
        return await service.list_nodes("gw", heard_within_minutes=60, now=NOW)

    result = anyio.run(scenario)
    rows = {n.id: n for n in result.nodes}
    assert (rows["!0000a002"].window_lora, rows["!0000a002"].window_mqtt) == (1, 2)
    assert (rows["!0000a001"].window_lora, rows["!0000a001"].window_mqtt) == (1, 0)
    assert result.path_window is not None and result.path_window.minutes == 60
    assert result.path_window.complete is False  # the index only has data from now
    counts = result.counts
    assert counts.window_lora_only == 1
    assert counts.window_mqtt_only == 0
    assert counts.window_mixed == 1
    assert counts.window_unknown == 0
