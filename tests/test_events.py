import asyncio
import threading

import anyio
from pubsub import pub

from mesh_node_mcp.gateway.events import EventBridge, MeshEvent


def publish_from_thread(topic: str, **data: object) -> None:
    thread = threading.Thread(target=pub.sendMessage, args=(topic,), kwargs=data)
    thread.start()
    thread.join()


def test_events_are_routed_to_the_loop_for_registered_interfaces_only() -> None:
    known, unknown = object(), object()

    async def scenario() -> tuple[list[MeshEvent], set[int]]:
        loop_thread = threading.get_ident()
        received: list[MeshEvent] = []
        threads: set[int] = set()
        bridge = EventBridge(asyncio.get_running_loop())

        def listener(event: MeshEvent) -> None:
            threads.add(threading.get_ident())
            received.append(event)

        bridge.add_listener(listener)
        bridge.start()
        bridge.register(known, "gw-a")
        try:
            publish_from_thread("meshtastic.receive.text", interface=known, packet={"id": 1})
            publish_from_thread("meshtastic.receive.text", interface=unknown, packet={"id": 2})
            publish_from_thread("meshtastic.log.line", line="no interface")
            bridge.unregister(known)
            publish_from_thread("meshtastic.receive.text", interface=known, packet={"id": 3})
            await anyio.sleep(0.05)
        finally:
            bridge.stop()
        assert threads <= {loop_thread}
        return received, threads

    received, _ = anyio.run(scenario)
    assert [(e.gateway_id, e.topic, e.data["packet"]["id"]) for e in received] == [
        ("gw-a", "meshtastic.receive.text", 1)
    ]


def test_failing_listener_does_not_block_others() -> None:
    iface = object()

    async def scenario() -> list[str]:
        seen: list[str] = []
        bridge = EventBridge(asyncio.get_running_loop())

        def broken(event: MeshEvent) -> None:
            raise RuntimeError("listener bug")

        bridge.add_listener(broken)
        bridge.add_listener(lambda event: seen.append(event.gateway_id))
        bridge.start()
        bridge.register(iface, "gw")
        try:
            publish_from_thread("meshtastic.connection.lost", interface=iface)
            await anyio.sleep(0.05)
        finally:
            bridge.stop()
        return seen

    assert anyio.run(scenario) == ["gw"]
