from collections.abc import Awaitable, Callable
from typing import Any

import anyio
import pytest

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.services.messages import (
    BROADCAST_NUM,
    MessageFeed,
    MessageRecorder,
    SendResult,
    validate_text,
)
from mesh_node_mcp.storage.repositories import recent_audit
from tests.fakes import (
    GATEWAY_NUM,
    NOW_EPOCH,
    DirectCaller,
    FakeInterface,
    MessageFixture,
    connected_status,
    make_message_service,
)

RELAY = 0xA001


def routing_event(request_id: int, from_num: int, reason: str | None = None) -> MeshEvent:
    routing: dict[str, Any] = {} if reason is None else {"errorReason": reason}
    packet = {"from": from_num, "decoded": {"requestId": request_id, "routing": routing}}
    return MeshEvent("gw", "meshtastic.receive.routing", {"packet": packet})


def text_event(packet_id: int, text: str, **extra: Any) -> MeshEvent:
    packet = {
        "id": packet_id,
        "from": RELAY,
        "to": BROADCAST_NUM,
        "rxTime": NOW_EPOCH,
        "rxSnr": 5.5,
        "rxRssi": -90,
        "hopStart": 3,
        "hopLimit": 2,
        "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": text},
        **extra,
    }
    return MeshEvent("gw", "meshtastic.receive.text", {"packet": packet})


def fixture(iface: FakeInterface, **kwargs: Any) -> MessageFixture:
    reasons = kwargs.pop("read_only_reasons", None)
    return make_message_service(
        DirectCaller({"gw": iface}),
        [connected_status("gw", read_only_reasons=reasons)],
        **kwargs,
    )


def send(fx: MessageFixture, **kwargs: Any) -> SendResult:
    async def scenario() -> SendResult:
        return await fx.service.send("gw", kwargs.pop("text", "hello mesh"), **kwargs)

    return anyio.run(scenario)


def audit(fx: MessageFixture) -> list[dict[str, Any]]:
    return fx.database.run_sync(recent_audit)


@pytest.mark.parametrize(
    ("text", "ok"),
    [
        ("hi", True),
        ("a" * 150, True),
        ("a" * 151, False),
        ("中" * 50, True),
        ("中" * 51, False),
        ("  ", False),
    ],
)
def test_validate_text_counts_utf8_bytes(text: str, ok: bool) -> None:
    if ok:
        validate_text(text)
    else:
        with pytest.raises(ToolFailure) as info:
            validate_text(text)
        assert info.value.code == "invalid_argument"


def test_broadcast_with_implicit_ack_arriving_before_wait() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    iface.on_send = lambda packet_id, call: fx.acks.on_event(routing_event(packet_id, GATEWAY_NUM))

    result = send(fx, channel_index=1, principal="desktop")

    assert iface.sent == [
        {"text": "hello mesh", "destinationId": BROADCAST_NUM, "wantAck": True, "channelIndex": 1}
    ]
    assert result.to == "broadcast"
    assert result.delivery == "relayed"
    entry = audit(fx)[0]
    assert (entry["action"], entry["outcome"], entry["principal"]) == (
        "message_send",
        "success",
        "desktop",
    )
    assert "relayed" in entry["detail"]
    assert "hello mesh" not in (entry["parameters"] or "")


def test_direct_message_waits_past_implicit_ack_for_delivery() -> None:
    iface = FakeInterface()
    fx = fixture(iface)

    async def scenario() -> SendResult:
        async def acknowledge() -> None:
            while not iface.sent:
                await anyio.sleep(0.01)
            packet_id = iface.next_packet_id - 1
            fx.acks.on_event(routing_event(packet_id, GATEWAY_NUM))
            await anyio.sleep(0.05)
            fx.acks.on_event(routing_event(packet_id, RELAY))

        results: list[SendResult] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(acknowledge)
            results.append(await fx.service.send("gw", "direct", to="RR1", ack_timeout_seconds=5))
        return results[0]

    result = anyio.run(scenario)
    assert iface.sent[0]["destinationId"] == RELAY
    assert (result.to, result.delivery) == ("!0000a001", "delivered")


def test_direct_message_only_relayed_before_timeout() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    iface.on_send = lambda packet_id, call: fx.acks.on_event(routing_event(packet_id, GATEWAY_NUM))
    result = send(fx, to="!0000a001", ack_timeout_seconds=0.1)
    assert result.delivery == "relayed"


def test_nak_reports_failure() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    iface.on_send = lambda packet_id, call: fx.acks.on_event(
        routing_event(packet_id, GATEWAY_NUM, "MAX_RETRANSMIT")
    )
    result = send(fx, to="!0000a001")
    assert (result.delivery, result.error_reason) == ("failed", "MAX_RETRANSMIT")
    assert audit(fx)[0]["outcome"] == "failure"


def run_with_late_acks[T](fx: MessageFixture, scenario: Callable[[], Awaitable[T]]) -> T:
    async def main() -> T:
        results: list[T] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(fx.service.run)
            results.append(await scenario())
            tg.cancel_scope.cancel()
        return results[0]

    return anyio.run(main)


def test_acknowledgement_after_the_wait_still_updates_the_record() -> None:
    # Over several hops an acknowledgement can take longer than the caller waits.
    iface = FakeInterface()
    fx = fixture(iface, late_ack_seconds=5)

    async def scenario() -> tuple[SendResult, list[str | None]]:
        result = await fx.service.send("gw", "direct", to="!0000a001", ack_timeout_seconds=0.1)
        fx.acks.on_event(routing_event(result.packet_id, RELAY))
        await anyio.sleep(0.1)
        listed = await fx.service.list_messages("gw")
        return result, [m.delivery for m in listed.messages]

    result, deliveries = run_with_late_acks(fx, scenario)
    assert result.delivery == "no_ack"
    assert deliveries == ["delivered"]


def test_late_acknowledgement_is_not_awaited_forever() -> None:
    iface = FakeInterface()
    fx = fixture(iface, late_ack_seconds=0.2)

    async def scenario() -> list[str | None]:
        result = await fx.service.send("gw", "direct", to="!0000a001", ack_timeout_seconds=0.1)
        await anyio.sleep(0.3)
        fx.acks.on_event(routing_event(result.packet_id, RELAY))
        await anyio.sleep(0.1)
        listed = await fx.service.list_messages("gw")
        return [m.delivery for m in listed.messages]

    assert run_with_late_acks(fx, scenario) == ["no_ack"]


def test_no_ack_and_no_wait() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    assert send(fx, ack_timeout_seconds=0.05).delivery == "no_ack"
    assert send(fx, wait_for_ack=False).delivery == "sent"


def test_acks_for_other_packets_or_gateways_are_ignored() -> None:
    iface = FakeInterface()
    fx = fixture(iface)

    def on_send(packet_id: int, call: dict[str, Any]) -> None:
        fx.acks.on_event(routing_event(packet_id + 1, GATEWAY_NUM))
        other = routing_event(packet_id, GATEWAY_NUM)
        fx.acks.on_event(MeshEvent("other-gw", other.topic, other.data))

    iface.on_send = on_send
    assert send(fx, ack_timeout_seconds=0.05).delivery == "no_ack"


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"channel_index": 2}, "invalid_argument"),
        ({"channel_index": 5}, "invalid_argument"),
        ({"to": "!a1b2c3d4"}, "invalid_argument"),
        ({"to": "Valley Base"}, "node_ambiguous"),
        ({"to": "nobody"}, "node_not_found"),
        ({"text": "x" * 300}, "invalid_argument"),
    ],
)
def test_invalid_requests_are_rejected_before_transmitting(kwargs: dict, code: str) -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    with pytest.raises(ToolFailure) as info:
        send(fx, **kwargs)
    assert info.value.code == code
    assert iface.sent == []
    assert audit(fx)[0]["outcome"] == "rejected"


def test_read_only_gateway_does_not_transmit() -> None:
    iface = FakeInterface()
    fx = fixture(iface, read_only_reasons=[ReadOnlyReason.FIRMWARE_UNSUPPORTED])
    with pytest.raises(ToolFailure) as info:
        send(fx)
    assert info.value.code == "read_only"
    assert iface.sent == []


def test_rate_limit_applies_only_to_transmissions() -> None:
    iface = FakeInterface()
    fx = fixture(iface, rate_limit=RateLimitConfig(burst=2, per_minute=1))
    with pytest.raises(ToolFailure):
        send(fx, channel_index=2)  # invalid requests do not use up the budget
    send(fx, wait_for_ack=False)
    send(fx, wait_for_ack=False)
    with pytest.raises(ToolFailure) as info:
        send(fx, wait_for_ack=False)
    assert info.value.code == "rate_limited"
    assert info.value.hint is not None and "Retry in" in info.value.hint
    assert len(iface.sent) == 2


def test_unknown_gateway() -> None:
    fx = fixture(FakeInterface())

    async def scenario() -> None:
        await fx.service.send("nope", "hi")

    with pytest.raises(ToolFailure) as info:
        anyio.run(scenario)
    assert info.value.code == "gateway_not_found"


def test_recorder_stores_received_text_once() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    recorder = MessageRecorder(fx.database)

    async def scenario() -> Any:
        async with anyio.create_task_group() as tg:
            tg.start_soon(recorder.run)
            recorder.on_event(text_event(77, "first"))
            recorder.on_event(text_event(77, "first"))  # replayed after reconnect
            recorder.on_event(text_event(78, "to me", to=GATEWAY_NUM, channel=0))
            recorder.on_event(routing_event(1, RELAY))  # not a text message
            await anyio.sleep(0.2)
            tg.cancel_scope.cancel()
        await fx.service.send("gw", "reply", wait_for_ack=False)
        return await fx.service.list_messages("gw")

    result = anyio.run(scenario)
    assert [m.text for m in result.messages] == ["reply", "to me", "first"]
    reply, direct, first = result.messages
    assert reply.direction == "out" and reply.from_id == "!a1b2c3d4" and reply.delivery == "sent"
    assert direct.to == "!a1b2c3d4"
    assert first.to == "broadcast"
    assert (first.from_name, first.snr, first.rssi, first.hops) == ("Ridge Relay", 5.5, -90, 1)


def test_feed_announces_each_stored_message_once() -> None:
    fx = fixture(FakeInterface())
    feed = MessageFeed()
    announced: list[Any] = []
    feed.add_listener(announced.append)

    def broken(record: Any) -> None:
        raise RuntimeError("listener bug")

    feed.add_listener(broken)
    recorder = MessageRecorder(fx.database, feed)

    async def scenario() -> None:
        async with anyio.create_task_group() as tg:
            tg.start_soon(recorder.run)
            recorder.on_event(text_event(77, "first"))
            recorder.on_event(text_event(77, "first"))  # replayed after reconnect
            recorder.on_event(text_event(78, "second"))
            await anyio.sleep(0.2)
            tg.cancel_scope.cancel()

    anyio.run(scenario)
    # A failing listener neither stops the recorder nor hides messages from the others.
    assert [r.text for r in announced] == ["first", "second"]
    stored = {m.text: m.id for m in anyio.run(fx.service.list_messages, "gw").messages}
    assert [r.id for r in announced] == [stored["first"], stored["second"]]


def test_list_messages_filters() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    recorder = MessageRecorder(fx.database)

    async def scenario() -> dict[str, list[str]]:
        async with anyio.create_task_group() as tg:
            tg.start_soon(recorder.run)
            recorder.on_event(text_event(1, "ch0"))
            recorder.on_event(text_event(2, "ch1", channel=1))
            await anyio.sleep(0.2)
            tg.cancel_scope.cancel()
        svc = fx.service
        return {
            "channel": [m.text for m in (await svc.list_messages("gw", channel_index=1)).messages],
            "node": [m.text for m in (await svc.list_messages("gw", node="RR1")).messages],
            "hex": [m.text for m in (await svc.list_messages("gw", node="0000a001")).messages],
            "out": [m.text for m in (await svc.list_messages("gw", direction="out")).messages],
        }

    result = anyio.run(scenario)
    assert result["channel"] == ["ch1"]
    assert sorted(result["node"]) == sorted(result["hex"]) == ["ch0", "ch1"]
    assert result["out"] == []


def test_received_messages_use_service_clock_not_node_clock() -> None:
    from mesh_node_mcp.services.messages import incoming_record

    packet = text_event(9, "late clock", rxTime=NOW_EPOCH - 8).data["packet"]
    record = incoming_record("gw", packet, NOW_EPOCH)
    assert record is not None and record.time == NOW_EPOCH

    unset = text_event(10, "no clock", rxTime=0).data["packet"]
    record = incoming_record("gw", unset, NOW_EPOCH)
    assert record is not None and record.time == NOW_EPOCH


def test_reply_received_after_send_is_listed_after_it() -> None:
    iface = FakeInterface()
    fx = fixture(iface)
    recorder = MessageRecorder(fx.database)

    async def scenario() -> list[str]:
        await fx.service.send("gw", "ping", wait_for_ack=False)
        async with anyio.create_task_group() as tg:
            tg.start_soon(recorder.run)
            # The node's clock runs behind, so rxTime predates the send.
            recorder.on_event(text_event(11, "pong", rxTime=NOW_EPOCH - 3600))
            await anyio.sleep(0.2)
            tg.cancel_scope.cancel()
        return [m.text for m in (await fx.service.list_messages("gw")).messages]

    assert anyio.run(scenario) == ["pong", "ping"]
