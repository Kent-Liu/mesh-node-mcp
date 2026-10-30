"""Chat mode: relaying a conversation by long polling or through a webhook."""

import itertools
import time
from collections.abc import Awaitable, Callable
from typing import Any

import anyio
import pytest
from mcp import Client

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.events import MeshEvent
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.services.chat import ChatService, number_parts, split_message, split_text
from mesh_node_mcp.services.messages import BROADCAST_NUM, MessageFeed, MessageRecorder
from mesh_node_mcp.services.webhook_transport import PostOutcome
from tests.fakes import (
    GATEWAY_NUM,
    DirectCaller,
    FakeInterface,
    FakeWebhookSender,
    StaticStatusSource,
    connected_status,
    make_message_service,
    make_services,
    make_webhook_service,
)

RELAY = 0xA001
OTHER = 0xB002
URL = "https://hooks.example.com/mesh"
SECRET = "s" * 24


# --- Splitting ----------------------------------------------------------------


def test_short_text_is_one_part() -> None:
    assert split_text("  hello mesh  ") == ["hello mesh"]


def test_long_text_splits_at_spaces_within_the_limit() -> None:
    text = " ".join(f"word{i:03d}" for i in range(60))  # 479 bytes
    parts = split_text(text, 200)
    assert len(parts) == 3
    assert all(len(p.encode()) <= 200 for p in parts)
    assert " ".join(parts) == text
    assert all(p.startswith("word") and not p.endswith(" ") for p in parts)


def test_cjk_text_is_split_on_character_boundaries() -> None:
    text = "中" * 100  # 300 bytes, no break opportunity
    parts = split_text(text, 200)
    assert [len(p.encode()) for p in parts] == [198, 102]
    assert "".join(parts) == text


def test_cjk_text_prefers_full_width_punctuation() -> None:
    first = "今天天氣很好" * 8 + "。"  # 147 bytes
    text = first + "我們" * 30  # 180 more bytes
    parts = split_text(text, 200)
    assert parts[0] == first
    assert "".join(parts) == text


def test_emoji_are_not_broken() -> None:
    text = "🙂" * 60  # 4 bytes each
    parts = split_text(text, 200)
    assert [len(p) for p in parts] == [50, 10]


def test_text_that_fits_one_message_has_no_marker() -> None:
    text = "中" * 50  # 150 bytes
    assert number_parts(split_message(text)) == [text]


def test_split_parts_are_numbered_within_the_limit() -> None:
    text = "中" * 51  # 153 bytes
    parts = number_parts(split_message(text))
    assert parts == ["(1/2) " + "中" * 48, "(2/2) " + "中" * 3]
    assert all(len(p.encode()) <= 150 for p in parts)


# --- Service ------------------------------------------------------------------


def text_event(packet_id: int, text: str, **extra: Any) -> MeshEvent:
    packet = {
        "id": packet_id,
        "from": RELAY,
        "to": BROADCAST_NUM,
        "rxSnr": 5.5,
        "rxRssi": -90,
        "hopStart": 3,
        "hopLimit": 3,
        "decoded": {"portnum": "TEXT_MESSAGE_APP", "text": text},
        **extra,
    }
    return MeshEvent("gw", "meshtastic.receive.text", {"packet": packet})


def routing_event(request_id: int, from_num: int) -> MeshEvent:
    packet = {"from": from_num, "decoded": {"requestId": request_id, "routing": {}}}
    return MeshEvent("gw", "meshtastic.receive.routing", {"packet": packet})


class Setup:
    def __init__(
        self,
        *,
        idle_seconds: float = 600,
        rate_limit: RateLimitConfig | None = None,
        read_only: bool = False,
        outcomes: list[PostOutcome] | None = None,
        ack_timeout_seconds: float = 0.3,
        **chat_options: Any,
    ) -> None:
        chat_options.setdefault("part_interval_seconds", 0)
        self.iface = FakeInterface()
        reasons = [ReadOnlyReason.FIRMWARE_UNSUPPORTED] if read_only else None
        statuses = [connected_status("gw", read_only_reasons=reasons)]
        caller = DirectCaller({"gw": self.iface})
        self.fx = make_message_service(caller, statuses, rate_limit=rate_limit)
        self.sender = FakeWebhookSender(outcomes)
        self.webhooks = make_webhook_service(caller, statuses, self.fx.database, self.sender)
        self.chat = ChatService(
            caller,
            StaticStatusSource(statuses),
            self.fx.database,
            self.fx.service,
            self.webhooks,
            idle_seconds=idle_seconds,
            ack_timeout_seconds=ack_timeout_seconds,
            **chat_options,
        )
        self.webhooks.attach_chats(self.chat)
        feed = MessageFeed()
        feed.add_listener(self.chat.on_message)
        feed.add_listener(self.webhooks.on_message)
        self.recorder = MessageRecorder(self.fx.database, feed)
        self.next_packet = 100

    def hear_relay_of_last_sent(self, relay: int = RELAY) -> None:
        packet_id = self.iface.next_packet_id - 1
        self.fx.acks.on_event(routing_event(packet_id, relay))

    def receive(self, text: str, **extra: Any) -> None:
        self.next_packet += 1
        self.recorder.on_event(text_event(self.next_packet, text, **extra))

    def run[T](self, scenario: Callable[[], Awaitable[T]]) -> T:
        """Run a scenario with the recorder, chat and webhook background tasks going."""

        async def main() -> T:
            results: list[T] = []
            async with anyio.create_task_group() as tg:
                tg.start_soon(self.recorder.run)
                tg.start_soon(self.fx.service.run)
                tg.start_soon(self.chat.run)
                tg.start_soon(self.webhooks.run)
                results.append(await scenario())
                tg.cancel_scope.cancel()
            return results[0]

        try:
            return anyio.run(main)
        except BaseExceptionGroup as group:
            if len(group.exceptions) == 1:
                raise group.exceptions[0] from None
            raise


def test_poll_chat_returns_channel_messages_as_they_arrive() -> None:
    setup = Setup()

    async def scenario() -> tuple[Any, Any, Any]:
        setup.receive("before the chat")
        await anyio.sleep(0.1)
        start = await setup.chat.start("agent-a", "gw", channel_index=0)
        chat_id = start.chat.chat_id

        async def later() -> None:
            await anyio.sleep(0.1)
            setup.receive("on another channel", channel=1)
            setup.receive("direct to the gateway", to=GATEWAY_NUM)
            setup.receive("hello chat")

        updates: list[Any] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(later)
            updates.append(await setup.chat.wait("agent-a", chat_id, timeout_seconds=5))
        await anyio.sleep(0.1)
        second = await setup.chat.wait("agent-a", chat_id, timeout_seconds=0.2)
        return start, updates[0], second

    start, first, second = setup.run(scenario)
    assert start.chat.delivery == "poll"
    assert (start.chat.kind, start.chat.channel_name) == ("channel", "MediumFast")
    assert [m.text for m in start.recent] == ["before the chat"]
    assert "chat_wait" in start.next_step
    assert [m.text for m in first.messages] == ["hello chat"]
    assert first.messages[0].from_name == "Ridge Relay"
    # Nothing is returned twice, and a timeout is an empty result, not an error.
    assert second.messages == [] and second.active


def test_direct_chat_only_returns_the_peer_s_direct_messages() -> None:
    setup = Setup()

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw", to="RR1")
        setup.receive("broadcast from the peer")
        setup.receive("dm from the peer", to=GATEWAY_NUM)
        setup.receive("dm from someone else", to=GATEWAY_NUM, **{"from": OTHER})
        await anyio.sleep(0.2)
        return start, await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=1)

    start, update = setup.run(scenario)
    assert (start.chat.kind, start.chat.peer, start.chat.peer_name) == (
        "direct",
        "!0000a001",
        "Ridge Relay",
    )
    assert [m.text for m in update.messages] == ["dm from the peer"]


def test_send_relays_text_and_reports_delivery_later() -> None:
    setup = Setup()

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw", to="RR1", channel_index=1)
        chat_id = start.chat.chat_id
        sent = await setup.chat.send("agent-a", chat_id, "are you there?")
        packet_id = sent.sent[0].packet_id
        setup.fx.acks.on_event(routing_event(packet_id, RELAY))
        later = await setup.chat.wait("agent-a", chat_id, timeout_seconds=0.5)
        return sent, later

    sent, later = setup.run(scenario)
    assert setup.iface.sent == [
        {"text": "are you there?", "destinationId": RELAY, "wantAck": True, "channelIndex": 1}
    ]
    assert [p.text for p in sent.sent] == ["are you there?"]
    assert sent.deliveries == []
    assert [(d.message_id, d.delivery) for d in later.deliveries] == [
        (sent.sent[0].message_id, "delivered")
    ]


def test_long_text_is_sent_in_parts() -> None:
    setup = Setup()
    text = "中" * 150  # 450 bytes

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        return await setup.chat.send("agent-a", start.chat.chat_id, text)

    result = setup.run(scenario)
    assert [p.text[:6] for p in result.sent] == ["(1/4) ", "(2/4) ", "(3/4) ", "(4/4) "]
    assert [len(p.text) for p in result.sent] == [54, 54, 54, 12]
    assert [c["text"] for c in setup.iface.sent] == [p.text for p in result.sent]
    assert result.unsent_text is None


def test_each_part_waits_until_the_previous_one_is_heard() -> None:
    # Sent back to back, a later part is lost on air while neighbours are still
    # relaying the earlier one.
    setup = Setup(ack_timeout_seconds=5)
    text = "中" * 120  # three parts

    async def scenario() -> list[int]:
        start = await setup.chat.start("agent-a", "gw")
        counts: list[int] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(setup.chat.send, "agent-a", start.chat.chat_id, text)
            for _ in range(3):
                await anyio.sleep(0.1)
                counts.append(len(setup.iface.sent))
                setup.hear_relay_of_last_sent()
        return counts

    assert setup.run(scenario) == [1, 2, 3]


def test_parts_are_spaced_even_when_each_is_heard_at_once() -> None:
    # Right after relaying a part, a neighbour may transmit something of its
    # own, such as a bot answering it, and cannot hear the next part meanwhile.
    setup = Setup(ack_timeout_seconds=5, part_interval_seconds=0.3)
    text = "中" * 120  # three parts

    async def scenario() -> list[float]:
        start = await setup.chat.start("agent-a", "gw")
        times: list[float] = []

        async def hear_each_part() -> None:
            while len(times) < 3:
                await anyio.sleep(0.01)
                if len(setup.iface.sent) > len(times):
                    times.append(time.monotonic())
                    setup.hear_relay_of_last_sent()

        async with anyio.create_task_group() as tg:
            tg.start_soon(hear_each_part)
            await setup.chat.send("agent-a", start.chat.chat_id, text)
        return times

    times = setup.run(scenario)
    assert all(later - earlier >= 0.28 for earlier, later in itertools.pairwise(times))


def test_direct_message_parts_follow_the_first_relay_not_the_peer_s_ack() -> None:
    # Over several hops the peer's acknowledgement can take tens of seconds;
    # the next part only has to wait until the air near the gateway is clear.
    setup = Setup(ack_timeout_seconds=5, part_gap_seconds=5)
    text = "中" * 120  # three parts

    async def scenario() -> list[int]:
        start = await setup.chat.start("agent-a", "gw", to="RR1")
        counts: list[int] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(setup.chat.send, "agent-a", start.chat.chat_id, text)
            for _ in range(3):
                await anyio.sleep(0.1)
                counts.append(len(setup.iface.sent))
                setup.hear_relay_of_last_sent(GATEWAY_NUM)
        return counts

    assert setup.run(scenario) == [1, 2, 3]


def test_a_part_never_heard_holds_the_next_one_back_only_for_a_while() -> None:
    setup = Setup(ack_timeout_seconds=5, part_gap_seconds=0.2)

    async def scenario() -> tuple[Any, float]:
        start = await setup.chat.start("agent-a", "gw")
        began = time.monotonic()
        result = await setup.chat.send("agent-a", start.chat.chat_id, "中" * 120)
        return result, time.monotonic() - began

    result, elapsed = setup.run(scenario)
    assert len(result.sent) == 3
    assert 0.4 <= elapsed < 2


def test_too_long_text_is_refused() -> None:
    setup = Setup()

    async def scenario() -> None:
        start = await setup.chat.start("agent-a", "gw")
        await setup.chat.send("agent-a", start.chat.chat_id, "中" * 400)

    with pytest.raises(ToolFailure) as info:
        setup.run(scenario)
    assert info.value.code == "invalid_argument"
    assert setup.iface.sent == []


def test_rate_limit_part_way_returns_the_rest() -> None:
    setup = Setup(rate_limit=RateLimitConfig(burst=2, per_minute=1))
    text = " ".join(f"word{i:03d}" for i in range(60))

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        return await setup.chat.send("agent-a", start.chat.chat_id, text)

    result = setup.run(scenario)
    assert len(result.sent) == 2
    assert result.unsent_text is not None and result.unsent_text.startswith("word")
    sent_text = [p.text.split(" ", 1)[1] for p in result.sent]
    assert " ".join([*sent_text, result.unsent_text]) == text
    assert result.error is not None and result.error.startswith("rate_limited")


def test_wait_keeps_successful_deliveries_until_a_reply_arrives() -> None:
    setup = Setup(ack_timeout_seconds=5)

    async def scenario() -> tuple[Any, Any, float]:
        start = await setup.chat.start("agent-a", "gw")
        chat_id = start.chat.chat_id
        sent = await setup.chat.send("agent-a", chat_id, "anyone there?")
        setup.hear_relay_of_last_sent()

        async def reply() -> None:
            await anyio.sleep(0.3)
            setup.receive("here")

        began = time.monotonic()
        updates: list[Any] = []
        async with anyio.create_task_group() as tg:
            tg.start_soon(reply)
            updates.append(await setup.chat.wait("agent-a", chat_id, timeout_seconds=3))
        return sent, updates[0], time.monotonic() - began

    sent, update, elapsed = setup.run(scenario)
    assert elapsed >= 0.25
    assert [m.text for m in update.messages] == ["here"]
    assert [(d.message_id, d.delivery) for d in update.deliveries] == [
        (sent.sent[0].message_id, "relayed")
    ]


def test_wait_returns_kept_deliveries_when_it_times_out() -> None:
    setup = Setup(ack_timeout_seconds=5)

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        await setup.chat.send("agent-a", start.chat.chat_id, "anyone there?")
        setup.hear_relay_of_last_sent()
        return await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=0.3)

    update = setup.run(scenario)
    assert update.messages == []
    assert [d.delivery for d in update.deliveries] == ["relayed"]


def test_wait_returns_at_once_when_a_message_was_not_heard() -> None:
    setup = Setup(ack_timeout_seconds=0.2)

    async def scenario() -> tuple[Any, float]:
        start = await setup.chat.start("agent-a", "gw")
        await setup.chat.send("agent-a", start.chat.chat_id, "anyone there?")
        began = time.monotonic()
        update = await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=5)
        return update, time.monotonic() - began

    update, elapsed = setup.run(scenario)
    assert elapsed < 2
    assert update.messages == []
    assert [d.delivery for d in update.deliveries] == ["no_ack"]


def test_read_only_gateway_refuses_to_send() -> None:
    setup = Setup(read_only=True)

    async def scenario() -> None:
        start = await setup.chat.start("agent-a", "gw")
        await setup.chat.send("agent-a", start.chat.chat_id, "hi")

    with pytest.raises(ToolFailure) as info:
        setup.run(scenario)
    assert info.value.code == "read_only"


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"channel_index": 3}, "invalid_argument"),
        ({"to": "nobody"}, "node_not_found"),
        ({"to": "!a1b2c3d4"}, "invalid_argument"),
        ({"delivery": "webhook"}, "webhook_not_registered"),
    ],
)
def test_invalid_chats_are_refused(kwargs: dict[str, Any], code: str) -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as info:
        setup.run(lambda: setup.chat.start("agent-a", "gw", **kwargs))
    assert info.value.code == code


def test_open_chats_per_token_are_limited() -> None:
    setup = Setup()

    async def scenario() -> None:
        for _ in range(5):
            await setup.chat.start("agent-a", "gw")
        await setup.chat.start("agent-b", "gw")
        await setup.chat.start("agent-a", "gw")

    with pytest.raises(ToolFailure) as info:
        setup.run(scenario)
    assert info.value.code == "too_many_chats"


def test_a_chat_belongs_to_its_token() -> None:
    setup = Setup()

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        listed = await setup.chat.list_chats("agent-b")
        try:
            await setup.chat.send("agent-b", start.chat.chat_id, "hi")
        except ToolFailure as failure:
            return listed, failure
        raise AssertionError("another token used the chat")

    listed, failure = setup.run(scenario)
    assert listed.chats == []
    assert failure.code == "chat_not_found"
    assert setup.iface.sent == []


def test_idle_chat_ends_and_says_why() -> None:
    setup = Setup(idle_seconds=0.3)

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        chat_id = start.chat.chat_id
        update = await setup.chat.wait("agent-a", chat_id, timeout_seconds=5)
        listed = await setup.chat.list_chats("agent-a")
        try:
            await setup.chat.send("agent-a", chat_id, "too late")
        except ToolFailure as failure:
            return update, listed, failure
        raise AssertionError("sent on an ended chat")

    update, listed, failure = setup.run(scenario)
    # The wait ends at the idle deadline rather than running to its timeout.
    assert (update.active, update.ended_reason) == (False, "idle")
    assert update.notice is not None and "minutes without messages" in update.notice
    assert [(c.active, c.ended_reason) for c in listed.chats] == [(False, "idle")]
    assert failure.code == "chat_ended"


def test_stop_ends_the_chat_once() -> None:
    setup = Setup()

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        chat_id = start.chat.chat_id
        first = await setup.chat.stop("agent-a", chat_id)
        second = await setup.chat.stop("agent-a", chat_id)
        update = await setup.chat.wait("agent-a", chat_id, timeout_seconds=5)
        return first, second, update

    first, second, update = setup.run(scenario)
    assert first.stopped and not second.stopped
    assert (update.active, update.ended_reason) == (False, "stopped")


def test_removing_the_gateway_ends_its_chats() -> None:
    setup = Setup()

    async def scenario() -> Any:
        start = await setup.chat.start("agent-a", "gw")
        await setup.chat.forget_gateway("gw")
        return await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=5)

    update = setup.run(scenario)
    assert (update.active, update.ended_reason) == (False, "gateway_removed")


# --- With a webhook endpoint -----------------------------------------------------


def notifications(setup: Setup) -> list[dict[str, Any]]:
    return [p.body for p in setup.sender.posted if p.event == "message.received"]


def test_webhook_chat_pushes_replies_instead_of_polling() -> None:
    setup = Setup()

    async def scenario() -> Any:
        await setup.webhooks.set_endpoint("agent-a", URL, SECRET)
        subscription = await setup.webhooks.subscribe("agent-a", "gw", "channel", channel_index=0)
        start = await setup.chat.start("agent-a", "gw")
        setup.receive("hello chat")
        await anyio.sleep(0.2)
        update = await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=0.2)
        status = await setup.webhooks.status("agent-a")
        return subscription, start, update, status

    subscription, start, update, status = setup.run(scenario)
    assert start.chat.delivery == "webhook"
    assert "do not poll" in start.next_step
    # One notification serves both the subscription and the chat.
    [note] = notifications(setup)
    assert note["chat_ids"] == [start.chat.chat_id]
    assert note["subscription_ids"] == [subscription.subscription.id]
    assert note["message"]["text"] == "hello chat"
    # Already delivered by the push, so the tools do not repeat it.
    assert update.messages == []
    assert status.webhook_chats == [start.chat.chat_id]


def test_a_failed_push_is_returned_by_the_tools() -> None:
    setup = Setup()

    async def scenario() -> Any:
        await setup.webhooks.set_endpoint("agent-a", URL, SECRET)
        start = await setup.chat.start("agent-a", "gw")
        setup.sender.outcomes = [PostOutcome(status=404)]
        setup.receive("missed by the endpoint")
        return await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=2)

    update = setup.run(scenario)
    assert [m.text for m in update.messages] == ["missed by the endpoint"]
    assert len(notifications(setup)) == 1


def test_removing_the_endpoint_switches_chats_to_polling() -> None:
    setup = Setup()

    async def scenario() -> Any:
        await setup.webhooks.set_endpoint("agent-a", URL, SECRET)
        start = await setup.chat.start("agent-a", "gw")
        await setup.webhooks.remove_endpoint("agent-a")
        update = await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=0.2)
        setup.receive("after the switch")
        later = await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=2)
        return update, later

    update, later = setup.run(scenario)
    assert update.delivery == "poll"
    assert update.notice is not None and "chat_wait" in update.notice
    assert [m.text for m in later.messages] == ["after the switch"]
    assert notifications(setup) == []


def test_poll_chat_of_a_token_with_an_endpoint_gets_no_push() -> None:
    setup = Setup()

    async def scenario() -> Any:
        await setup.webhooks.set_endpoint("agent-a", URL, SECRET)
        start = await setup.chat.start("agent-a", "gw", delivery="poll")
        setup.receive("polled")
        return await setup.chat.wait("agent-a", start.chat.chat_id, timeout_seconds=2)

    update = setup.run(scenario)
    assert [m.text for m in update.messages] == ["polled"]
    assert notifications(setup) == []


def test_chat_tools_over_mcp() -> None:
    services = make_services(DirectCaller({"gw": FakeInterface()}))

    async def scenario() -> tuple[Any, Any, Any]:
        async with Client(create_mcp_server(services)) as client:
            started = await client.call_tool("chat_start", {"gateway": "gw"})
            chat_id = started.structured_content["chat"]["chat_id"]
            waited = await client.call_tool("chat_wait", {"chat_id": chat_id, "timeout_seconds": 1})
            listed = await client.call_tool("chat_list", {})
            return started, waited, listed

    started, waited, listed = anyio.run(scenario)
    assert not started.is_error and started.structured_content["chat"]["delivery"] == "poll"
    assert not waited.is_error and waited.structured_content["messages"] == []
    assert [c["chat_id"] for c in listed.structured_content["chats"]] == [
        started.structured_content["chat"]["chat_id"]
    ]
