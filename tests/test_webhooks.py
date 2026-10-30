"""Webhook endpoints, subscriptions, delivery and the HTTP side of posting."""

import hashlib
import hmac
from collections.abc import Awaitable, Callable
from typing import Any

import anyio
import httpx2
import pytest

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.services.messages import BROADCAST_NUM
from mesh_node_mcp.services.webhook_transport import (
    DELIVERY_HEADER,
    EVENT_HEADER,
    SIGNATURE_HEADER,
    PostOutcome,
    WebhookSender,
    address_refusal,
    parse_target,
    sign,
)
from mesh_node_mcp.services.webhooks import WebhookService
from mesh_node_mcp.storage.database import IN_MEMORY, Database
from mesh_node_mcp.storage.repositories import (
    MessageRecord,
    insert_webhook_subscription,
    recent_audit,
    upsert_webhook_endpoint,
)
from tests.fakes import (
    GATEWAY_NUM,
    NOW_EPOCH,
    DirectCaller,
    FakeInterface,
    FakeWebhookSender,
    connected_status,
    make_webhook_service,
)

RELAY = 0xA001
OTHER = 0xB002
URL = "https://hooks.example.com/mesh?k=1"
SECRET = "s" * 24
AUTHORIZATION = "Bearer receiver-token-0123456789"


# --- URL and address checks -------------------------------------------------


def test_target_keeps_port_path_and_query() -> None:
    target = parse_target("https://hooks.example.com:8443/in/mesh?token=abc")
    assert (target.host, target.port, target.path) == (
        "hooks.example.com",
        8443,
        "/in/mesh?token=abc",
    )
    assert parse_target("https://hooks.example.com").path == "/"


@pytest.mark.parametrize(
    "url",
    [
        "http://hooks.example.com/",
        "ftp://hooks.example.com/",
        "https:///nohost",
        "https://user:pw@hooks.example.com/",
        "https://hooks.example.com/#frag",
        "https://hooks.example.com:99999/",
        "https://hooks.example.com/" + "a" * 2100,
    ],
)
def test_malformed_or_plain_http_urls_are_refused(url: str) -> None:
    with pytest.raises(ToolFailure) as info:
        parse_target(url)
    assert info.value.code == "invalid_argument"


@pytest.mark.parametrize(
    ("address", "allowed"),
    [
        ("93.184.215.14", True),
        ("2606:4700::1111", True),
        ("10.0.0.5", False),
        ("192.168.1.50", False),
        ("127.0.0.1", False),
        ("169.254.169.254", False),
        ("100.64.0.10", False),  # CGNAT, which Tailscale uses
        ("::1", False),
        ("fd00::1", False),
        ("::ffff:10.0.0.5", False),
        ("0.0.0.0", False),
    ],
)
def test_only_public_addresses_are_allowed(address: str, allowed: bool) -> None:
    assert (address_refusal(address, allow_private=False) is None) is allowed


def test_allowing_private_targets_still_refuses_non_unicast() -> None:
    assert address_refusal("192.168.1.50", allow_private=True) is None
    assert address_refusal("127.0.0.1", allow_private=True) is None
    assert address_refusal("0.0.0.0", allow_private=True) is not None
    assert address_refusal("224.0.0.1", allow_private=True) is not None


def test_signature_is_hmac_of_timestamp_and_body() -> None:
    body = b'{"event":"ping"}'
    expected = hmac.new(SECRET.encode(), b"1789600000." + body, hashlib.sha256).hexdigest()
    assert sign(SECRET, 1_789_600_000, body) == f"t=1789600000,v1={expected}"


def resolver_for(*addresses: str) -> Callable[[str, int], Awaitable[list[str]]]:
    async def resolve(host: str, port: int) -> list[str]:
        return list(addresses)

    return resolve


def sender_with(
    handler: Callable[[httpx2.Request], httpx2.Response], *addresses: str
) -> tuple[WebhookSender, list[httpx2.Request]]:
    seen: list[httpx2.Request] = []

    def record(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return handler(request)

    sender = WebhookSender(
        resolver=resolver_for(*(addresses or ("93.184.215.14",))),
        transport=httpx2.MockTransport(record),
    )
    return sender, seen


def post(sender: WebhookSender, url: str = URL, body: bytes = b"{}") -> PostOutcome:
    return anyio.run(sender.post, parse_target(url), SECRET, "ping", "d1", body)


def test_post_connects_to_the_checked_address_and_signs() -> None:
    sender, seen = sender_with(lambda r: httpx2.Response(204))
    outcome = post(sender, "https://hooks.example.com:8443/in?k=1", b'{"a":1}')

    assert outcome.ok
    request = seen[0]
    # Connected to the address that passed the check, not to a fresh DNS answer.
    assert str(request.url) == "https://93.184.215.14:8443/in?k=1"
    assert request.headers["host"] == "hooks.example.com:8443"
    assert request.extensions["sni_hostname"] == "hooks.example.com"
    assert request.headers[EVENT_HEADER] == "ping"
    assert request.headers[DELIVERY_HEADER] == "d1"
    timestamp, digest = request.headers[SIGNATURE_HEADER].split(",")
    t = timestamp.removeprefix("t=")
    expected = hmac.new(SECRET.encode(), f"{t}.".encode() + b'{"a":1}', hashlib.sha256)
    assert digest == f"v1={expected.hexdigest()}"


def test_authorization_header_is_sent_only_when_given() -> None:
    sender, seen = sender_with(lambda r: httpx2.Response(204))
    target = parse_target(URL)

    async def with_header() -> PostOutcome:
        return await sender.post(target, SECRET, "ping", "d1", b"{}", authorization=AUTHORIZATION)

    assert anyio.run(with_header).ok
    assert post(sender).ok
    assert seen[0].headers["authorization"] == AUTHORIZATION
    assert SIGNATURE_HEADER in seen[0].headers
    assert "authorization" not in seen[1].headers


def test_ipv6_address_is_bracketed() -> None:
    sender, seen = sender_with(lambda r: httpx2.Response(200), "2606:4700::1111")
    assert post(sender).ok
    assert seen[0].url.host == "2606:4700::1111"
    assert seen[0].headers["host"] == "hooks.example.com"


def test_private_resolution_is_refused_without_a_request() -> None:
    # One public and one private address: the client could connect to either.
    sender, seen = sender_with(lambda r: httpx2.Response(200), "93.184.215.14", "10.0.0.5")
    outcome = post(sender)
    assert outcome.refused and not outcome.retryable
    assert seen == []


def test_redirects_are_not_followed() -> None:
    sender, seen = sender_with(
        lambda r: httpx2.Response(302, headers={"location": "https://10.0.0.5/"})
    )
    outcome = post(sender)
    assert outcome.status == 302 and not outcome.ok and not outcome.retryable
    assert len(seen) == 1


def test_connection_errors_and_timeouts_are_retryable() -> None:
    def refuse(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("connection refused")

    def stall(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ReadTimeout("slow")

    for handler in (refuse, stall):
        sender, _ = sender_with(handler)
        outcome = post(sender)
        assert outcome.status is None and outcome.retryable and outcome.error


def test_unresolvable_host_is_retryable() -> None:
    async def fail(host: str, port: int) -> list[str]:
        raise OSError("no such host")

    sender = WebhookSender(
        resolver=fail, transport=httpx2.MockTransport(lambda r: httpx2.Response(204))
    )
    outcome = post(sender)
    assert outcome.retryable and not outcome.refused


@pytest.mark.parametrize(
    ("status", "retryable"), [(500, True), (503, True), (429, True), (404, False), (401, False)]
)
def test_which_statuses_are_retried(status: int, retryable: bool) -> None:
    assert PostOutcome(status=status).retryable is retryable


# --- Service ------------------------------------------------------------------


class Setup:
    def __init__(
        self,
        outcomes: list[PostOutcome] | None = None,
        principals: frozenset[str] | None = None,
        database: Database | None = None,
    ) -> None:
        if database is None:
            database = Database(IN_MEMORY)
            database.open()
        self.database = database
        self.iface = FakeInterface()
        self.sender = FakeWebhookSender(outcomes)
        self.service = make_webhook_service(
            DirectCaller({"gw": self.iface, "other": FakeInterface()}),
            [connected_status("gw"), connected_status("other")],
            self.database,
            self.sender,
            principals=principals,
        )

    def run[T](self, fn: Callable[..., Awaitable[T]], *args: Any, **kwargs: Any) -> T:
        async def call() -> T:
            return await fn(*args, **kwargs)

        return anyio.run(call)

    def register(self, principal: str = "agent-a", url: str = URL) -> None:
        self.run(self.service.set_endpoint, principal, url, SECRET)

    def deliver(self, *records: MessageRecord) -> None:
        """Run the dispatcher until the given messages have been handled."""

        async def scenario() -> None:
            async with anyio.create_task_group() as tg:
                tg.start_soon(self.service.run)
                for record in records:
                    self.service.on_message(record)
                await anyio.sleep(0.2)
                tg.cancel_scope.cancel()

        anyio.run(scenario)

    def notifications(self) -> list[dict[str, Any]]:
        return [p.body for p in self.sender.posted if p.event == "message.received"]


def message(
    message_id: int,
    *,
    to: int = BROADCAST_NUM,
    sender: int = RELAY,
    channel: int = 0,
    gateway: str = "gw",
    direction: Any = "in",
    text: str = "hello",
) -> MessageRecord:
    return MessageRecord(
        gateway_id=gateway,
        direction=direction,
        packet_id=1000 + message_id,
        from_num=sender,
        to_num=to,
        channel_index=channel,
        text=text,
        time=NOW_EPOCH,
        rx_snr=5.5,
        rx_rssi=-90,
        hop_start=3,
        hop_limit=3,
        id=message_id,
    )


def test_registering_sends_a_signed_ping_and_stores_the_endpoint() -> None:
    setup = Setup()
    result = setup.run(setup.service.set_endpoint, "agent-a", URL, SECRET)

    assert (result.replaced, result.ping_status) == (False, 204)
    ping = setup.sender.posted[0]
    assert (ping.event, ping.secret, ping.url) == ("ping", SECRET, URL)
    assert ping.body["event"] == "ping"
    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is not None and status.endpoint.url == URL
    entry = setup.database.run_sync(recent_audit)[0]
    assert (entry["action"], entry["outcome"], entry["target"]) == (
        "webhook_set",
        "success",
        "hooks.example.com",
    )
    # Neither the secret nor the query string reaches the audit log.
    assert SECRET not in str(entry) and "k=1" not in str(entry)


@pytest.mark.parametrize(
    ("outcome", "code"),
    [
        (PostOutcome(status=500), "webhook_unreachable"),
        (PostOutcome(status=401), "webhook_unreachable"),
        (PostOutcome(error="connection refused"), "webhook_unreachable"),
        (PostOutcome(error="resolves to 10.0.0.5", refused=True), "webhook_target_refused"),
    ],
)
def test_a_failed_ping_changes_nothing(outcome: PostOutcome, code: str) -> None:
    setup = Setup()
    setup.register(url="https://old.example.com/")
    setup.sender.outcomes = [outcome]

    with pytest.raises(ToolFailure) as info:
        setup.register(url=URL)

    assert info.value.code == code
    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is not None and status.endpoint.url == "https://old.example.com/"
    assert setup.database.run_sync(recent_audit)[0]["outcome"] == "rejected"


def test_http_url_is_refused_before_anything_is_sent() -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as info:
        setup.register(url="http://hooks.example.com/")
    assert info.value.code == "invalid_argument"
    assert setup.sender.posted == []
    entry = setup.database.run_sync(recent_audit)[0]
    assert (entry["action"], entry["outcome"], entry["target"]) == ("webhook_set", "rejected", None)


def test_requests_without_a_token_are_refused() -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as info:
        setup.run(setup.service.status, None)
    assert info.value.code == "unauthenticated"


def test_subscribing_needs_an_endpoint() -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as info:
        setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    assert info.value.code == "webhook_not_registered"


@pytest.mark.parametrize(
    ("kind", "kwargs"),
    [
        ("channel", {}),
        ("channel", {"channel_index": 3}),
        ("channel", {"channel_index": 0, "from_node": "RR1"}),
        ("direct", {"channel_index": 0}),
        ("direct", {"from_node": "nobody"}),
        ("direct", {"from_node": "!a1b2c3d4"}),
    ],
)
def test_invalid_subscriptions_are_refused(kind: Any, kwargs: dict[str, Any]) -> None:
    setup = Setup()
    setup.register()
    with pytest.raises(ToolFailure):
        setup.run(setup.service.subscribe, "agent-a", "gw", kind, **kwargs)
    assert setup.run(setup.service.status, "agent-a").subscriptions == []


def test_subscriptions_are_listed_with_names_and_not_duplicated() -> None:
    setup = Setup()
    setup.register()
    first = setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=1)
    again = setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=1)
    direct = setup.run(setup.service.subscribe, "agent-a", "gw", "direct", from_node="RR1")
    any_direct = setup.run(setup.service.subscribe, "agent-a", "gw", "direct")
    again_direct = setup.run(setup.service.subscribe, "agent-a", "gw", "direct")

    assert first.created and not again.created
    assert again.subscription.id == first.subscription.id
    assert any_direct.created and not again_direct.created
    assert first.subscription.channel_name == "Team"
    assert (direct.subscription.from_node, direct.subscription.from_name) == (
        "!0000a001",
        "Ridge Relay",
    )
    status = setup.run(setup.service.status, "agent-a")
    assert [s.id for s in status.subscriptions] == [
        first.subscription.id,
        direct.subscription.id,
        any_direct.subscription.id,
    ]


def test_tokens_only_see_and_remove_their_own_subscriptions() -> None:
    setup = Setup()
    setup.register("agent-a")
    setup.register("agent-b")
    mine = setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.run(setup.service.subscribe, "agent-b", "gw", "channel", channel_index=0)

    with pytest.raises(ToolFailure) as info:
        setup.run(setup.service.unsubscribe, "agent-b", mine.subscription.id)
    assert info.value.code == "subscription_not_found"
    assert len(setup.run(setup.service.status, "agent-a").subscriptions) == 1
    assert len(setup.run(setup.service.status, "agent-b").subscriptions) == 1

    removed = setup.run(setup.service.unsubscribe, "agent-a", mine.subscription.id)
    assert removed.removed.id == mine.subscription.id
    assert setup.run(setup.service.status, "agent-a").subscriptions == []


def test_removing_the_endpoint_removes_its_subscriptions() -> None:
    setup = Setup()
    setup.register()
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.run(setup.service.subscribe, "agent-a", "gw", "direct")

    result = setup.run(setup.service.remove_endpoint, "agent-a")
    assert (result.removed, result.subscriptions_removed) == (True, 2)
    assert not setup.run(setup.service.remove_endpoint, "agent-a").removed

    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is None and status.subscriptions == []
    setup.deliver(message(1))
    assert setup.notifications() == []


def test_replacing_the_endpoint_keeps_subscriptions() -> None:
    setup = Setup()
    setup.register(url="https://old.example.com/")
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    result = setup.run(setup.service.set_endpoint, "agent-a", URL, SECRET)
    assert result.replaced and result.subscriptions == 1

    setup.deliver(message(1))
    assert [p.url for p in setup.sender.posted if p.event != "ping"] == [URL]


def test_matching_messages_are_posted_with_their_contents() -> None:
    setup = Setup()
    setup.register()
    channel = setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    direct = setup.run(setup.service.subscribe, "agent-a", "gw", "direct")

    setup.deliver(
        message(1, text="on channel 0"),
        message(2, channel=1, text="on channel 1"),
        message(3, to=GATEWAY_NUM, text="to the gateway"),
        message(4, to=OTHER, text="to another node"),
        message(5, gateway="other", text="other gateway"),
        message(6, direction="out", text="sent by us"),
    )

    notes = setup.notifications()
    assert [n["message"]["text"] for n in notes] == ["on channel 0", "to the gateway"]
    first, second = notes
    assert first["subscription_ids"] == [channel.subscription.id]
    assert second["subscription_ids"] == [direct.subscription.id]
    assert first["gateway"] == "gw" and first["chat_ids"] == []
    assert first["message"] == {
        "id": 1,
        "time": "2026-09-16T23:06:40Z",
        "direction": "in",
        "from_id": "!0000a001",
        "from_name": "Ridge Relay",
        "to": "broadcast",
        "channel_index": 0,
        "channel_name": "MediumFast",
        "text": "on channel 0",
        "snr": 5.5,
        "rssi": -90,
        "hops": 0,
        "via_mqtt": False,
    }
    # The delivery id in the body matches the header the receiver deduplicates on.
    assert first["delivery_id"] == setup.notifications()[0]["delivery_id"]
    assert [p.delivery_id for p in setup.sender.posted][-2:] == [n["delivery_id"] for n in notes]


def test_direct_subscription_limited_to_one_sender() -> None:
    setup = Setup()
    setup.register()
    setup.run(setup.service.subscribe, "agent-a", "gw", "direct", from_node="!0000a001")

    setup.deliver(
        message(1, to=GATEWAY_NUM, sender=RELAY, text="from relay"),
        message(2, to=GATEWAY_NUM, sender=OTHER, text="from other"),
    )
    assert [n["message"]["text"] for n in setup.notifications()] == ["from relay"]


def test_one_notification_per_endpoint_and_one_per_token() -> None:
    setup = Setup()
    setup.register("agent-a")
    setup.register("agent-b", url="https://b.example.com/")
    a1 = setup.run(setup.service.subscribe, "agent-a", "gw", "direct")
    a2 = setup.run(setup.service.subscribe, "agent-a", "gw", "direct", from_node="RR1")
    setup.run(setup.service.subscribe, "agent-b", "gw", "direct")

    setup.deliver(message(1, to=GATEWAY_NUM))

    posted = [p for p in setup.sender.posted if p.event != "ping"]
    assert sorted(p.url for p in posted) == ["https://b.example.com/", URL]
    to_a = next(p for p in posted if p.url == URL)
    assert to_a.body["subscription_ids"] == [a1.subscription.id, a2.subscription.id]
    assert len({p.delivery_id for p in posted}) == 2


def test_tokens_no_longer_configured_get_nothing() -> None:
    setup = Setup(principals=frozenset({"agent-a"}))
    setup.register("agent-a")
    setup.register("retired", url="https://b.example.com/")
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.run(setup.service.subscribe, "retired", "gw", "channel", channel_index=0)

    setup.deliver(message(1))
    assert [p.url for p in setup.sender.posted if p.event != "ping"] == [URL]


def test_retries_until_the_endpoint_answers() -> None:
    setup = Setup()
    setup.register()
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.sender.outcomes = [PostOutcome(status=503), PostOutcome(error="timeout")]

    setup.deliver(message(1))

    posted = [p for p in setup.sender.posted if p.event != "ping"]
    assert len(posted) == 3
    assert len({p.delivery_id for p in posted}) == 1
    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is not None
    assert status.endpoint.healthy and status.endpoint.last_status == 204
    assert setup.run(setup.service.failures, "agent-a", since_hours=1, limit=10).failures == []


def test_given_up_notifications_are_logged_and_flagged() -> None:
    setup = Setup()
    setup.register()
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.sender.respond = lambda request: PostOutcome(
        status=503 if request.body["message"]["id"] == 7 else 404
    )

    setup.deliver(message(7), message(8))

    posted = [p for p in setup.sender.posted if p.event != "ping"]
    # Four attempts for the 5xx, a single one for the 404.
    assert sorted(p.body["message"]["id"] for p in posted) == [7, 7, 7, 7, 8]
    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is not None
    assert not status.endpoint.healthy
    assert status.endpoint.consecutive_failures == 2
    assert status.note is not None and "webhook_failures" in status.note
    # The subscription is not disabled by failures.
    assert len(status.subscriptions) == 1

    failures = setup.run(setup.service.failures, "agent-a", since_hours=1, limit=10)
    assert sorted((f.message_id, f.attempts, f.status) for f in failures.failures) == [
        (7, 4, 503),
        (8, 1, 404),
    ]
    assert failures.failures[0].host == "hooks.example.com"
    assert setup.run(setup.service.failures, "agent-b", since_hours=1, limit=10).failures == []


def test_authorization_goes_with_every_request_and_is_never_shown() -> None:
    setup = Setup()
    result = setup.run(
        setup.service.set_endpoint, "agent-a", URL, SECRET, authorization=AUTHORIZATION
    )
    setup.run(setup.service.subscribe, "agent-a", "gw", "channel", channel_index=0)
    setup.deliver(message(1))

    assert [(p.event, p.authorization) for p in setup.sender.posted] == [
        ("ping", AUTHORIZATION),
        ("message.received", AUTHORIZATION),
    ]
    status = setup.run(setup.service.status, "agent-a")
    assert status.endpoint is not None and status.endpoint.authorization
    shown = [result.model_dump_json(), status.model_dump_json()]
    shown += [str(entry) for entry in setup.database.run_sync(recent_audit)]
    assert all("receiver-token" not in text for text in shown)

    # A restart reads it back from the database.
    restarted = Setup(database=setup.database)
    restarted.run(restarted.service.restore)
    restarted.deliver(message(2))
    assert [p.authorization for p in restarted.sender.posted] == [AUTHORIZATION]

    # Registering again without it drops it.
    restarted.register()
    assert restarted.sender.posted[-1].authorization is None
    status = restarted.run(restarted.service.status, "agent-a")
    assert status.endpoint is not None and not status.endpoint.authorization


@pytest.mark.parametrize("value", ["Bearer a\r\nX-Injected: 1", "Bearer a\nb", "   "])
def test_authorization_with_line_breaks_or_blank_is_refused(value: str) -> None:
    setup = Setup()
    with pytest.raises(ToolFailure) as info:
        setup.run(setup.service.set_endpoint, "agent-a", URL, SECRET, authorization=value)
    assert info.value.code == "invalid_argument"
    assert setup.sender.posted == []


def test_subscriptions_survive_a_restart_and_go_with_their_gateway() -> None:
    setup = Setup()
    now = NOW_EPOCH
    setup.database.run_sync(
        lambda conn: upsert_webhook_endpoint(conn, "agent-a", URL, SECRET, at=now)
    )
    for gateway in ("gw", "other"):
        setup.database.run_sync(
            lambda conn, g=gateway: insert_webhook_subscription(
                conn, "agent-a", g, "channel", 0, None, at=now
            )
        )
    service: WebhookService = setup.service
    setup.run(service.restore)
    assert len(setup.run(service.status, "agent-a").subscriptions) == 2

    setup.run(service.forget_gateway, "other")
    assert [s.gateway for s in setup.run(service.status, "agent-a").subscriptions] == ["gw"]
    setup.deliver(message(1), message(2, gateway="other"))
    assert [n["gateway"] for n in setup.notifications()] == ["gw"]
