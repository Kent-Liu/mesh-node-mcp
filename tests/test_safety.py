import pytest

from mesh_node_mcp.config import RateLimitConfig
from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.gateway.models import ReadOnlyReason
from mesh_node_mcp.safety.policy import ensure_writable
from mesh_node_mcp.safety.rate_limit import MeshRateLimiter
from tests.fakes import connected_status


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_rate_limiter_allows_burst_then_refills() -> None:
    clock = Clock()
    limiter = MeshRateLimiter(RateLimitConfig(burst=3, per_minute=6), clock=clock)
    assert [limiter.try_acquire("gw") for _ in range(3)] == [None, None, None]
    retry = limiter.try_acquire("gw")
    assert retry == pytest.approx(10.0)
    # Gateways have independent budgets.
    assert limiter.try_acquire("other") is None

    clock.now = 9.0
    assert limiter.try_acquire("gw") == pytest.approx(1.0)
    clock.now = 10.0
    assert limiter.try_acquire("gw") is None

    clock.now = 1000.0  # refill never exceeds the burst size
    assert [limiter.try_acquire("gw") for _ in range(4)][-1] is not None


def test_writable_gateway_passes() -> None:
    ensure_writable(connected_status("gw"))


@pytest.mark.parametrize(
    ("reasons", "message_part", "hint_part"),
    [
        ([ReadOnlyReason.GLOBAL], "service is configured read-only", "operator"),
        ([ReadOnlyReason.GATEWAY_CONFIG], "gateway is configured read-only", "operator"),
        ([ReadOnlyReason.FIRMWARE_UNSUPPORTED], "older than 2.7.15", "Upgrade"),
        ([ReadOnlyReason.FIRMWARE_UNKNOWN], "could not be determined", "Upgrade"),
    ],
)
def test_read_only_gateway_is_refused(
    reasons: list[ReadOnlyReason], message_part: str, hint_part: str
) -> None:
    with pytest.raises(ToolFailure) as info:
        ensure_writable(connected_status("gw", read_only_reasons=reasons))
    assert info.value.code == "read_only"
    assert message_part in info.value.message
    assert info.value.hint is not None and hint_part in info.value.hint
