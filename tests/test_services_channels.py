import anyio
import pytest

from mesh_node_mcp.services.channels import ChannelService, classify_psk
from tests.fakes import TEAM_PSK, DirectCaller, FakeInterface


@pytest.mark.parametrize(
    ("psk", "expected"),
    [
        (b"", "none"),
        (b"\x00", "none"),
        (b"\x01", "default_key"),
        (b"\x02", "default_key_variant"),
        (b"\x0a", "default_key_variant"),
        (bytes(16), "aes128"),
        (bytes(32), "aes256"),
        (bytes(7), "unknown"),
    ],
)
def test_classify_psk(psk: bytes, expected: str) -> None:
    assert classify_psk(psk) == expected


def test_list_channels() -> None:
    async def scenario(include_disabled: bool):
        svc = ChannelService(DirectCaller({"gw": FakeInterface()}))
        return await svc.list_channels("gw", include_disabled=include_disabled)

    result = anyio.run(scenario, False)
    primary, team = result.channels
    assert primary.role == "PRIMARY"
    assert primary.name == ""
    assert primary.display_name == "MediumFast"
    assert primary.encryption == "default_key"
    assert primary.position_precision == 13
    assert team.name == team.display_name == "Team"
    assert team.encryption == "aes256"
    assert team.uplink_enabled and not team.downlink_enabled
    assert team.muted is True

    with_disabled = anyio.run(scenario, True)
    assert [c.role for c in with_disabled.channels] == ["PRIMARY", "SECONDARY"] + ["DISABLED"] * 6

    dumped = result.model_dump_json()
    assert TEAM_PSK.hex() not in dumped
