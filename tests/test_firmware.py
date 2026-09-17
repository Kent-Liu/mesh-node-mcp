import pytest

from mesh_node_mcp.gateway.firmware import is_supported, parse_firmware_version


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2.7.15.567b8ea", (2, 7, 15)),
        ("2.7.15", (2, 7, 15)),
        ("v2.8.0-alpha", (2, 8, 0)),
        (" 2.10.3 ", (2, 10, 3)),
        ("2.7", None),
        ("unknown", None),
        ("", None),
        (None, None),
    ],
)
def test_parse(value: str | None, expected: tuple[int, int, int] | None) -> None:
    assert parse_firmware_version(value) == expected


@pytest.mark.parametrize(
    ("version", "supported"),
    [
        ((2, 7, 15), True),
        ((2, 7, 16), True),
        ((2, 8, 0), True),
        ((3, 0, 0), True),
        ((2, 7, 14), False),
        ((2, 6, 99), False),
        (None, False),
    ],
)
def test_is_supported(version: tuple[int, int, int] | None, supported: bool) -> None:
    assert is_supported(version) is supported
