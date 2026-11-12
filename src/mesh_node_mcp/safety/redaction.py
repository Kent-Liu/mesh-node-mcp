"""Removal of secrets from data returned to agents.

Channel PSKs are handled separately: channel output only describes the kind of
key in use and never includes key material or channel URLs.
"""

from __future__ import annotations

from typing import Any

REDACTED = "<redacted>"

# (section, field) pairs using protobuf field names.
SENSITIVE_CONFIG_FIELDS: frozenset[tuple[str, str]] = frozenset(
    {
        ("security", "private_key"),
        ("network", "wifi_psk"),
    }
)
SENSITIVE_MODULE_FIELDS: frozenset[tuple[str, str]] = frozenset(
    {
        ("mqtt", "password"),
    }
)
# Device connection status: the PIN is the node's fixed Bluetooth pairing PIN.
SENSITIVE_CONNECTION_FIELDS: frozenset[tuple[str, str]] = frozenset(
    {
        ("bluetooth", "pin"),
    }
)


def redact_sections(
    sections: dict[str, dict[str, Any]],
    sensitive: frozenset[tuple[str, str]],
    *,
    prefix: str,
) -> list[str]:
    """Replace non-empty sensitive values in place; return the dotted paths that were redacted.

    Empty values are kept so the agent can still tell that a secret is not set.
    """
    redacted: list[str] = []
    for section, field in sorted(sensitive):
        data = sections.get(section)
        if data is None or field not in data:
            continue
        if data[field] not in ("", None, []):
            data[field] = REDACTED
            redacted.append(f"{prefix}.{section}.{field}")
    return redacted
