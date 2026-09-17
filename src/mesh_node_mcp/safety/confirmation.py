"""One-time confirmation codes for dangerous operations.

A dangerous tool called without a code only returns a preview and a code. The
code is bound to the token that asked, the operation, the gateway and a hash
of the exact arguments, expires after a short time and works once. This keeps
an agent from applying a change the user has not seen, and from reusing an
approval for different arguments.

Codes live in memory: a restart invalidates them, which only means asking for
a fresh preview. MCP is stateless, so the code travels as a tool argument.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from mesh_node_mcp.errors import ToolFailure


@dataclass(frozen=True, slots=True)
class Challenge:
    code: str
    expires_in_seconds: int


@dataclass(frozen=True, slots=True)
class _Pending:
    binding: str
    expires_at: float


class ConfirmationStore:
    def __init__(self, ttl_seconds: int, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._ttl = ttl_seconds
        self._clock = clock
        self._pending: dict[str, _Pending] = {}
        self._lock = threading.Lock()

    def issue(
        self, *, principal: str | None, action: str, gateway: str, parameters: dict[str, Any]
    ) -> Challenge:
        now = self._clock()
        code = secrets.token_hex(4)
        with self._lock:
            self._prune(now)
            self._pending[code] = _Pending(
                _binding(principal, action, gateway, parameters), now + self._ttl
            )
        return Challenge(code=code, expires_in_seconds=self._ttl)

    def consume(
        self,
        code: str,
        *,
        principal: str | None,
        action: str,
        gateway: str,
        parameters: dict[str, Any],
    ) -> None:
        """Accept the code once; any mismatch also spends it."""
        now = self._clock()
        with self._lock:
            pending = self._pending.pop(code.strip().lower(), None)
        hint = "Call the tool again without confirmation_code to get a new preview."
        if pending is None:
            raise ToolFailure(
                "confirmation_invalid", "unknown or already used confirmation code", hint=hint
            )
        if now > pending.expires_at:
            raise ToolFailure(
                "confirmation_expired", "the confirmation code has expired", hint=hint
            )
        if pending.binding != _binding(principal, action, gateway, parameters):
            raise ToolFailure(
                "confirmation_mismatch",
                "the confirmation code was issued for a different operation or arguments",
                hint=hint,
            )

    def _prune(self, now: float) -> None:
        expired = [code for code, p in self._pending.items() if now > p.expires_at]
        for code in expired:
            del self._pending[code]


def _binding(principal: str | None, action: str, gateway: str, parameters: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"principal": principal, "action": action, "gateway": gateway, "parameters": parameters},
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()
