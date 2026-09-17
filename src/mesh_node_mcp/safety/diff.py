from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel


class FieldChange(BaseModel):
    path: str
    current: Any
    new: Any


def compute_changes(
    current: Mapping[str, Any], requested: Mapping[str, Any], *, prefix: str = ""
) -> list[FieldChange]:
    """List the requested values that differ from the current ones.

    Only keys present in `requested` are compared, recursing into nested
    mappings, so a partial update reports exactly what it would change.
    """
    changes: list[FieldChange] = []
    for key, new in requested.items():
        path = f"{prefix}.{key}" if prefix else key
        old = current.get(key)
        if isinstance(new, Mapping) and isinstance(old, Mapping):
            changes.extend(compute_changes(old, new, prefix=path))
        elif old != new:
            changes.append(FieldChange(path=path, current=old, new=new))
    return changes
