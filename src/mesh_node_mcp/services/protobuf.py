from __future__ import annotations

from typing import Any

from google.protobuf.json_format import MessageToDict
from google.protobuf.message import Message


def enum_name(message: Message, field: str) -> str:
    value = getattr(message, field)
    enum_type = message.DESCRIPTOR.fields_by_name[field].enum_type
    if enum_type is None:
        raise TypeError(f"{message.DESCRIPTOR.name}.{field} is not an enum field")
    enum_value = enum_type.values_by_number.get(value)
    return enum_value.name if enum_value is not None else str(value)


def message_to_dict(message: Message) -> dict[str, Any]:
    """Protobuf field names, enum names and default values included, so agents see every setting."""
    return MessageToDict(
        message,
        always_print_fields_with_no_presence=True,
        preserving_proto_field_name=True,
    )


def field_names(message: Message, *, exclude: frozenset[str] = frozenset()) -> tuple[str, ...]:
    return tuple(f.name for f in message.DESCRIPTOR.fields if f.name not in exclude)
