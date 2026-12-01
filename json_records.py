from __future__ import annotations

from typing import Union

JsonValue = Union[str, int, float, bool, None, list["JsonValue"], dict[str, "JsonValue"]]
JsonObject = dict[str, JsonValue]


def text_field(record: JsonObject, key: str, default: str = "") -> str:
    field_value = record.get(key)
    return field_value if isinstance(field_value, str) else default


def int_field(record: JsonObject, key: str, default: int = 0) -> int:
    field_value = record.get(key)
    if isinstance(field_value, int) and not isinstance(field_value, bool):
        return field_value
    return default


def list_field(record: JsonObject, key: str) -> list[JsonValue]:
    existing = record.get(key)
    if isinstance(existing, list):
        return existing
    created: list[JsonValue] = []
    record[key] = created
    return created


def object_field(record: JsonObject, key: str) -> JsonObject:
    existing = record.get(key)
    return existing if isinstance(existing, dict) else {}


def object_list(value: JsonValue) -> list[JsonObject]:
    return [element for element in value if isinstance(element, dict)] if isinstance(value, list) else []


def object_map(value: JsonValue) -> dict[str, JsonObject]:
    if not isinstance(value, dict):
        return {}
    return {map_key: member for map_key, member in value.items() if isinstance(member, dict)}


def string_list(value: JsonValue) -> list[str]:
    return [element for element in value if isinstance(element, str)] if isinstance(value, list) else []


def parse_int(value: JsonValue) -> int | None:
    if isinstance(value, (str, int, float)):
        try:
            return int(value)
        except (ValueError, OverflowError):
            return None
    return None


def coerce_int(value: JsonValue, default: int) -> int:
    parsed = parse_int(value)
    return default if parsed is None else parsed
