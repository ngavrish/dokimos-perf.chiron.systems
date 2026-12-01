from __future__ import annotations

from typing import Union

JsonValue = Union[str, int, float, bool, None, list["JsonValue"], dict[str, "JsonValue"]]
JsonObject = dict[str, JsonValue]


def text_field(record: JsonObject, field_name: str, default: str = "") -> str:
    field_value = record.get(field_name)
    return field_value if isinstance(field_value, str) else default


def int_field(record: JsonObject, field_name: str, default: int = 0) -> int:
    field_value = record.get(field_name)
    if isinstance(field_value, int) and not isinstance(field_value, bool):
        return field_value
    return default


def list_field(record: JsonObject, field_name: str) -> list[JsonValue]:
    existing = record.get(field_name)
    if isinstance(existing, list):
        return existing
    created: list[JsonValue] = []
    record[field_name] = created
    return created


def object_field(record: JsonObject, field_name: str) -> JsonObject:
    existing = record.get(field_name)
    return existing if isinstance(existing, dict) else {}


def object_list(json_value: JsonValue) -> list[JsonObject]:
    return [element for element in json_value if isinstance(element, dict)] if isinstance(json_value, list) else []


def object_map(json_value: JsonValue) -> dict[str, JsonObject]:
    if not isinstance(json_value, dict):
        return {}
    return {map_key: member for map_key, member in json_value.items() if isinstance(member, dict)}


def string_list(json_value: JsonValue) -> list[str]:
    return [element for element in json_value if isinstance(element, str)] if isinstance(json_value, list) else []


def parse_int(json_value: JsonValue) -> int | None:
    if isinstance(json_value, (str, int, float)):
        try:
            return int(json_value)
        except (ValueError, OverflowError):
            return None
    return None


def coerce_int(json_value: JsonValue, default: int) -> int:
    parsed = parse_int(json_value)
    return default if parsed is None else parsed
