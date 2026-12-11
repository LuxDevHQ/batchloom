"""Encoding of values, keys and headers into stored bytes (DECISIONS.md D4).

The core stores opaque bytes plus an attribute byte. ``bytes``-like values pass through
unchanged; anything else is serialized with msgpack and flagged so it is decoded on read.
"""

from __future__ import annotations

import datetime as _dt
from typing import Any, Mapping, Optional, Union

import msgpack

from tidestream.errors import InvalidArgumentError

# Must match core/internal/store/record.go
ATTR_VALUE_MSGPACK = 1 << 0
ATTR_KEY_TEXT = 1 << 1

Key = Union[str, bytes, None]
HeaderValue = Union[str, bytes]


def _pack(obj: Any) -> bytes:
    try:
        data: bytes = msgpack.packb(obj, use_bin_type=True, datetime=True)
    except (TypeError, ValueError) as exc:
        raise InvalidArgumentError(
            f"cannot serialize {type(obj).__name__} with msgpack: {exc}. "
            "Publish bytes, or a value made of dict/list/str/int/float/bool/None/bytes "
            "and timezone-aware datetimes."
        ) from exc
    return data


def _unpack(data: bytes) -> Any:
    return msgpack.unpackb(data, raw=False, strict_map_key=False, timestamp=3)


def encode_value(value: Any) -> tuple[bytes, int]:
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value), 0
    return _pack(value), ATTR_VALUE_MSGPACK


def decode_value(data: bytes, attrs: int) -> Any:
    if attrs & ATTR_VALUE_MSGPACK:
        return _unpack(data)
    return data


def encode_key(key: Key) -> tuple[Optional[bytes], int]:
    if key is None:
        return None, 0
    if isinstance(key, str):
        return key.encode("utf-8"), ATTR_KEY_TEXT
    if isinstance(key, (bytes, bytearray, memoryview)):
        return bytes(key), 0
    raise InvalidArgumentError(f"key must be str, bytes or None, not {type(key).__name__}")


def decode_key(data: Optional[bytes], attrs: int) -> Key:
    if data is None:
        return None
    if attrs & ATTR_KEY_TEXT:
        return data.decode("utf-8")
    return data


def encode_headers(headers: Optional[Mapping[str, HeaderValue]]) -> bytes:
    if not headers:
        return b""
    for name, value in headers.items():
        if not isinstance(name, str):
            raise InvalidArgumentError(f"header names must be str, not {type(name).__name__}")
        if not isinstance(value, (str, bytes)):
            raise InvalidArgumentError(
                f"header {name!r} must be str or bytes, not {type(value).__name__}"
            )
    return _pack(dict(headers))


def decode_headers(data: bytes) -> dict[str, HeaderValue]:
    if not data:
        return {}
    headers: dict[str, HeaderValue] = _unpack(data)
    return headers


def to_millis(ts: Union[_dt.datetime, int, float, None]) -> int:
    """``None`` means "now" (the core fills it in)."""
    if ts is None:
        return 0
    if isinstance(ts, _dt.datetime):
        if ts.tzinfo is None:
            raise InvalidArgumentError("timestamp datetimes must be timezone-aware")
        return int(ts.timestamp() * 1000)
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        raise InvalidArgumentError("timestamp must be a datetime or milliseconds since the epoch")
    if ts <= 0:
        raise InvalidArgumentError("timestamp must be positive")
    return int(ts)


def from_millis(ms: int) -> _dt.datetime:
    return _dt.datetime.fromtimestamp(ms / 1000, tz=_dt.timezone.utc)
