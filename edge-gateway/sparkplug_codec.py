"""
VIGILIA — Protobuf Codec for MQTT Sparkplug B (Eclipse Sparkplug 3.0)
Lightweight encoder for the official Sparkplug B `Payload` Protobuf wire format
(no protoc compiler or native binary dependencies required on Windows).

Supported Sparkplug B Payload fields:
  - field 1: timestamp (uint64, varint)
  - field 2: metrics (repeated Metric, length-delimited)
  - field 3: seq (uint64, varint)

Supported Metric fields:
  - field 1: name (string)
  - field 3: timestamp (uint64, varint)
  - field 4: datatype (uint32, varint)
  - field 10: int_value (uint32, varint)
  - field 11: long_value (uint64, varint)
  - field 13: double_value (double, 64-bit little-endian)
  - field 14: boolean_value (bool, varint)
  - field 15: string_value (string)
"""

import struct
import time

# Official Sparkplug B datatypes
DT_INT64 = 4
DT_DOUBLE = 10
DT_BOOLEAN = 11
DT_STRING = 12


def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _encode_key(field_number: int, wire_type: int) -> bytes:
    return _encode_varint((field_number << 3) | wire_type)


def _encode_string(field_number: int, value: str) -> bytes:
    data = value.encode("utf-8")
    return _encode_key(field_number, 2) + _encode_varint(len(data)) + data


def _encode_metric(name: str, value, timestamp_ms: int) -> bytes:
    buf = bytearray()
    buf += _encode_string(1, name)
    buf += _encode_key(3, 0) + _encode_varint(timestamp_ms)

    if isinstance(value, bool):
        buf += _encode_key(4, 0) + _encode_varint(DT_BOOLEAN)
        buf += _encode_key(14, 0) + _encode_varint(1 if value else 0)
    elif isinstance(value, int):
        buf += _encode_key(4, 0) + _encode_varint(DT_INT64)
        buf += _encode_key(11, 0) + _encode_varint(value)
    elif isinstance(value, float):
        buf += _encode_key(4, 0) + _encode_varint(DT_DOUBLE)
        buf += _encode_key(13, 1) + struct.pack("<d", value)
    else:
        buf += _encode_key(4, 0) + _encode_varint(DT_STRING)
        buf += _encode_string(15, str(value))

    return bytes(buf)


def encode_payload(metrics: dict, seq: int, timestamp_ms: int | None = None) -> bytes:
    """Encodes a metrics dictionary into Sparkplug B binary Protobuf format."""
    ts = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
    buf = bytearray()
    buf += _encode_key(1, 0) + _encode_varint(ts)
    for name, value in metrics.items():
        metric_bytes = _encode_metric(name, value, ts)
        buf += _encode_key(2, 2) + _encode_varint(len(metric_bytes)) + metric_bytes
    buf += _encode_key(3, 0) + _encode_varint(seq % 256)
    return bytes(buf)
