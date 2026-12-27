"""
VIGILIA — Historian Ingestor (IT)
Subscribes to the Unified Namespace (spBv1.0/viraldi_stamping/#), decodes binary
MQTT Sparkplug B (Protobuf) payloads, and persists time-series telemetry and
state transition events into a local SQLite database (PostgreSQL / TimescaleDB compatible schema).

Usage:
    python historian-ingestor/ingestor.py --broker broker.hivemq.com --port 1883
"""

import argparse
import logging
import os
import sqlite3
import struct
import uuid
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("vigilia.historian")


# ─── Lightweight Protobuf Decoder for Sparkplug B ────────────────────────────
def _decode_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while pos < len(buf):
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
    return result, pos


def _decode_metric(buf: bytes) -> tuple[str, object]:
    pos = 0
    name = ""
    value = None
    while pos < len(buf):
        key, pos = _decode_varint(buf, pos)
        field_num = key >> 3
        wire_type = key & 0x07
        if wire_type == 0:  # varint
            val, pos = _decode_varint(buf, pos)
            if field_num in (10, 11):
                value = val
            elif field_num == 14:
                value = bool(val)
        elif wire_type == 1:  # 64-bit
            val = struct.unpack("<d", buf[pos : pos + 8])[0]
            pos += 8
            if field_num == 13:
                value = val
        elif wire_type == 2:  # length-delimited
            length, pos = _decode_varint(buf, pos)
            chunk = buf[pos : pos + length]
            pos += length
            if field_num == 1:
                name = chunk.decode("utf-8")
            elif field_num == 15:
                value = chunk.decode("utf-8")
        elif wire_type == 5:  # 32-bit
            pos += 4
    return name, value


def decode_payload(buf: bytes) -> dict:
    """Decodes a binary Sparkplug B (Protobuf) payload into a Python dictionary."""
    pos = 0
    timestamp_ms = 0
    seq = 0
    metrics = {}
    while pos < len(buf):
        key, pos = _decode_varint(buf, pos)
        field_num = key >> 3
        wire_type = key & 0x07
        if wire_type == 0:
            val, pos = _decode_varint(buf, pos)
            if field_num == 1:
                timestamp_ms = val
            elif field_num == 3:
                seq = val
        elif wire_type == 2:
            length, pos = _decode_varint(buf, pos)
            chunk = buf[pos : pos + length]
            pos += length
            if field_num == 2:
                name, value = _decode_metric(chunk)
                if name:
                    metrics[name] = value
        elif wire_type == 1:
            pos += 8
        elif wire_type == 5:
            pos += 4
    return {"timestamp_ms": timestamp_ms, "seq": seq, "metrics": metrics}


# ─── Persistence (SQLite / PostgreSQL & TimescaleDB compatible) ──────────────
def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_utc TEXT NOT NULL,
            group_id TEXT NOT NULL,
            edge_node_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            status TEXT,
            good_parts INTEGER,
            bad_parts INTEGER,
            temperature_c REAL,
            vibration_mm_s REAL,
            cycle_time_ms INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS asset_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_utc TEXT NOT NULL,
            group_id TEXT NOT NULL,
            edge_node_id TEXT NOT NULL,
            device_id TEXT,
            event_type TEXT NOT NULL,
            state TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def run_ingestor(broker: str, port: int, group_id: str, db_path: str) -> None:
    conn = init_db(db_path)
    topic_filter = f"spBv1.0/{group_id}/#"

    def on_connect(client, userdata, flags, reason_code, properties):
        client.subscribe(topic_filter)
        logger.info("Connected to %s:%d (rc=%s) | Subscribed to %s | DB: %s", broker, port, reason_code, topic_filter, db_path)

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
        logger.warning("Disconnected from broker (rc=%s)", reason_code)

    def on_message(client, userdata, msg):
        parts = msg.topic.split("/")
        if len(parts) < 4:
            return
        _, grp, msg_type, edge_node = parts[:4]
        device_id = parts[4] if len(parts) >= 5 else None

        try:
            payload = decode_payload(msg.payload)
        except Exception as exc:
            logger.warning("Invalid payload on %s: %s", msg.topic, exc)
            return

        ts_ms = payload["timestamp_ms"]
        ts_utc = (
            datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat()
            if ts_ms
            else datetime.now(tz=timezone.utc).isoformat()
        )
        m = payload["metrics"]

        if msg_type in ("NBIRTH", "DBIRTH", "NDEATH", "DDEATH"):
            state = "ONLINE" if "BIRTH" in msg_type else "OFFLINE"
            conn.execute(
                """
                INSERT INTO asset_events (ts_utc, group_id, edge_node_id, device_id, event_type, state)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (ts_utc, grp, edge_node, device_id, msg_type, state),
            )
            conn.commit()
            logger.info("EVENT | %s -> %s (%s/%s)", msg_type, state, edge_node, device_id or "NODE")
        elif msg_type == "DDATA" and device_id:
            conn.execute(
                """
                INSERT INTO telemetry (
                    ts_utc, group_id, edge_node_id, device_id,
                    status, good_parts, bad_parts,
                    temperature_c, vibration_mm_s, cycle_time_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ts_utc,
                    grp,
                    edge_node,
                    device_id,
                    m.get("status"),
                    m.get("good_parts"),
                    m.get("bad_parts"),
                    m.get("temperature_c"),
                    m.get("vibration_mm_s"),
                    m.get("cycle_time_ms"),
                ),
            )
            conn.commit()
            logger.info(
                "STORED | %s | status=%s good=%s temp=%sC vib=%smm/s",
                device_id,
                m.get("status"),
                m.get("good_parts"),
                m.get("temperature_c"),
                m.get("vibration_mm_s"),
            )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"vigilia-historian-{uuid.uuid4().hex[:8]}",
    )
    mqtt_user = os.getenv("MQTT_USER")
    mqtt_pass = os.getenv("MQTT_PASS") or os.getenv("MQTT_PASSWORD")
    if mqtt_user:
        client.username_pw_set(mqtt_user, mqtt_pass)
    if os.getenv("MQTT_TLS_ENABLED", "false").lower() in ("1", "true", "yes"):
        ca_cert = os.getenv("MQTT_CA_CERT")
        client.tls_set(ca_certs=ca_cert if ca_cert else None)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    logger.info("Connecting to %s:%d ...", broker, port)
    client.connect(broker, port, keepalive=30)
    client.loop_forever()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="VIGILIA Historian Ingestor")
    parser.add_argument("--broker", default=os.getenv("MQTT_BROKER", "broker.hivemq.com"))
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    parser.add_argument("--group", default=os.getenv("SPB_GROUP_ID", "viraldi_stamping"))
    parser.add_argument("--db", default=os.getenv("HISTORIAN_DB", "vigilia_historian.db"))
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        run_ingestor(args.broker, args.port, args.group, args.db)
    except KeyboardInterrupt:
        logger.info("Historian stopped by user.")
