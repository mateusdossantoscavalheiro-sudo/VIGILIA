"""
VIGILIA — Edge Gateway (OPC UA -> MQTT Sparkplug B + Protobuf)
Reads tags from OPC UA machine simulators and publishes to the UNS broker
following ISA-95 + Sparkplug B:
    spBv1.0/{group_id}/{message_type}/{edge_node_id}/{device_id}

Configures Last Will and Testament (LWT) for automatic NDEATH on disconnect.

Usage:
    python edge-gateway/gateway.py --broker broker.hivemq.com --port 1883
"""

import argparse
import asyncio
import logging
import os
import uuid
from asyncua import Client
import paho.mqtt.client as mqtt

from sparkplug_codec import encode_payload

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logging.getLogger("asyncua").setLevel(logging.ERROR)
logger = logging.getLogger("vigilia.gateway")

PRESS_HOST = os.getenv("PRESS_HOST", "127.0.0.1")
CNC_HOST = os.getenv("CNC_HOST", "127.0.0.1")
CONVEYOR_HOST = os.getenv("CONVEYOR_HOST", "127.0.0.1")
ROBOT_HOST = os.getenv("ROBOT_HOST", "127.0.0.1")

GATEWAY_PRESETS = {
    "line_01_gw": [
        {"id": "press_01", "endpoint": f"opc.tcp://{PRESS_HOST}:4840/vigilia/press_01/"},
        {"id": "cnc_01", "endpoint": f"opc.tcp://{CNC_HOST}:4841/vigilia/cnc_01/"},
    ],
    "line_02_gw": [
        {"id": "conveyor_01", "endpoint": f"opc.tcp://{CONVEYOR_HOST}:4842/vigilia/conveyor_01/"},
        {"id": "robot_01", "endpoint": f"opc.tcp://{ROBOT_HOST}:4843/vigilia/robot_01/"},
    ],
}


class SparkplugGateway:
    def __init__(
        self,
        broker: str,
        port: int,
        group_id: str,
        edge_node_id: str,
        machines: list[dict],
        interval: float = 2.0,
        username: str | None = None,
        password: str | None = None,
    ) -> None:
        self.broker = broker
        self.port = port
        self.group_id = group_id
        self.edge_node_id = edge_node_id
        self.machines = machines
        self.interval = interval
        self.seq = 0
        self.bd_seq = 0
        self.device_online: dict[str, bool] = {m["id"]: False for m in machines}

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"vigilia-{edge_node_id}-{uuid.uuid4().hex[:6]}",
        )
        if username:
            self.client.username_pw_set(username, password)

        tls_enabled = os.getenv("MQTT_TLS_ENABLED", "false").lower() in ("1", "true", "yes")
        ca_cert = os.getenv("MQTT_CA_CERT")
        if tls_enabled:
            self.client.tls_set(ca_certs=ca_cert if ca_cert else None)

        # Last Will and Testament (LWT) -> automatic NDEATH
        ndeath_topic = self._topic("NDEATH")
        ndeath_payload = encode_payload({"bdSeq": self.bd_seq}, seq=0)
        self.client.will_set(ndeath_topic, payload=ndeath_payload, qos=0, retain=False)

    def _topic(self, msg_type: str, device_id: str | None = None) -> str:
        base = f"spBv1.0/{self.group_id}/{msg_type}/{self.edge_node_id}"
        return f"{base}/{device_id}" if device_id else base

    def _next_seq(self) -> int:
        val = self.seq
        self.seq = (self.seq + 1) % 256
        return val

    def connect_mqtt(self) -> None:
        self.client.connect(self.broker, self.port, keepalive=30)
        self.client.loop_start()
        nbirth_payload = encode_payload(
            {"bdSeq": self.bd_seq, "Node Control/Rebirth": False},
            seq=self._next_seq(),
        )
        self.client.publish(self._topic("NBIRTH"), nbirth_payload, qos=0)
        logger.info(
            "Connected to MQTT broker %s:%d | NBIRTH published to %s",
            self.broker,
            self.port,
            self._topic("NBIRTH"),
        )

    async def read_machine_tags(self, machine_id: str, endpoint: str) -> dict:
        async with Client(url=endpoint, timeout=3) as ua_client:
            idx = await ua_client.get_namespace_index(f"urn:viraldi:stamping:{machine_id}")
            base = f"/{idx}:Viraldi/{idx}:Stamping/{idx}:Line01/{idx}:{machine_id}"
            node = await ua_client.nodes.objects.get_child_from_string(base)

            metrics = {}
            for tag in ("status", "good_parts", "bad_parts", "temperature_c", "vibration_mm_s", "cycle_time_ms"):
                child = await node.get_child_from_string(f"/{idx}:{tag}")
                metrics[tag] = await child.read_value()
            return metrics

    async def run(self) -> None:
        self.connect_mqtt()
        try:
            while True:
                for m in self.machines:
                    mid = m["id"]
                    endpoint = m["endpoint"]
                    try:
                        metrics = await self.read_machine_tags(mid, endpoint)
                        if not self.device_online[mid]:
                            self.device_online[mid] = True
                            payload = encode_payload(metrics, seq=self._next_seq())
                            topic = self._topic("DBIRTH", mid)
                            self.client.publish(topic, payload, qos=0)
                            logger.info("ONLINE | DBIRTH -> %s (%d bytes protobuf)", topic, len(payload))
                        else:
                            payload = encode_payload(metrics, seq=self._next_seq())
                            topic = self._topic("DDATA", mid)
                            self.client.publish(topic, payload, qos=0)
                            logger.info(
                                "DDATA -> %s | %d bytes | status=%s good=%s temp=%.2fC",
                                topic,
                                len(payload),
                                metrics["status"],
                                metrics["good_parts"],
                                metrics["temperature_c"],
                            )
                    except Exception as exc:
                        if self.device_online[mid]:
                            self.device_online[mid] = False
                            payload = encode_payload({"online": False}, seq=self._next_seq())
                            topic = self._topic("DDEATH", mid)
                            self.client.publish(topic, payload, qos=0)
                            logger.warning("OFFLINE | DDEATH -> %s (reason: %s)", topic, exc)
                        else:
                            logger.warning("Failed to read OPC UA %s (%s): %s", mid, endpoint, exc)

                await asyncio.sleep(self.interval)
        finally:
            self.client.loop_stop()
            self.client.disconnect()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="VIGILIA Edge Gateway (OPC UA -> Sparkplug B)")
    parser.add_argument("--broker", default=os.getenv("MQTT_BROKER", "127.0.0.1"), help="MQTT broker host")
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--group", default=os.getenv("SPB_GROUP_ID", "viraldi_stamping"), help="ISA-95 group_id")
    parser.add_argument("--node", default=os.getenv("SPB_EDGE_NODE_ID", "line_01_gw"), help="edge_node_id")
    parser.add_argument("--interval", type=float, default=float(os.getenv("GW_INTERVAL", "2.0")), help="Interval (s)")
    parser.add_argument("--user", default=os.getenv("MQTT_USER"), help="MQTT username (optional)")
    parser.add_argument("--password", default=os.getenv("MQTT_PASS") or os.getenv("MQTT_PASSWORD"), help="MQTT password (optional)")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    machines = GATEWAY_PRESETS.get(
        args.node,
        GATEWAY_PRESETS["line_01_gw"],
    )
    gw = SparkplugGateway(
        broker=args.broker,
        port=args.port,
        group_id=args.group,
        edge_node_id=args.node,
        machines=machines,
        interval=args.interval,
        username=args.user,
        password=args.password,
    )
    try:
        asyncio.run(gw.run())
    except KeyboardInterrupt:
        logger.info("Edge Gateway stopped by user.")
