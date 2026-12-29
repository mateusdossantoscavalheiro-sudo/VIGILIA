"""
VIGILIA — OPC UA Machine Simulator (Level 1/2 - OT)
Exposes operational variables over OPC UA (IEC 62541) for a virtual asset and
subscribes to MQTT Load Shedding commands (SHED / RESTORE) from VECTIS (EMS):
    uns/{group_id}/vectis/loadshed/{machine_id}

Usage:
    python simulator/machine_sim.py --id press_01 --port 4840
    python simulator/machine_sim.py --id cnc_01 --port 4841
    python simulator/machine_sim.py --id conveyor_01 --port 4842
    python simulator/machine_sim.py --id robot_01 --port 4843
"""

import argparse
import asyncio
import json
import logging
import os
import random
import threading
import uuid
from asyncua import Server, ua
import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logging.getLogger("asyncua").setLevel(logging.WARNING)
logger = logging.getLogger("vigilia.simulator")

MACHINE_PROFILES = {
    "press_01": {"base_temp": 48.0, "base_vib": 2.4, "cycle_ms": 1800},
    "cnc_01": {"base_temp": 55.0, "base_vib": 1.6, "cycle_ms": 2600},
    "conveyor_01": {"base_temp": 34.0, "base_vib": 0.9, "cycle_ms": 1000},
    "robot_01": {"base_temp": 51.0, "base_vib": 1.9, "cycle_ms": 2100},
}


class LoadShedState:
    """Thread-safe container for VECTIS Load Shedding state (MQTT thread <-> asyncio loop)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._is_shed = False
        self._pending_restore = False

    def apply_shed(self) -> None:
        with self._lock:
            self._is_shed = True
            self._pending_restore = False

    def apply_restore(self) -> None:
        with self._lock:
            self._is_shed = False
            self._pending_restore = True

    def snapshot(self) -> tuple[bool, bool]:
        with self._lock:
            restore = self._pending_restore
            self._pending_restore = False
            return self._is_shed, restore


def _create_mqtt_client(client_id: str) -> mqtt.Client:
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
        )
    return mqtt.Client(client_id=client_id)


def _start_loadshed_listener(
    machine_id: str,
    broker: str,
    mqtt_port: int,
    group_id: str,
    shed_state: LoadShedState,
) -> mqtt.Client | None:
    topic = f"uns/{group_id}/vectis/loadshed/{machine_id}"
    client_id = f"vigilia-sim-{machine_id}-{uuid.uuid4().hex[:6]}"
    client = _create_mqtt_client(client_id)

    mqtt_user = os.getenv("MQTT_USER")
    mqtt_pass = os.getenv("MQTT_PASS") or os.getenv("MQTT_PASSWORD")
    if mqtt_user:
        client.username_pw_set(mqtt_user, mqtt_pass)

    if os.getenv("MQTT_TLS_ENABLED", "false").lower() in ("1", "true", "yes"):
        ca_cert = os.getenv("MQTT_CA_CERT")
        client.tls_set(ca_certs=ca_cert if ca_cert else None)

    def on_connect(c, userdata, flags, reason_code, properties=None):
        c.subscribe(topic)
        logger.info("[%s] Load-shed MQTT connected (%s:%d) | Subscribed: %s", machine_id, broker, mqtt_port, topic)

    def on_message(c, userdata, msg):
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except Exception as exc:
            logger.warning("[%s] Invalid load-shed JSON on %s: %s", machine_id, msg.topic, exc)
            return

        action = str(payload.get("action", "")).strip().upper()
        if action == "SHED":
            shed_state.apply_shed()
            logger.warning(
                "[%s] LOAD SHED RECEIVED | action=SHED | reason=%s | projected_kw=%s | limit_kw=%s | kw_relieved=%s | window_id=%s",
                machine_id,
                payload.get("reason", "N/A"),
                payload.get("projected_kw", "N/A"),
                payload.get("contract_limit_kw", "N/A"),
                payload.get("kw_relieved", "N/A"),
                payload.get("window_id", "N/A"),
            )
        elif action == "RESTORE":
            shed_state.apply_restore()
            logger.info(
                "[%s] LOAD SHED RESTORED | action=RESTORE | source=%s | window_id=%s -> returning to RUN",
                machine_id,
                payload.get("source", "N/A"),
                payload.get("window_id", "N/A"),
            )
        else:
            logger.debug("[%s] Ignored unknown load-shed action: %s", machine_id, action)

    client.on_connect = on_connect
    client.on_message = on_message

    try:
        client.connect_async(broker, mqtt_port, keepalive=30)
        client.loop_start()
        return client
    except Exception as exc:
        logger.warning("[%s] Could not initialize MQTT load-shed listener (%s:%d): %s", machine_id, broker, mqtt_port, exc)
        return None


async def run_simulator(
    machine_id: str,
    host: str,
    port: int,
    interval: float,
    broker: str,
    mqtt_port: int,
    group_id: str,
) -> None:
    profile = MACHINE_PROFILES.get(
        machine_id,
        {"base_temp": 45.0, "base_vib": 1.8, "cycle_ms": 1500},
    )

    shed_state = LoadShedState()
    mqtt_client = _start_loadshed_listener(machine_id, broker, mqtt_port, group_id, shed_state)

    server = Server()
    await server.init()
    endpoint = f"opc.tcp://{host}:{port}/vigilia/{machine_id}/"
    server.set_endpoint(endpoint)
    server.set_server_name(f"VIGILIA - {machine_id}")

    namespace = f"urn:viraldi:stamping:{machine_id}"
    idx = await server.register_namespace(namespace)

    # OPC UA hierarchy: Objects/Viraldi/Stamping/Line01/{machine_id}
    objects = server.nodes.objects
    enterprise = await objects.add_folder(idx, "Viraldi")
    area = await enterprise.add_folder(idx, "Stamping")
    line = await area.add_folder(idx, "Line01")
    machine = await line.add_object(idx, machine_id)

    status_var = await machine.add_variable(idx, "status", "RUN", ua.VariantType.String)
    good_parts_var = await machine.add_variable(idx, "good_parts", 0, ua.VariantType.Int64)
    bad_parts_var = await machine.add_variable(idx, "bad_parts", 0, ua.VariantType.Int64)
    temp_var = await machine.add_variable(idx, "temperature_c", profile["base_temp"], ua.VariantType.Double)
    vib_var = await machine.add_variable(idx, "vibration_mm_s", profile["base_vib"], ua.VariantType.Double)
    cycle_var = await machine.add_variable(idx, "cycle_time_ms", profile["cycle_ms"], ua.VariantType.Int64)

    await status_var.set_writable()

    logger.info("OPC UA server started: %s (namespace=%s)", endpoint, namespace)

    good_parts = 0
    bad_parts = 0
    status = "RUN"

    try:
        async with server:
            while True:
                is_shed, just_restored = shed_state.snapshot()

                if is_shed:
                    status = "IDLE"
                elif just_restored:
                    status = "RUN"
                else:
                    roll = random.random()
                    if status == "FAULT":
                        if roll < 0.35:
                            status = "RUN"
                            logger.info("[%s] Recovered from fault -> RUN", machine_id)
                    elif status == "IDLE":
                        if roll < 0.50:
                            status = "RUN"
                    else:
                        if roll < 0.05:
                            status = "FAULT"
                            logger.warning("[%s] Simulated fault -> FAULT", machine_id)
                        elif roll < 0.10:
                            status = "IDLE"

                if status == "RUN":
                    if random.random() < 0.94:
                        good_parts += 1
                    else:
                        bad_parts += 1
                    temp = round(profile["base_temp"] + random.uniform(-2.0, 5.5), 2)
                    vib = round(profile["base_vib"] + random.uniform(-0.3, 0.9), 2)
                    cycle = int(profile["cycle_ms"] + random.randint(-150, 200))
                elif status == "IDLE":
                    temp = round(profile["base_temp"] - 4.0 + random.uniform(-1.0, 1.0), 2)
                    vib = round(0.15 + random.uniform(0.0, 0.05 if is_shed else 0.1), 2)
                    cycle = 0
                else:
                    temp = round(profile["base_temp"] + 12.0 + random.uniform(0.0, 6.0), 2)
                    vib = round(profile["base_vib"] + 3.5 + random.uniform(0.0, 2.0), 2)
                    cycle = 0

                await status_var.write_value(status)
                await good_parts_var.write_value(good_parts)
                await bad_parts_var.write_value(bad_parts)
                await temp_var.write_value(temp)
                await vib_var.write_value(vib)
                await cycle_var.write_value(cycle)

                shed_tag = " | SHED=ACTIVE" if is_shed else ""
                logger.info(
                    "[%s] status=%s%s | good=%d | bad=%d | temp=%.2fC | vib=%.2fmm/s | cycle=%dms",
                    machine_id,
                    status,
                    shed_tag,
                    good_parts,
                    bad_parts,
                    temp,
                    vib,
                    cycle,
                )
                await asyncio.sleep(interval)
    finally:
        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="VIGILIA OPC UA Machine Simulator")
    parser.add_argument("--id", default=os.getenv("MACHINE_ID", "press_01"), help="Asset ID")
    parser.add_argument("--host", default=os.getenv("OPCUA_HOST", "127.0.0.1"), help="Bind host")
    parser.add_argument("--port", type=int, default=int(os.getenv("OPCUA_PORT", "4840")), help="OPC UA port")
    parser.add_argument("--interval", type=float, default=float(os.getenv("SIM_INTERVAL", "6.0")), help="Interval in seconds")
    parser.add_argument("--broker", default=os.getenv("MQTT_BROKER", "broker.hivemq.com"), help="MQTT broker for VECTIS load-shed commands")
    parser.add_argument("--mqtt-port", type=int, default=int(os.getenv("MQTT_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--group", default=os.getenv("SPB_GROUP_ID", "viraldi_stamping"), help="ISA-95 group_id")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        asyncio.run(
            run_simulator(
                args.id,
                args.host,
                args.port,
                args.interval,
                args.broker,
                args.mqtt_port,
                args.group,
            )
        )
    except KeyboardInterrupt:
        logger.info("Simulator stopped by user.")
