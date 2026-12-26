"""
VIGILIA — OPC UA Machine Simulator (Level 1/2 - OT)
Exposes operational variables over OPC UA (IEC 62541) for a virtual asset.

Usage:
    python simulator/machine_sim.py --id press_01 --port 4840
    python simulator/machine_sim.py --id cnc_01 --port 4841
    python simulator/machine_sim.py --id conveyor_01 --port 4842
    python simulator/machine_sim.py --id robot_01 --port 4843
"""

import argparse
import asyncio
import logging
import os
import random
from asyncua import Server, ua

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


async def run_simulator(machine_id: str, host: str, port: int, interval: float) -> None:
    profile = MACHINE_PROFILES.get(
        machine_id,
        {"base_temp": 45.0, "base_vib": 1.8, "cycle_ms": 1500},
    )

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

    async with server:
        while True:
            roll = random.random()
            if status == "FAULT":
                if roll < 0.35:
                    status = "RUN"
                    logger.info("[%s] Recovered from fault -> RUN", machine_id)
            elif status == "IDLE":
                if roll < 0.50:
                    status = "RUN"
            else:
                if roll < 0.03:
                    status = "FAULT"
                    logger.warning("[%s] Simulated fault -> FAULT", machine_id)
                elif roll < 0.08:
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
                vib = round(0.15 + random.uniform(0.0, 0.1), 2)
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

            logger.info(
                "[%s] status=%s | good=%d | bad=%d | temp=%.2fC | vib=%.2fmm/s | cycle=%dms",
                machine_id,
                status,
                good_parts,
                bad_parts,
                temp,
                vib,
                cycle,
            )
            await asyncio.sleep(interval)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="VIGILIA OPC UA Machine Simulator")
    parser.add_argument("--id", default=os.getenv("MACHINE_ID", "press_01"), help="Asset ID")
    parser.add_argument("--host", default=os.getenv("OPCUA_HOST", "127.0.0.1"), help="Bind host")
    parser.add_argument("--port", type=int, default=int(os.getenv("OPCUA_PORT", "4840")), help="OPC UA port")
    parser.add_argument("--interval", type=float, default=float(os.getenv("SIM_INTERVAL", "2.0")), help="Interval in seconds")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        asyncio.run(run_simulator(args.id, args.host, args.port, args.interval))
    except KeyboardInterrupt:
        logger.info("Simulator stopped by user.")
