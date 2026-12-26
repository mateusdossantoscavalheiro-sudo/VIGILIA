"""
VIGILIA — OT/IT Supervision & Mini-MES Dashboard (FastAPI)
Serves the Dark/Light Mode web interface with two tabs:
  1. Plant & Telemetry (real-time + history from vigilia_historian.db)
  2. Intelligence (OEE, Downtime Pareto & Predictive ML)

Usage:
    python dashboard/app.py
"""

import os
import sqlite3
import sys
from pathlib import Path
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import uvicorn

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
STATIC_DIR = BASE_DIR / "static"
DB_PATH = Path(os.getenv("HISTORIAN_DB", PROJECT_ROOT / "vigilia_historian.db"))

# Allow importing sibling intelligence modules cleanly
sys.path.insert(0, str(PROJECT_ROOT / "oee-engine"))
sys.path.insert(0, str(PROJECT_ROOT / "ml-anomaly"))
from oee_calculator import classify_downtime_event, compute_oee_summary  # noqa: E402
from anomaly_detector import compute_anomaly_report, predict_what_if  # noqa: E402

app = FastAPI(title="VIGILIA — Unified Namespace Dashboard", version="1.0.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


class DowntimeClassifyRequest(BaseModel):
    reason: str


class WhatIfRequest(BaseModel):
    device_id: str
    temperature_c: float
    vibration_mm_s: float
    cycle_time_ms: float
    load_factor: float = 1.0


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/v1/overview")
def overview():
    if not DB_PATH.exists():
        return {"devices": [], "events": [], "total_rows": 0}

    conn = get_conn()
    try:
        total_rows = conn.execute("SELECT COUNT(*) FROM telemetry").fetchone()[0]
        device_ids = [
            row[0]
            for row in conn.execute("SELECT DISTINCT device_id FROM telemetry ORDER BY device_id").fetchall()
        ]

        devices = []
        for did in device_ids:
            latest = conn.execute(
                """
                SELECT * FROM telemetry
                WHERE device_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (did,),
            ).fetchone()

            last_event = conn.execute(
                """
                SELECT event_type, state, ts_utc FROM asset_events
                WHERE device_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (did,),
            ).fetchone()

            history = conn.execute(
                """
                SELECT ts_utc, status, temperature_c, vibration_mm_s, cycle_time_ms, good_parts, bad_parts
                FROM telemetry
                WHERE device_id = ?
                ORDER BY id DESC LIMIT 40
                """,
                (did,),
            ).fetchall()

            devices.append(
                {
                    "device_id": did,
                    "online_state": last_event["state"] if last_event else "ONLINE",
                    "last_event_type": last_event["event_type"] if last_event else "DDATA",
                    "latest": dict(latest) if latest else None,
                    "history": [dict(r) for r in reversed(history)],
                }
            )

        events = [
            dict(r)
            for r in conn.execute(
                """
                SELECT id, ts_utc, edge_node_id, device_id, event_type, state
                FROM asset_events
                ORDER BY id DESC LIMIT 20
                """
            ).fetchall()
        ]

        return {
            "total_rows": total_rows,
            "devices": devices,
            "events": events,
        }
    finally:
        conn.close()


@app.get("/api/v1/oee")
def oee_summary():
    if not DB_PATH.exists():
        return {"devices": [], "pareto": [], "downtimes": [], "valid_reasons": []}
    conn = get_conn()
    try:
        return compute_oee_summary(conn)
    finally:
        conn.close()


@app.get("/api/v1/ml/anomaly")
def ml_anomaly():
    if not DB_PATH.exists():
        return {"devices": [], "sklearn_active": False}
    conn = get_conn()
    try:
        return compute_anomaly_report(conn)
    finally:
        conn.close()


@app.post("/api/v1/ml/predict")
def ml_predict(body: WhatIfRequest):
    if not DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Historian database not found")
    conn = get_conn()
    try:
        return predict_what_if(
            conn,
            device_id=body.device_id,
            temperature_c=body.temperature_c,
            vibration_mm_s=body.vibration_mm_s,
            cycle_time_ms=body.cycle_time_ms,
            load_factor=body.load_factor,
        )
    finally:
        conn.close()


@app.post("/api/v1/downtime/{event_id}/classify")
def classify_downtime(event_id: str, body: DowntimeClassifyRequest):
    if not DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Historian database not found")
    conn = get_conn()
    try:
        return classify_downtime_event(conn, event_id, body.reason)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    finally:
        conn.close()


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="info")
