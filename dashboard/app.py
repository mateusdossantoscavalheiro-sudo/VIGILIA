"""
VIGILIA — OT/IT Supervision & Mini-MES Dashboard (FastAPI)
Secured with separated Auth DB (WAL), opaque hashed sessions, rate limiting,
security headers middleware, RBAC on write endpoints, and audit trail logging.

Usage:
    python dashboard/app.py
"""

import os
import sqlite3
import sys
from pathlib import Path
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import uvicorn

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
STATIC_DIR = BASE_DIR / "static"
DB_PATH = Path(os.getenv("HISTORIAN_DB", PROJECT_ROOT / "vigilia_historian.db"))
AUTH_DB_PATH = Path(os.getenv("AUTH_DB", PROJECT_ROOT / "vigilia_auth.db"))

DASHBOARD_HOST = os.getenv("DASHBOARD_HOST", "127.0.0.1")
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT", "8000"))

# Allow importing sibling modules cleanly
sys.path.insert(0, str(BASE_DIR))
sys.path.insert(0, str(PROJECT_ROOT / "oee-engine"))
sys.path.insert(0, str(PROJECT_ROOT / "ml-anomaly"))

import auth  # noqa: E402
from oee_calculator import classify_downtime_event, compute_oee_summary  # noqa: E402
from anomaly_detector import compute_anomaly_report, predict_what_if  # noqa: E402

auth.init_auth_db(AUTH_DB_PATH)

app = FastAPI(title="VIGILIA — Unified Namespace Dashboard", version="1.1.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

WRITE_ROLES = {"admin", "engineer", "operator"}


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; "
        "img-src 'self' data:; "
        "script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; "
        "connect-src 'self'"
    )
    return response


class SetupRequest(BaseModel):
    username: str
    password: str


class LoginRequest(BaseModel):
    username: str
    password: str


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
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def _set_session_cookie(response: Response, token: str) -> None:
    response.set_cookie(
        key=auth.SESSION_COOKIE_NAME,
        value=token,
        httponly=True,
        samesite="lax",
        secure=auth.COOKIE_SECURE,
        path="/",
        max_age=auth.SESSION_TTL_HOURS * 3600,
    )


def _clear_session_cookie(response: Response) -> None:
    response.delete_cookie(
        key=auth.SESSION_COOKIE_NAME,
        httponly=True,
        samesite="lax",
        secure=auth.COOKIE_SECURE,
        path="/",
    )


def require_auth(request: Request) -> dict:
    token = request.cookies.get(auth.SESSION_COOKIE_NAME)
    user = auth.get_session_user(AUTH_DB_PATH, token)
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    return user


# ─── Public / Auth Endpoints ─────────────────────────────────────────────────
@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/v1/auth/status")
def auth_status(request: Request):
    needs_setup = auth.needs_initial_setup(AUTH_DB_PATH)
    token = request.cookies.get(auth.SESSION_COOKIE_NAME)
    user = auth.get_session_user(AUTH_DB_PATH, token)
    if user:
        return {
            "needs_setup": False,
            "authenticated": True,
            "username": user["username"],
            "role": user["role"],
        }
    return {
        "needs_setup": needs_setup,
        "authenticated": False,
        "username": None,
        "role": None,
    }


@app.post("/api/v1/auth/setup")
def auth_setup(body: SetupRequest, request: Request, response: Response):
    client_ip = auth.get_client_ip(request.client.host if request.client else None, request.headers)
    try:
        user = auth.setup_first_user(AUTH_DB_PATH, body.username, body.password, client_ip)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    token = auth.create_session(AUTH_DB_PATH, user["id"])
    _set_session_cookie(response, token)
    return {"authenticated": True, "username": user["username"], "role": user["role"]}


@app.post("/api/v1/auth/login")
def auth_login(body: LoginRequest, request: Request, response: Response):
    client_ip = auth.get_client_ip(request.client.host if request.client else None, request.headers)
    if not auth.check_rate_limit(client_ip, body.username):
        auth.log_audit(AUTH_DB_PATH, body.username.strip().lower(), client_ip, "login_rate_limited")
        raise HTTPException(status_code=429, detail="Too many login attempts. Try again in 1 minute.")

    user = auth.authenticate_user(AUTH_DB_PATH, body.username, body.password)
    if not user:
        auth.log_audit(AUTH_DB_PATH, body.username.strip().lower(), client_ip, "login_failed")
        raise HTTPException(status_code=401, detail="Invalid username or password")

    auth.clear_rate_limit(client_ip, body.username)
    token = auth.create_session(AUTH_DB_PATH, user["id"])
    _set_session_cookie(response, token)
    auth.log_audit(AUTH_DB_PATH, user["username"], client_ip, "login_success")
    return {"authenticated": True, "username": user["username"], "role": user["role"]}


@app.post("/api/v1/auth/logout")
def auth_logout(request: Request, response: Response):
    client_ip = auth.get_client_ip(request.client.host if request.client else None, request.headers)
    token = request.cookies.get(auth.SESSION_COOKIE_NAME)
    user = auth.get_session_user(AUTH_DB_PATH, token)
    auth.delete_session(AUTH_DB_PATH, token)
    _clear_session_cookie(response)
    if user:
        auth.log_audit(AUTH_DB_PATH, user["username"], client_ip, "logout")
    return {"authenticated": False}


# ─── Protected Plant / Intelligence Endpoints ────────────────────────────────
@app.get("/api/v1/overview")
def overview(_user: dict = Depends(require_auth)):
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
def oee_summary(_user: dict = Depends(require_auth)):
    if not DB_PATH.exists():
        return {"devices": [], "pareto": [], "downtimes": [], "valid_reasons": []}
    conn = get_conn()
    try:
        return compute_oee_summary(conn)
    finally:
        conn.close()


@app.get("/api/v1/ml/anomaly")
def ml_anomaly(_user: dict = Depends(require_auth)):
    if not DB_PATH.exists():
        return {"devices": [], "sklearn_active": False}
    conn = get_conn()
    try:
        return compute_anomaly_report(conn)
    finally:
        conn.close()


@app.post("/api/v1/ml/predict")
def ml_predict(body: WhatIfRequest, _user: dict = Depends(require_auth)):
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
def classify_downtime(
    event_id: str,
    body: DowntimeClassifyRequest,
    request: Request,
    user: dict = Depends(require_auth),
):
    if user["role"] not in WRITE_ROLES:
        raise HTTPException(status_code=403, detail="Insufficient permissions")
    if not DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Historian database not found")

    conn = get_conn()
    try:
        result = classify_downtime_event(conn, event_id, body.reason)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    finally:
        conn.close()

    client_ip = auth.get_client_ip(request.client.host if request.client else None, request.headers)
    auth.log_audit(
        AUTH_DB_PATH,
        username=user["username"],
        client_ip=client_ip,
        action="downtime_classify",
        target_id=event_id,
        details=f"reason={result['reason']}",
    )
    return result


if __name__ == "__main__":
    uvicorn.run(app, host=DASHBOARD_HOST, port=DASHBOARD_PORT, log_level="info")
