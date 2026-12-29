"""
VIGILIA — OEE Engine & Mini-MES Calculator
Calculates Availability, Performance, Quality, global OEE, automatic downtime
classification, and Pareto loss rankings from the Historian SQLite database.
"""

from datetime import datetime, timezone
import os
import sqlite3

IDEAL_CYCLE_MS = {
    "press_01": 1800,
    "prensa_01": 1800,
    "cnc_01": 2600,
    "conveyor_01": 1000,
    "robot_01": 2100,
}

VALID_REASONS = ("SETUP", "MATERIAL_SHORTAGE", "MAINTENANCE", "ADJUSTMENT", "BREAKDOWN", "MICROSTOP")


def ensure_classification_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS downtime_classifications (
            event_id TEXT PRIMARY KEY,
            reason TEXT NOT NULL,
            classified_at TEXT NOT NULL
        )
        """
    )
    conn.commit()


def _parse_ts(ts_utc: str) -> float:
    try:
        return datetime.fromisoformat(ts_utc.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def classify_downtime_event(conn: sqlite3.Connection, event_id: str, reason: str) -> dict:
    ensure_classification_table(conn)
    clean_reason = reason.strip().upper()
    if clean_reason not in VALID_REASONS:
        raise ValueError(f"Invalid reason '{clean_reason}'. Allowed: {', '.join(VALID_REASONS)}")

    now_utc = datetime.now(tz=timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO downtime_classifications (event_id, reason, classified_at)
        VALUES (?, ?, ?)
        ON CONFLICT(event_id) DO UPDATE SET
            reason = excluded.reason,
            classified_at = excluded.classified_at
        """,
        (event_id, clean_reason, now_utc),
    )
    conn.commit()
    return {"event_id": event_id, "reason": clean_reason, "classified_at": now_utc}


def compute_oee_summary(conn: sqlite3.Connection) -> dict:
    ensure_classification_table(conn)
    conn.row_factory = sqlite3.Row

    overrides = {
        r["event_id"]: r["reason"]
        for r in conn.execute("SELECT event_id, reason FROM downtime_classifications").fetchall()
    }

    device_ids = [
        r[0]
        for r in conn.execute("SELECT DISTINCT device_id FROM telemetry ORDER BY device_id").fetchall()
    ]

    devices_oee = []
    all_downtimes = []
    pareto_seconds: dict[str, float] = {}

    for did in device_ids:
        rows = conn.execute(
            """
            SELECT id, ts_utc, status, good_parts, bad_parts, cycle_time_ms
            FROM telemetry
            WHERE device_id = ?
            ORDER BY id ASC
            """,
            (did,),
        ).fetchall()

        if not rows:
            continue

        ideal_cycle_s = IDEAL_CYCLE_MS.get(did, 1800) / 1000.0
        total_run_s = 0.0
        total_planned_s = 0.0
        segments: list[dict] = []
        current_seg: dict | None = None

        for idx, row in enumerate(rows):
            t_cur = _parse_ts(row["ts_utc"])
            if idx + 1 < len(rows):
                dt = max(0.0, min(60.0, _parse_ts(rows[idx + 1]["ts_utc"]) - t_cur))
            else:
                dt = float(os.getenv("GW_INTERVAL", "6.0"))  # nominal sampling interval for the last sample

            status = (row["status"] or "RUN").upper()
            total_planned_s += dt
            if status == "RUN":
                total_run_s += dt
                if current_seg:
                    segments.append(current_seg)
                    current_seg = None
            else:
                if current_seg and current_seg["status"] == status:
                    current_seg["duration_s"] += dt
                    current_seg["end_ts"] = row["ts_utc"]
                else:
                    if current_seg:
                        segments.append(current_seg)
                    current_seg = {
                        "event_id": f"{did}-{row['id']}",
                        "device_id": did,
                        "status": status,
                        "start_ts": row["ts_utc"],
                        "end_ts": row["ts_utc"],
                        "duration_s": dt,
                    }

        if current_seg:
            segments.append(current_seg)

        for seg in segments:
            ev_id = seg["event_id"]
            if ev_id in overrides:
                category = overrides[ev_id]
                classified = True
            elif seg["status"] == "FAULT":
                category = "BREAKDOWN"
                classified = True
            elif seg["status"] == "OFFLINE":
                category = "NETWORK_PLC_LOSS"
                classified = True
            elif seg["status"] == "IDLE" and seg["duration_s"] < 120:
                category = "MICROSTOP"
                classified = False
            else:
                category = "UNCLASSIFIED"
                classified = False

            entry = {
                "event_id": ev_id,
                "device_id": seg["device_id"],
                "status": seg["status"],
                "category": category,
                "classified": classified,
                "duration_s": round(seg["duration_s"], 1),
                "duration_min": round(seg["duration_s"] / 60.0, 2),
                "start_ts": seg["start_ts"],
            }
            all_downtimes.append(entry)
            pareto_seconds[category] = pareto_seconds.get(category, 0.0) + seg["duration_s"]

        first_row = rows[0]
        last_row = rows[-1]
        good_parts = max(0, int(last_row["good_parts"] or 0) - int(first_row["good_parts"] or 0))
        bad_parts = max(0, int(last_row["bad_parts"] or 0) - int(first_row["bad_parts"] or 0))
        if good_parts == 0 and bad_parts == 0:
            good_parts = int(last_row["good_parts"] or 0)
            bad_parts = int(last_row["bad_parts"] or 0)
        total_parts = good_parts + bad_parts

        availability = (total_run_s / total_planned_s) if total_planned_s > 0 else 0.0
        performance = (
            min(1.0, (ideal_cycle_s * total_parts) / total_run_s)
            if total_run_s > 0
            else 0.0
        )
        quality = (good_parts / total_parts) if total_parts > 0 else 0.0
        oee = availability * performance * quality

        devices_oee.append(
            {
                "device_id": did,
                "oee": round(oee * 100, 1),
                "availability": round(availability * 100, 1),
                "performance": round(performance * 100, 1),
                "quality": round(quality * 100, 1),
                "good_parts": good_parts,
                "bad_parts": bad_parts,
                "run_minutes": round(total_run_s / 60.0, 2),
                "planned_minutes": round(total_planned_s / 60.0, 2),
            }
        )

    pareto = [
        {
            "category": cat,
            "seconds": round(sec, 1),
            "minutes": round(sec / 60.0, 2),
        }
        for cat, sec in sorted(pareto_seconds.items(), key=lambda x: x[1], reverse=True)
    ]

    all_downtimes.sort(key=lambda x: x["start_ts"], reverse=True)
    return {
        "devices": devices_oee,
        "pareto": pareto,
        "downtimes": all_downtimes[:15],
        "valid_reasons": list(VALID_REASONS),
    }
