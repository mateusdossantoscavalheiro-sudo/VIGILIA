"""
VIGILIA — Authentication, Session Management & Audit Trail
Backed by a dedicated SQLite database (vigilia_auth.db) in WAL mode so login
remains available independently of the Historian database.

Password hashing:
  - Uses argon2-cffi when installed (preferred per specification).
  - Falls back to PBKDF2-HMAC-SHA256 (310,000 iterations, per-user random salt)
    if argon2-cffi is unavailable.
"""

from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import os
from pathlib import Path
import secrets
import sqlite3
import time

try:
    from argon2 import PasswordHasher  # type: ignore
    from argon2.exceptions import VerifyMismatchError, InvalidHashError  # type: ignore

    _ARGON2 = PasswordHasher()
    HASH_ALGO = "argon2id"
except Exception:
    _ARGON2 = None
    HASH_ALGO = "pbkdf2_sha256"

SESSION_COOKIE_NAME = "vigilia_session"
SESSION_TTL_HOURS = int(os.getenv("VIGILIA_SESSION_TTL_HOURS", "24"))
COOKIE_SECURE = os.getenv("VIGILIA_COOKIE_SECURE", "false").lower() in ("1", "true", "yes")
RATE_LIMIT_MAX = 5
RATE_LIMIT_WINDOW_S = 60.0

_login_attempts: dict[str, deque[float]] = defaultdict(deque)


def _now_utc() -> datetime:
    return datetime.now(tz=timezone.utc)


def _now_iso() -> str:
    return _now_utc().isoformat()


def open_auth_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_auth_db(db_path: Path) -> None:
    conn = open_auth_db(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'admin',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS auth_sessions (
                token_hash TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (user_id) REFERENCES auth_users(id) ON DELETE CASCADE
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                username TEXT NOT NULL,
                client_ip TEXT NOT NULL,
                action TEXT NOT NULL,
                target_id TEXT,
                details TEXT
            )
            """
        )
    finally:
        conn.close()


def hash_password(password: str) -> str:
    if _ARGON2 is not None:
        return _ARGON2.hash(password)
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 310_000)
    return f"pbkdf2_sha256$310000${salt}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    if stored_hash.startswith("$argon2"):
        if _ARGON2 is None:
            return False
        try:
            return _ARGON2.verify(stored_hash, password)
        except (VerifyMismatchError, InvalidHashError, Exception):
            return False

    if stored_hash.startswith("pbkdf2_sha256$"):
        try:
            _, iter_s, salt, digest_hex = stored_hash.split("$", 3)
            dk = hashlib.pbkdf2_hmac(
                "sha256",
                password.encode("utf-8"),
                salt.encode("utf-8"),
                int(iter_s),
            )
            return hmac.compare_digest(dk.hex(), digest_hex)
        except Exception:
            return False
    return False


def _hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def get_client_ip(request_client_host: str | None, headers) -> str:
    remote = request_client_host or "unknown"
    if remote == "127.0.0.1":
        cf_ip = headers.get("cf-connecting-ip")
        if cf_ip:
            return cf_ip.strip()
        xff = headers.get("x-forwarded-for")
        if xff:
            return xff.split(",")[0].strip()
    return remote


def check_rate_limit(client_ip: str, username: str) -> bool:
    """Returns True if the request is allowed, False if rate limit is exceeded."""
    key = f"{client_ip}:{username.strip().lower()}"
    now = time.monotonic()
    bucket = _login_attempts[key]
    while bucket and (now - bucket[0]) > RATE_LIMIT_WINDOW_S:
        bucket.popleft()
    if len(bucket) >= RATE_LIMIT_MAX:
        return False
    bucket.append(now)
    return True


def clear_rate_limit(client_ip: str, username: str) -> None:
    key = f"{client_ip}:{username.strip().lower()}"
    _login_attempts.pop(key, None)


def log_audit(
    db_path: Path,
    username: str,
    client_ip: str,
    action: str,
    target_id: str | None = None,
    details: str | None = None,
) -> None:
    conn = open_auth_db(db_path)
    try:
        conn.execute(
            """
            INSERT INTO audit_logs (ts_utc, username, client_ip, action, target_id, details)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (_now_iso(), username, client_ip, action, target_id, details),
        )
    finally:
        conn.close()


def needs_initial_setup(db_path: Path) -> bool:
    conn = open_auth_db(db_path)
    try:
        count = conn.execute("SELECT COUNT(*) FROM auth_users").fetchone()[0]
        return count == 0
    finally:
        conn.close()


def setup_first_user(db_path: Path, username: str, password: str, client_ip: str) -> dict:
    clean_user = username.strip().lower()
    if len(clean_user) < 3:
        raise ValueError("Username must be at least 3 characters.")
    if len(password) < 6:
        raise ValueError("Password must be at least 6 characters.")

    pw_hash = hash_password(password)
    now_iso = _now_iso()

    conn = open_auth_db(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        count = conn.execute("SELECT COUNT(*) FROM auth_users").fetchone()[0]
        if count > 0:
            conn.execute("ROLLBACK;")
            raise PermissionError("Initial setup has already been completed.")

        cur = conn.execute(
            """
            INSERT INTO auth_users (username, password_hash, role, created_at)
            VALUES (?, ?, 'admin', ?)
            """,
            (clean_user, pw_hash, now_iso),
        )
        user_id = cur.lastrowid
        conn.execute(
            """
            INSERT INTO audit_logs (ts_utc, username, client_ip, action, target_id, details)
            VALUES (?, ?, ?, 'setup', ?, ?)
            """,
            (now_iso, clean_user, client_ip, str(user_id), f"Initial admin created ({HASH_ALGO})"),
        )
        conn.execute("COMMIT;")
        return {"id": user_id, "username": clean_user, "role": "admin"}
    except Exception:
        try:
            conn.execute("ROLLBACK;")
        except Exception:
            pass
        raise
    finally:
        conn.close()


def authenticate_user(db_path: Path, username: str, password: str) -> dict | None:
    clean_user = username.strip().lower()
    conn = open_auth_db(db_path)
    try:
        row = conn.execute(
            "SELECT id, username, password_hash, role FROM auth_users WHERE username = ?",
            (clean_user,),
        ).fetchone()
        if not row or not verify_password(password, row["password_hash"]):
            return None
        return {"id": row["id"], "username": row["username"], "role": row["role"]}
    finally:
        conn.close()


def create_session(db_path: Path, user_id: int) -> str:
    raw_token = secrets.token_urlsafe(32)
    token_hash = _hash_token(raw_token)
    now = _now_utc()
    expires = now + timedelta(hours=SESSION_TTL_HOURS)
    conn = open_auth_db(db_path)
    try:
        conn.execute(
            """
            INSERT INTO auth_sessions (token_hash, user_id, expires_at, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (token_hash, user_id, expires.isoformat(), now.isoformat()),
        )
        return raw_token
    finally:
        conn.close()


def get_session_user(db_path: Path, raw_token: str | None) -> dict | None:
    if not raw_token:
        return None
    token_hash = _hash_token(raw_token)
    conn = open_auth_db(db_path)
    try:
        row = conn.execute(
            """
            SELECT u.id, u.username, u.role, s.expires_at
            FROM auth_sessions s
            JOIN auth_users u ON u.id = s.user_id
            WHERE s.token_hash = ?
            """,
            (token_hash,),
        ).fetchone()
        if not row:
            return None
        try:
            exp = datetime.fromisoformat(row["expires_at"])
        except Exception:
            conn.execute("DELETE FROM auth_sessions WHERE token_hash = ?", (token_hash,))
            return None
        if exp <= _now_utc():
            conn.execute("DELETE FROM auth_sessions WHERE token_hash = ?", (token_hash,))
            return None
        return {"id": row["id"], "username": row["username"], "role": row["role"]}
    finally:
        conn.close()


def delete_session(db_path: Path, raw_token: str | None) -> None:
    if not raw_token:
        return
    token_hash = _hash_token(raw_token)
    conn = open_auth_db(db_path)
    try:
        conn.execute("DELETE FROM auth_sessions WHERE token_hash = ?", (token_hash,))
    finally:
        conn.close()
