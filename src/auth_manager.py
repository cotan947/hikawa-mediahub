#!/usr/bin/env python3
"""
Device-token authentication & pairing manager for Hikawa MediaHub v1.2.

Security model (strictly adhering to v1.2 reviewed guide P0-2):
- Localhost (127.0.0.1 / ::1) is always trusted (host UI, pairing creation, stdio MCP bridge).
- auth_mode:
    * "off": backward-compatible open access within LAN/P2P firewall.
    * "write_only" (default): GET/HEAD/OPTIONS reads work without pairing;
      ALL write endpoints (POST/PUT/DELETE/PATCH) from non-localhost require
      a valid HttpOnly cookie (`mh_device_token`) or `Authorization: Bearer <token>`.
    * "all": all non-localhost API/media requests require a valid device token.
- Pairing codes are short-lived (5 minutes), single-use, and can ONLY be created from localhost.
- Tokens are stored in SQLite as SHA-256 digests (never plaintext) and can be revoked instantly.
"""

from __future__ import annotations

import hashlib
import secrets
import sqlite3
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

AUTH_COOKIE_NAME = "mh_device_token"
PAIR_CODE_TTL_SEC = 300.0

# Routes exempt from auth even in "all" mode so the UI shell and pairing handshake work
PUBLIC_EXEMPT_PATHS = {
    "/",
    "/manifest.json",
    "/sw.js",
    "/icon.svg",
    "/icon-192.png",
    "/icon-512.png",
    "/api/auth/status",
    "/api/auth/pair/redeem",
    "/api/client/diag",
}


def is_localhost_client(client_host: str) -> bool:
    """Return True iff the TCP peer is loopback."""
    h = (client_host or "").strip().lower()
    return h in ("127.0.0.1", "::1", "localhost", "::ffff:127.0.0.1")


def _hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def ensure_auth_schema(conn: sqlite3.Connection) -> None:
    """Idempotently create device_tokens and pair_codes tables."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS device_tokens (
            token_id TEXT PRIMARY KEY,
            token_hash TEXT UNIQUE NOT NULL,
            device_name TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT 'full',
            created_at TEXT NOT NULL,
            last_used_at TEXT NOT NULL,
            revoked INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS pair_codes (
            code TEXT PRIMARY KEY,
            device_hint TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT 'full',
            expires_at REAL NOT NULL,
            used INTEGER NOT NULL DEFAULT 0
        );
        """
    )
    conn.commit()


def create_pair_code(
    conn: sqlite3.Connection,
    device_hint: str = "Mobile / Mac",
    scope: str = "full",
    ttl_sec: float = PAIR_CODE_TTL_SEC,
) -> Dict[str, Any]:
    """Generate a single-use short-lived pairing code (must be gated to localhost by caller)."""
    now = time.time()
    # Prune expired codes
    conn.execute("DELETE FROM pair_codes WHERE expires_at < ? OR used = 1", (now - 60,))
    code = f"{secrets.randbelow(1000000):06d}"
    # Ensure uniqueness among active codes
    for _ in range(5):
        if not conn.execute("SELECT 1 FROM pair_codes WHERE code = ?", (code,)).fetchone():
            break
        code = f"{secrets.randbelow(1000000):06d}"
    expires_at = now + max(30.0, float(ttl_sec))
    clean_scope = scope if scope in ("full", "mcp", "read_only") else "full"
    conn.execute(
        "INSERT OR REPLACE INTO pair_codes (code, device_hint, scope, expires_at, used) VALUES (?, ?, ?, ?, 0)",
        (code, (device_hint or "Device").strip()[:80], clean_scope, expires_at),
    )
    conn.commit()
    return {
        "code": code,
        "device_hint": (device_hint or "Device").strip()[:80],
        "scope": clean_scope,
        "expires_in_sec": int(ttl_sec),
        "expires_at": expires_at,
    }


def redeem_pair_code(
    conn: sqlite3.Connection,
    code: str,
    device_name: str = "",
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Exchange a valid unused pairing code for a persistent device token."""
    clean_code = (code or "").strip()
    if not clean_code:
        return None, "Pairing code is required"
    row = conn.execute(
        "SELECT code, device_hint, scope, expires_at, used FROM pair_codes WHERE code = ?",
        (clean_code,),
    ).fetchone()
    if not row:
        return None, "Invalid pairing code"
    if int(row[4]) != 0:
        return None, "Pairing code already used"
    if time.time() > float(row[3]):
        return None, "Pairing code expired"

    # Mark code used atomically
    cur = conn.execute(
        "UPDATE pair_codes SET used = 1 WHERE code = ? AND used = 0",
        (clean_code,),
    )
    if cur.rowcount != 1:
        conn.commit()
        return None, "Pairing code already redeemed"

    raw_token = "mht_" + secrets.token_urlsafe(32)
    token_id = "dev_" + secrets.token_hex(6)
    token_hash = _hash_token(raw_token)
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    final_name = (device_name or row[1] or "Paired Device").strip()[:80]
    scope = str(row[2] or "full")
    conn.execute(
        """
        INSERT INTO device_tokens (token_id, token_hash, device_name, scope, created_at, last_used_at, revoked)
        VALUES (?, ?, ?, ?, ?, ?, 0)
        """,
        (token_id, token_hash, final_name, scope, now_iso, now_iso),
    )
    conn.commit()
    return {
        "token": raw_token,
        "token_id": token_id,
        "device_name": final_name,
        "scope": scope,
        "created_at": now_iso,
    }, None


def create_direct_token(
    conn: sqlite3.Connection,
    device_name: str = "Local MCP Client",
    scope: str = "mcp",
) -> Dict[str, Any]:
    """Create a token directly from localhost (for Mac Agent / MCP setup)."""
    raw_token = "mht_" + secrets.token_urlsafe(32)
    token_id = "dev_" + secrets.token_hex(6)
    token_hash = _hash_token(raw_token)
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    clean_scope = scope if scope in ("full", "mcp", "read_only") else "mcp"
    clean_name = (device_name or "API Token").strip()[:80]
    conn.execute(
        """
        INSERT INTO device_tokens (token_id, token_hash, device_name, scope, created_at, last_used_at, revoked)
        VALUES (?, ?, ?, ?, ?, ?, 0)
        """,
        (token_id, token_hash, clean_name, clean_scope, now_iso, now_iso),
    )
    conn.commit()
    return {
        "token": raw_token,
        "token_id": token_id,
        "device_name": clean_name,
        "scope": clean_scope,
        "created_at": now_iso,
    }


def verify_token(conn: sqlite3.Connection, raw_token: str) -> Optional[Dict[str, Any]]:
    """Verify raw bearer/cookie token against SQLite; returns device record if valid & active."""
    if not raw_token or len(raw_token) < 16:
        return None
    th = _hash_token(raw_token.strip())
    row = conn.execute(
        "SELECT token_id, device_name, scope, created_at, last_used_at, revoked FROM device_tokens WHERE token_hash = ?",
        (th,),
    ).fetchone()
    if not row or int(row[5]) != 0:
        return None
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    # Update last_used_at lazily (at most once per minute granularity)
    if str(row[4])[:16] != now_iso[:16]:
        try:
            conn.execute("UPDATE device_tokens SET last_used_at = ? WHERE token_id = ?", (now_iso, row[0]))
            conn.commit()
        except Exception:
            pass
    return {
        "token_id": row[0],
        "device_name": row[1],
        "scope": row[2],
        "created_at": row[3],
        "last_used_at": now_iso,
    }


def list_devices(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """List all paired device tokens (active and revoked, never exposing token hashes)."""
    rows = conn.execute(
        """
        SELECT token_id, device_name, scope, created_at, last_used_at, revoked
        FROM device_tokens
        ORDER BY revoked ASC, last_used_at DESC
        """
    ).fetchall()
    return [
        {
            "token_id": r[0],
            "device_name": r[1],
            "scope": r[2],
            "created_at": r[3],
            "last_used_at": r[4],
            "revoked": bool(r[5]),
        }
        for r in rows
    ]


def revoke_device(conn: sqlite3.Connection, token_id: str) -> bool:
    """Revoke a paired device token immediately."""
    cur = conn.execute("UPDATE device_tokens SET revoked = 1 WHERE token_id = ?", (token_id,))
    conn.commit()
    return cur.rowcount > 0


def extract_token_from_headers_and_cookies(
    auth_header: str,
    cookie_token: str,
) -> str:
    """Extract raw token from Authorization Bearer header or HttpOnly cookie."""
    ah = (auth_header or "").strip()
    if ah.lower().startswith("bearer "):
        return ah[7:].strip()
    return (cookie_token or "").strip()
