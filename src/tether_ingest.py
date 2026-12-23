#!/usr/bin/env python3
"""
Wireless Camera FTP Field Ingest & SSE Live Tether Deck for Hikawa MediaHub v1.2.

Strictly adheres to v1.2 reviewed guide rules:
- P1-7: Disabled by default; starts only on explicit user action with ephemeral password
        and configurable LAN-only bind + bounded passive port range (50000..50020).
- P1-8: Incoming files land on fast local NVMe staging (`cache/tether_staging/`) first;
        incomplete/aborted transfers are automatically deleted; completed files are moved
        to the target folder and indexed immediately.
- P1-4: Content-hash deduplication & non-overwrite auto-rename (never clobbers existing files).
- P1-9: Designed for Sony A7C II 5GHz Wi-Fi JPG-on-site live review (home full RAW+JPG copy
        via card reader automatically deduplicates exact JPGs!).
"""

from __future__ import annotations

import os
import queue
import re
import secrets
import shutil
import threading
import time
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

from config_manager import CACHE_DIR, detect_lan_ip, normalize_win_path
from image_pipeline import compute_quick_hash

try:
    from pyftpdlib.authorizers import DummyAuthorizer  # type: ignore
    from pyftpdlib.handlers import FTPHandler  # type: ignore
    from pyftpdlib.servers import FTPServer  # type: ignore

    HAS_PYFTPDLIB = True
except Exception:
    DummyAuthorizer = None
    FTPHandler = None
    FTPServer = None
    HAS_PYFTPDLIB = False

TETHER_MEDIA_EXTS = {
    ".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif",
    ".arw", ".raf", ".nef", ".dng", ".cr3", ".rw2",
    ".mp4", ".mov",
}


def _unique_dest(dest: Path) -> Path:
    if not dest.exists():
        return dest
    stem, suf, parent = dest.stem, dest.suffix, dest.parent
    for n in range(1, 9999):
        cand = parent / f"{stem}_tether{n}{suf}"
        if not cand.exists():
            return cand
    return parent / f"{stem}_{secrets.token_hex(3)}{suf}"


class TetherIngestManager:
    """Thread-safe controller for the optional FTP camera receiver and SSE live subscribers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._server: Any = None
        self._thread: Optional[threading.Thread] = None
        self._running = False
        self._bind_ip = "0.0.0.0"
        self._advertised_ip = ""
        self._port = 2121
        self._passive_range = (50000, 50020)
        self._username = "hina"
        self._password = ""
        self._dest_dir = ""
        self._staging_dir = CACHE_DIR / "tether_staging"
        self._session_id = ""
        self._started_at = ""
        self._received_count = 0
        self._skipped_dup_count = 0
        self._recent: Deque[Dict[str, Any]] = deque(maxlen=60)
        self._subscribers: List[queue.Queue] = []
        self._on_ingest_cb: Optional[Callable[[Path, str], Optional[Dict[str, Any]]]] = None

    def set_ingest_callback(self, cb: Callable[[Path, str], Optional[Dict[str, Any]]]) -> None:
        self._on_ingest_cb = cb

    def subscribe_sse(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=128)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe_sse(self, q: queue.Queue) -> None:
        with self._lock:
            try:
                self._subscribers.remove(q)
            except ValueError:
                pass

    def broadcast_event(self, event_type: str, payload: Dict[str, Any]) -> None:
        msg = {"event": event_type, "data": payload, "ts": time.time()}
        with self._lock:
            subs = list(self._subscribers)
        for q in subs:
            try:
                q.put_nowait(msg)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(msg)
                except Exception:
                    pass

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "available": HAS_PYFTPDLIB,
                "running": self._running,
                "session_id": self._session_id,
                "started_at": self._started_at,
                "bind_ip": self._bind_ip,
                "advertised_ip": self._advertised_ip or detect_lan_ip(),
                "port": self._port,
                "passive_range": [self._passive_range[0], self._passive_range[1]],
                "username": self._username if self._running else "",
                "password": self._password if self._running else "",
                "dest_dir": self._dest_dir,
                "received_count": self._received_count,
                "skipped_dup_count": self._skipped_dup_count,
                "recent": list(self._recent)[:20],
                "firewall_hint_ps": (
                    f"New-NetFirewallRule -DisplayName 'MediaHub FTP Tether (LAN)' -Direction Inbound "
                    f"-Action Allow -Protocol TCP -LocalPort {self._port},{self._passive_range[0]}-{self._passive_range[1]} "
                    f"-RemoteAddress LocalSubnet"
                ),
            }

    def start_ftp(
        self,
        dest_dir: str,
        port: int = 2121,
        passive_start: int = 50000,
        passive_end: int = 50020,
        bind_ip: str = "",
        username: str = "hina",
        password: str = "",
    ) -> Dict[str, Any]:
        if not HAS_PYFTPDLIB:
            raise RuntimeError("pyftpdlib is not installed (run: pip install pyftpdlib)")

        clean_dest = normalize_win_path(dest_dir)
        Path(clean_dest).mkdir(parents=True, exist_ok=True)
        self._staging_dir.mkdir(parents=True, exist_ok=True)

        with self._lock:
            if self._running:
                self._stop_locked()

            lan_ip = detect_lan_ip()
            actual_bind = bind_ip.strip() or lan_ip or "127.0.0.1"
            ephemeral_pwd = password.strip() or f"{secrets.randbelow(1000000):06d}"
            clean_user = re.sub(r"[^a-zA-Z0-9_-]", "", username or "hina") or "hina"
            sess_id = f"tether_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{secrets.token_hex(3)}"

            authorizer = DummyAuthorizer()
            # Restrict camera FTP user strictly to local NVMe staging directory (P1-8)
            authorizer.add_user(clean_user, ephemeral_pwd, str(self._staging_dir), perm="elradfmw")

            mgr = self

            class _MediaHubFTPHandler(FTPHandler):
                passive_ports = range(int(passive_start), int(passive_end) + 1)

                def on_file_received(self, file: str) -> None:
                    mgr._handle_staged_file(Path(file))

                def on_incomplete_file_received(self, file: str) -> None:
                    # P1-8: Clean up aborted/partial transfers automatically
                    try:
                        p = Path(file)
                        if p.exists():
                            p.unlink()
                    except Exception:
                        pass

            handler_cls = _MediaHubFTPHandler
            handler_cls.authorizer = authorizer
            handler_cls.banner = "Hikawa MediaHub v1.2 Live Tether Ingest Ready"
            if actual_bind != "0.0.0.0":
                handler_cls.masquerade_address = actual_bind

            server = FTPServer((actual_bind, int(port)), handler_cls)
            server.max_cons = 16
            server.max_cons_per_ip = 8

            self._server = server
            self._bind_ip = actual_bind
            self._advertised_ip = lan_ip if actual_bind == "0.0.0.0" else actual_bind
            self._port = int(port)
            self._passive_range = (int(passive_start), int(passive_end))
            self._username = clean_user
            self._password = ephemeral_pwd
            self._dest_dir = clean_dest
            self._session_id = sess_id
            self._started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            self._received_count = 0
            self._skipped_dup_count = 0
            self._recent.clear()
            self._running = True

            t = threading.Thread(target=self._serve_loop, args=(server,), daemon=True, name="MediaHub_FTP_Tether")
            self._thread = t
            t.start()

        st = self.status()
        self.broadcast_event("tether_status", {"running": True, "session_id": sess_id, "dest_dir": clean_dest})
        return st

    def _serve_loop(self, server: Any) -> None:
        try:
            server.serve_forever(timeout=0.5, blocking=True)
        except Exception:
            pass
        finally:
            with self._lock:
                if self._server is server:
                    self._running = False
                    self._server = None

    def _stop_locked(self) -> None:
        srv = self._server
        self._running = False
        self._server = None
        if srv is not None:
            try:
                srv.close_all()
            except Exception:
                pass
        # Clean leftover staging temp files
        if self._staging_dir.exists():
            for leftover in self._staging_dir.glob("*"):
                if leftover.is_file():
                    try:
                        leftover.unlink()
                    except Exception:
                        pass

    def stop_ftp(self) -> Dict[str, Any]:
        with self._lock:
            self._stop_locked()
        self.broadcast_event("tether_status", {"running": False})
        return self.status()

    def _handle_staged_file(self, staged_path: Path) -> None:
        """Validate staged upload, move to target folder without overwrite, index, and broadcast SSE."""
        if not staged_path.exists() or not staged_path.is_file():
            return
        ext = staged_path.suffix.lower()
        if ext not in TETHER_MEDIA_EXTS:
            try:
                staged_path.unlink()
            except Exception:
                pass
            return

        try:
            sz = staged_path.stat().st_size
            if sz <= 0:
                staged_path.unlink(missing_ok=True)
                return
            qh = compute_quick_hash(staged_path, size_bytes=sz)

            with self._lock:
                dest_dir = Path(self._dest_dir)
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest_path = dest_dir / staged_path.name

            # Content deduplication: if exact same file already sits in target folder, skip!
            if dest_path.exists():
                try:
                    if dest_path.stat().st_size == sz and compute_quick_hash(dest_path, size_bytes=sz) == qh:
                        staged_path.unlink(missing_ok=True)
                        with self._lock:
                            self._skipped_dup_count += 1
                        return
                except Exception:
                    pass
                dest_path = _unique_dest(dest_path)

            tmp_dest = dest_path.parent / f".mh_ftp_{secrets.token_hex(4)}_{dest_path.name}"
            shutil.move(str(staged_path), str(tmp_dest))
            os.replace(tmp_dest, dest_path)

            indexed_item: Optional[Dict[str, Any]] = None
            if self._on_ingest_cb is not None:
                indexed_item = self._on_ingest_cb(dest_path, qh)

            event_item = indexed_item or {
                "filename": dest_path.name,
                "path": str(dest_path),
                "size_mb": round(sz / 1048576.0, 2),
                "received_at": datetime.now().strftime("%H:%M:%S"),
            }
            event_item["received_at"] = datetime.now().strftime("%H:%M:%S")
            with self._lock:
                self._received_count += 1
                self._recent.appendleft(event_item)
            self.broadcast_event("tether_new_asset", event_item)
        except Exception:
            try:
                if staged_path.exists():
                    staged_path.unlink()
            except Exception:
                pass


TETHER_MANAGER = TetherIngestManager()
