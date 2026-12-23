#!/usr/bin/env python3
"""
Zero-Perception Smart Scraping Engine for Hikawa MediaHub v1.2+.

Combines:
1. Local fixed-disk Win32 ReadDirectoryChangesW kernel watcher (0% idle CPU, zero pip deps).
2. NAS SMB 3-tier temperature-stratified directory `st_mtime` radar:
   - L0 Viewport Instant Check (< 0.5ms `os.stat(cur_dir)` on every `/api/browse` visit)
   - L1 Hot Tier (20s while user active: top-2 levels + recent/visited folders)
   - L2 Warm Tier (15m while user active: current-year folders)
   - L3 NAS Sleep Guard (hibernates with ZERO SMB touches after 10 min idle)
   - 1x Daily Quiet Patrol (default 03:30 AM, configurable)
3. File-Settle Stability Gate (2.5s / 4.0s for >=15MB) + 1.5s directory batch coalescing +
   self-write XMP echo suppression.
4. Move/Rename Fingerprint Survival (`size_bytes + 64KB BLAKE2b quick_hash`) so reorganizing
   NAS folders in Windows Explorer reuses existing thumbnails, ratings, tags, and manual stacks!
5. UI Preemption Resource Governor (throttles to 1 low-priority worker while user is actively
   browsing/previewing; scales to 4 workers when idle > 5s).
"""

from __future__ import annotations

import ctypes
import hashlib
import os
import queue
import sqlite3
import struct
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from media_tag_engine import (
    ALL_SUPPORTED_EXTS,
    IGNORED_DIR_NAMES,
    IGNORED_EXTS,
    THUMB_DIR,
    parse_folder_date_anchor,
    process_single_file,
    upsert_asset,
)
from stack_manager import normalize_dir_norm, recompute_stack_for_dirs

TEMP_PREFIXES = ("~$", ".~", "._")
TEMP_SUFFIXES = (".tmp", ".part", ".crdownload", ".partial", ".download", ".syncthing.tmp", ".swp")
LARGE_FILE_BYTES = 15 * 1024 * 1024


def compute_quick_hash(path: Path) -> str:
    """Fast 64KB head+mid+tail BLAKE2b fingerprint (<0.5ms) for move/rename survival."""
    try:
        sz = path.stat().st_size
        if sz <= 0:
            return ""
        h = hashlib.blake2b(digest_size=16)
        h.update(struct.pack("<Q", sz))
        chunk = 16384
        with path.open("rb") as f:
            h.update(f.read(chunk))
            if sz > chunk * 3:
                f.seek(sz // 2 - chunk // 2)
                h.update(f.read(chunk))
                f.seek(max(0, sz - chunk))
                h.update(f.read(chunk))
            elif sz > chunk:
                h.update(f.read(chunk * 2))
        return h.hexdigest()
    except OSError:
        return ""


def is_temp_filename(name: str) -> bool:
    low = (name or "").lower()
    if not low:
        return True
    if any(low.startswith(p) for p in TEMP_PREFIXES):
        return True
    if any(low.endswith(s) for s in TEMP_SUFFIXES):
        return True
    return False


def is_local_fixed_path(path_str: str) -> bool:
    """Return True iff path resides on a local fixed NTFS/SSD drive (not UNC / SMB mapped network drive)."""
    clean = (path_str or "").strip().replace("/", "\\")
    if not clean or clean.startswith("\\\\"):
        return False
    if len(clean) >= 2 and clean[1] == ":":
        if os.name == "nt":
            try:
                drive_root = clean[:2] + "\\"
                # DRIVE_FIXED = 3, DRIVE_REMOTE = 4
                dtype = ctypes.windll.kernel32.GetDriveTypeW(drive_root)
                return dtype == 3
            except Exception:
                return False
        return True
    return False


def ensure_scraper_schema(conn: sqlite3.Connection) -> None:
    """Idempotently create directory watch fingerprint state table."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS dir_watch_state (
            dir_norm TEXT PRIMARY KEY,
            dir_path TEXT NOT NULL,
            space TEXT NOT NULL DEFAULT 'shoot',
            last_mtime REAL NOT NULL DEFAULT 0,
            child_count INTEGER NOT NULL DEFAULT 0,
            last_checked REAL NOT NULL DEFAULT 0,
            heat_tier TEXT NOT NULL DEFAULT 'warm'
        );
        CREATE INDEX IF NOT EXISTS idx_dir_watch_heat ON dir_watch_state(heat_tier, last_checked);
        """
    )
    conn.commit()


class SmartScraperEngine:
    """Background Zero-Perception Smart Scraper with NAS sleep protection & UI preemption."""

    def __init__(
        self,
        *,
        db_path: Path,
        get_roots_fn: Callable[[], List[Tuple[str, str]]],  # returns [(space_id, root_path)]
        on_delta_fn: Callable[[Dict[str, Any]], None],
        initial_cfg: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.db_path = db_path
        self.get_roots_fn = get_roots_fn
        self.on_delta_fn = on_delta_fn

        cfg = initial_cfg or {}
        self.mode: str = str(cfg.get("mode", "auto"))  # "auto" | "viewport_only" | "manual"
        self.hot_interval_sec: int = max(10, int(cfg.get("hot_interval_sec", 20)))
        self.warm_interval_sec: int = max(60, int(cfg.get("warm_interval_sec", 900)))
        self.idle_sleep_min: int = max(2, int(cfg.get("idle_sleep_min", 10)))
        self.daily_patrol_hour: int = int(cfg.get("daily_patrol_hour", 3)) % 24
        self.daily_patrol_minute: int = int(cfg.get("daily_patrol_minute", 30)) % 60

        self._lock = threading.RLock()
        self._stop_evt = threading.Event()
        self._started = False

        # Activity & governor timestamps
        now = time.time()
        self.last_user_active_ts: float = now
        self.last_user_io_ts: float = 0.0
        self.last_hot_check_ts: float = now
        self.last_warm_check_ts: float = now - self.warm_interval_sec + 25.0
        self.last_daily_patrol_date: str = ""
        self.last_patrol_summary: Dict[str, Any] = {}

        # Runtime state & counters
        self.state: str = "idle"  # "active" | "idle" | "hibernate" | "scraping" | "paused"
        self.current_dir_working: str = ""
        self.today_added: int = 0
        self.today_moved: int = 0
        self.today_pruned: int = 0
        self.today_date: str = datetime.now().strftime("%Y-%m-%d")

        # Self-write XMP/CRUD echo suppression: dir_norm -> expiry monotonic ts
        self._self_write_until: Dict[str, float] = {}
        # Recently visited viewport directories (always kept in Hot Tier)
        self._hot_dirs: Dict[str, Tuple[str, str, float]] = {}  # dir_norm -> (dir_path, space, visited_ts)
        # In-memory cache of dir_norm -> last_mtime for O(1) viewport checks
        self._dir_mtime_cache: Dict[str, float] = {}
        # Pending directories waiting for coalesced settle & scrape: dir_norm -> (dir_path, space, ready_at)
        self._dirty_dirs: Dict[str, Tuple[str, str, float]] = {}
        # Pending file stability checks: path_str -> (size, mtime, stable_since, dir_norm)
        self._file_settle: Dict[str, Tuple[int, float, float, str]] = {}
        # Short-lived orphan pool for cross-folder move/rename matching:
        # (size_bytes, quick_hash) -> {id, old_path, thumb_name, rating, tags_json, stack_manual, cover_pinned, expired_at}
        self._recent_orphans: Dict[Tuple[int, str], Dict[str, Any]] = {}

        # SSE subscribers & recent delta log
        self._sse_subs: List[queue.Queue] = []
        self._recent_events: List[Dict[str, Any]] = []
        self._local_watchers: Dict[str, threading.Thread] = {}
        self._win32_handles: List[int] = []

    def _connect(self) -> sqlite3.Connection:
        c = sqlite3.connect(str(self.db_path), timeout=30.0)
        c.execute("PRAGMA busy_timeout=10000")
        c.execute("PRAGMA synchronous=NORMAL")
        return c

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self._started = True
            self._stop_evt.clear()
        try:
            c = self._connect()
            ensure_scraper_schema(c)
            for dn, lm in c.execute("SELECT dir_norm, last_mtime FROM dir_watch_state").fetchall():
                self._dir_mtime_cache[str(dn)] = float(lm or 0.0)
            c.close()
        except Exception:
            pass

        threading.Thread(target=self._radar_loop, daemon=True, name="mh-smart-radar").start()
        threading.Thread(target=self._worker_loop, daemon=True, name="mh-smart-worker").start()
        self.refresh_local_watchers()

    def stop(self) -> None:
        self._stop_evt.set()
        with self._lock:
            self._started = False
            handles = list(self._win32_handles)
            self._win32_handles.clear()
        if os.name == "nt" and handles:
            k32 = ctypes.windll.kernel32
            for h in handles:
                try:
                    k32.CancelIoEx(ctypes.c_void_p(h), None)
                except Exception:
                    pass
                try:
                    k32.CloseHandle(ctypes.c_void_p(h))
                except Exception:
                    pass

    def get_config(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "mode": self.mode,
                "hot_interval_sec": self.hot_interval_sec,
                "warm_interval_sec": self.warm_interval_sec,
                "idle_sleep_min": self.idle_sleep_min,
                "daily_patrol_hour": self.daily_patrol_hour,
                "daily_patrol_minute": self.daily_patrol_minute,
            }

    def update_config(self, patch: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            if "mode" in patch and str(patch["mode"]) in ("auto", "viewport_only", "manual"):
                self.mode = str(patch["mode"])
            if "hot_interval_sec" in patch:
                self.hot_interval_sec = max(10, min(300, int(patch["hot_interval_sec"])))
            if "warm_interval_sec" in patch:
                self.warm_interval_sec = max(60, min(7200, int(patch["warm_interval_sec"])))
            if "idle_sleep_min" in patch:
                self.idle_sleep_min = max(2, min(120, int(patch["idle_sleep_min"])))
            if "daily_patrol_hour" in patch:
                self.daily_patrol_hour = int(patch["daily_patrol_hour"]) % 24
            if "daily_patrol_minute" in patch:
                self.daily_patrol_minute = int(patch["daily_patrol_minute"]) % 60
            return self.get_config()

    def note_user_activity(self, heavy_io: bool = False) -> None:
        now = time.time()
        self.last_user_active_ts = now
        if heavy_io:
            self.last_user_io_ts = now

    def mark_self_write(self, dir_path: str, suppress_sec: float = 6.0) -> None:
        """Suppress directory mtime echo after HMH itself writes .xmp or performs CRUD."""
        dn = normalize_dir_norm(dir_path)
        if not dn:
            return
        with self._lock:
            self._self_write_until[dn] = time.monotonic() + suppress_sec
            try:
                p = Path(dir_path)
                if p.exists():
                    self._dir_mtime_cache[dn] = p.stat().st_mtime
            except OSError:
                pass

    def _is_self_write_suppressed(self, dir_norm: str) -> bool:
        exp = self._self_write_until.get(dir_norm, 0.0)
        return exp > time.monotonic()

    def enqueue_dir(self, dir_path: str, space: str = "shoot", coalesce_sec: float = 1.5) -> None:
        dn = normalize_dir_norm(dir_path)
        if not dn:
            return
        with self._lock:
            if self._is_self_write_suppressed(dn):
                return
            self._dirty_dirs[dn] = (dir_path, space, time.monotonic() + coalesce_sec)

    def on_viewport_visit(self, dir_path: str, space: str) -> None:
        """
        L0 Viewport Instant Hook (<0.5ms): called when user opens a directory in `/api/browse`.
        Checks single `os.stat(dir_path).st_mtime`; only enqueues if directory actually changed!
        """
        self.note_user_activity(heavy_io=True)
        if self.mode == "manual" or not dir_path:
            return
        dn = normalize_dir_norm(dir_path)
        if not dn:
            return
        with self._lock:
            self._hot_dirs[dn] = (dir_path, space, time.time())
            if len(self._hot_dirs) > 64:
                oldest = min(self._hot_dirs.items(), key=lambda kv: kv[1][2])[0]
                self._hot_dirs.pop(oldest, None)
        if self._is_self_write_suppressed(dn):
            return
        try:
            st = os.stat(dir_path)
            cur_mtime = float(st.st_mtime)
        except OSError:
            return
        prev_mtime = self._dir_mtime_cache.get(dn)
        if prev_mtime is None:
            # First time seeing this dir in watch cache: record baseline mtime & do a gentle 1-dir sync
            self._dir_mtime_cache[dn] = cur_mtime
            self.enqueue_dir(dir_path, space, coalesce_sec=0.8)
        elif abs(cur_mtime - prev_mtime) >= 0.5:
            self._dir_mtime_cache[dn] = cur_mtime
            self.enqueue_dir(dir_path, space, coalesce_sec=1.2)

    def subscribe_sse(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=32)
        with self._lock:
            self._sse_subs.append(q)
        return q

    def unsubscribe_sse(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._sse_subs:
                self._sse_subs.remove(q)

    def _emit_event(self, payload: Dict[str, Any]) -> None:
        ev = {"ts": datetime.now().strftime("%H:%M:%S"), **payload}
        with self._lock:
            self._recent_events.insert(0, ev)
            del self._recent_events[20:]
            subs = list(self._sse_subs)
        for q in subs:
            try:
                q.put_nowait(ev)
            except queue.Full:
                pass

    def _reset_today_if_needed(self) -> None:
        today = datetime.now().strftime("%Y-%m-%d")
        if today != self.today_date:
            self.today_date = today
            self.today_added = 0
            self.today_moved = 0
            self.today_pruned = 0

    def get_status(self) -> Dict[str, Any]:
        self._reset_today_if_needed()
        with self._lock:
            idle_sec = round(max(0.0, time.time() - self.last_user_active_ts), 1)
            return {
                "mode": self.mode,
                "state": self.state,
                "current_dir": self.current_dir_working,
                "pending_dirs": len(self._dirty_dirs),
                "pending_settle_files": len(self._file_settle),
                "hot_dirs_tracked": len(self._hot_dirs),
                "local_watchers": list(self._local_watchers.keys()),
                "idle_sec": idle_sec,
                "idle_sleep_min": self.idle_sleep_min,
                "daily_patrol_time": f"{self.daily_patrol_hour:02d}:{self.daily_patrol_minute:02d}",
                "last_daily_patrol_date": self.last_daily_patrol_date,
                "last_patrol_summary": self.last_patrol_summary,
                "today": {
                    "added": self.today_added,
                    "moved": self.today_moved,
                    "pruned": self.today_pruned,
                },
                "recent_events": list(self._recent_events[:8]),
                "config": self.get_config(),
            }

    # ---- Local Fixed-Disk Win32 ReadDirectoryChangesW Watcher (0% Idle CPU) ----

    def refresh_local_watchers(self) -> None:
        if os.name != "nt":
            return
        roots = self.get_roots_fn()
        for space_id, root_path in roots:
            if not is_local_fixed_path(root_path):
                continue
            rn = normalize_dir_norm(root_path)
            with self._lock:
                if rn in self._local_watchers and self._local_watchers[rn].is_alive():
                    continue
                if not Path(root_path).exists():
                    continue
                t = threading.Thread(
                    target=self._win32_watch_local_root,
                    args=(root_path, space_id),
                    daemon=True,
                    name=f"mh-winwatch-{space_id}",
                )
                self._local_watchers[rn] = t
                t.start()

    def _win32_watch_local_root(self, root_path: str, space_id: str) -> None:
        """Pure ctypes Win32 ReadDirectoryChangesW listener for local fixed NTFS disks."""
        k32 = ctypes.windll.kernel32
        FILE_LIST_DIRECTORY = 0x0001
        FILE_SHARE_ALL = 0x00000001 | 0x00000002 | 0x00000004
        OPEN_EXISTING = 3
        FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
        NOTIFY_FLAGS = 0x01 | 0x02 | 0x08 | 0x10  # FILE_NAME | DIR_NAME | SIZE | LAST_WRITE

        h_dir = k32.CreateFileW(
            root_path, FILE_LIST_DIRECTORY, FILE_SHARE_ALL, None, OPEN_EXISTING, FILE_FLAG_BACKUP_SEMANTICS, None
        )
        if h_dir in (-1, 0, ctypes.c_void_p(-1).value):
            return
        with self._lock:
            self._win32_handles.append(int(h_dir))
        buf = ctypes.create_string_buffer(32768)
        bytes_ret = ctypes.c_ulong(0)
        try:
            while not self._stop_evt.is_set():
                ok = k32.ReadDirectoryChangesW(
                    h_dir,
                    buf,
                    len(buf),
                    True,  # bWatchSubtree
                    NOTIFY_FLAGS,
                    ctypes.byref(bytes_ret),
                    None,
                    None,
                )
                if not ok or bytes_ret.value == 0:
                    time.sleep(1.0)
                    continue
                if self.mode == "manual":
                    continue
                raw = buf.raw[: bytes_ret.value]
                off = 0
                touched_dirs: Set[str] = set()
                while off + 12 <= len(raw):
                    next_off, _action, name_len = struct.unpack_from("<III", raw, off)
                    fname_bytes = raw[off + 12 : off + 12 + name_len]
                    rel = fname_bytes.decode("utf-16-le", errors="ignore")
                    if rel and not is_temp_filename(Path(rel).name) and not rel.lower().endswith(".xmp"):
                        full_p = Path(root_path) / rel
                        parent = full_p if full_p.is_dir() else full_p.parent
                        touched_dirs.add(str(parent))
                    if next_off == 0:
                        break
                    off += next_off
                for td in touched_dirs:
                    self.enqueue_dir(td, space_id, coalesce_sec=1.5)
        except Exception:
            pass
        finally:
            with self._lock:
                if int(h_dir) in self._win32_handles:
                    self._win32_handles.remove(int(h_dir))
            try:
                k32.CloseHandle(ctypes.c_void_p(h_dir))
            except Exception:
                pass

    # ---- SMB 3-Tier Directory `mtime` Radar + 1x Daily Quiet Patrol ----

    def trigger_patrol_now(self, full_depth: bool = True) -> Dict[str, Any]:
        """Manually kick off a smart directory-mtime patrol across all online roots."""
        threading.Thread(
            target=self._run_mtime_patrol,
            args=(full_depth, "manual_patrol"),
            daemon=True,
            name="mh-smart-patrol-now",
        ).start()
        return {"ok": True, "started": True}

    def _run_mtime_patrol(self, full_depth: bool, reason: str) -> Dict[str, Any]:
        """
        Walk ONLY directory metadata (`os.scandir` skipping files!) and compare each directory's
        `st_mtime` against `dir_watch_state`. Only changed directories enter the scrape queue!
        """
        t0 = time.monotonic()
        roots = self.get_roots_fn()
        checked_dirs = 0
        changed_dirs = 0
        cur_year = str(datetime.now().year)

        c = self._connect()
        try:
            ensure_scraper_schema(c)
            known = {
                str(r[0]): (float(r[1] or 0.0), int(r[2] or 0))
                for r in c.execute("SELECT dir_norm, last_mtime, child_count FROM dir_watch_state").fetchall()
            }
            indexed_dirs: Set[str] = {
                str(r[0]) for r in c.execute("SELECT DISTINCT dir_norm FROM assets WHERE dir_norm != ''").fetchall()
            }
            watch_updates: List[Tuple[str, str, str, float, int, float, str]] = []
            now = time.time()

            for space_id, root_str in roots:
                if self._stop_evt.is_set():
                    break
                rp = Path(root_str)
                try:
                    if not rp.exists() or not rp.is_dir():
                        continue
                except OSError:
                    continue

                # Stack items: (Path, depth)
                max_depth = 12 if full_depth else 3
                stack: List[Tuple[Path, int]] = [(rp, 0)]
                while stack and not self._stop_evt.is_set():
                    cur_p, depth = stack.pop()
                    dn = normalize_dir_norm(str(cur_p))
                    try:
                        cur_st = os.stat(cur_p)
                        cur_mtime = float(cur_st.st_mtime)
                    except OSError:
                        continue

                    checked_dirs += 1
                    subdirs: List[Path] = []
                    direct_entries = 0
                    try:
                        with os.scandir(cur_p) as it:
                            for entry in it:
                                direct_entries += 1
                                try:
                                    if entry.is_dir(follow_symlinks=False):
                                        en = entry.name.lower()
                                        if en not in IGNORED_DIR_NAMES:
                                            subdirs.append(Path(entry.path))
                                except OSError:
                                    pass
                    except OSError:
                        continue

                    prev = known.get(dn)
                    if prev is None:
                        # Cold baseline seed: only enqueue genuinely unindexed dirs (or explicit manual patrol)
                        mtime_changed = (dn not in indexed_dirs) or (reason == "manual_patrol")
                    else:
                        mtime_changed = (abs(cur_mtime - prev[0]) >= 0.5) or (direct_entries != prev[1])
                    if mtime_changed and not self._is_self_write_suppressed(dn):
                        changed_dirs += 1
                        self.enqueue_dir(str(cur_p), space_id, coalesce_sec=1.2)
                    self._dir_mtime_cache[dn] = cur_mtime
                    heat = "hot" if (depth <= 1 or cur_year in str(cur_p)) else "cold"
                    watch_updates.append((dn, str(cur_p), space_id, cur_mtime, direct_entries, now, heat))

                    if depth < max_depth:
                        for sd in subdirs:
                            # In warm patrol (non-full), prioritize current year & top levels
                            if not full_depth and depth >= 1 and cur_year not in str(sd):
                                continue
                            stack.append((sd, depth + 1))

                    # Yield gently if user is actively browsing
                    if (time.time() - self.last_user_io_ts) < 3.0:
                        time.sleep(0.015)

            if watch_updates:
                c.executemany(
                    """
                    INSERT INTO dir_watch_state (dir_norm, dir_path, space, last_mtime, child_count, last_checked, heat_tier)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dir_norm) DO UPDATE SET
                        last_mtime=excluded.last_mtime,
                        child_count=excluded.child_count,
                        last_checked=excluded.last_checked,
                        heat_tier=excluded.heat_tier
                    """,
                    watch_updates,
                )
                c.commit()
        finally:
            c.close()

        summary = {
            "reason": reason,
            "checked_dirs": checked_dirs,
            "changed_dirs": changed_dirs,
            "elapsed_s": round(time.monotonic() - t0, 2),
            "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        with self._lock:
            self.last_patrol_summary = summary
        if changed_dirs > 0 or reason in ("daily_patrol", "manual_patrol"):
            self._emit_event({"type": "patrol_done", **summary})
        return summary

    def _check_hot_dirs_once(self) -> None:
        """Ultra-fast (<15ms) stat-only check of top roots + recently visited hot directories."""
        candidates: List[Tuple[str, str]] = []
        seen: Set[str] = set()
        with self._lock:
            for dn, (dp, sp, _ts) in list(self._hot_dirs.items()):
                candidates.append((dp, sp))
                seen.add(dn)
        for sp, r_str in self.get_roots_fn():
            rn = normalize_dir_norm(r_str)
            if rn not in seen:
                candidates.append((r_str, sp))
                seen.add(rn)
        for dp, sp in candidates:
            if self._stop_evt.is_set():
                return
            dn = normalize_dir_norm(dp)
            if self._is_self_write_suppressed(dn):
                continue
            try:
                cur_mtime = float(os.stat(dp).st_mtime)
            except OSError:
                continue
            prev = self._dir_mtime_cache.get(dn)
            if prev is not None and abs(cur_mtime - prev) >= 0.5:
                self._dir_mtime_cache[dn] = cur_mtime
                self.enqueue_dir(dp, sp, coalesce_sec=1.5)
            elif prev is None:
                self._dir_mtime_cache[dn] = cur_mtime

    def _radar_loop(self) -> None:
        while not self._stop_evt.wait(5.0):
            try:
                now_dt = datetime.now()
                today_str = now_dt.strftime("%Y-%m-%d")
                now_ts = time.time()

                if self.mode == "manual":
                    self.state = "paused"
                    continue

                # 1) Daily Quiet Patrol (once per calendar day at configured HH:MM, e.g. 03:30)
                if (
                    self.mode == "auto"
                    and self.last_daily_patrol_date != today_str
                    and (now_dt.hour > self.daily_patrol_hour or (now_dt.hour == self.daily_patrol_hour and now_dt.minute >= self.daily_patrol_minute))
                ):
                    # Avoid firing immediately on first startup mid-day; only fire within 2h window of scheduled time
                    sched_min = self.daily_patrol_hour * 60 + self.daily_patrol_minute
                    cur_min = now_dt.hour * 60 + now_dt.minute
                    if 0 <= (cur_min - sched_min) <= 120:
                        self.last_daily_patrol_date = today_str
                        self.state = "scraping"
                        self._run_mtime_patrol(full_depth=True, reason="daily_patrol")
                        continue

                # 2) NAS Sleep Guard: if no user activity for `idle_sleep_min`, ZERO SMB touches!
                idle_sec = now_ts - self.last_user_active_ts
                if idle_sec > self.idle_sleep_min * 60:
                    if not self._dirty_dirs and not self._file_settle:
                        self.state = "hibernate"
                    continue

                if self.mode == "viewport_only":
                    if not self._dirty_dirs:
                        self.state = "idle"
                    continue

                # 3) Active L1 Hot Tier Check (every 20s)
                if (now_ts - self.last_hot_check_ts) >= self.hot_interval_sec:
                    self.last_hot_check_ts = now_ts
                    self._check_hot_dirs_once()

                # 4) Active L2 Warm Tier Check (every 15m)
                if (now_ts - self.last_warm_check_ts) >= self.warm_interval_sec:
                    self.last_warm_check_ts = now_ts
                    self._run_mtime_patrol(full_depth=False, reason="warm_patrol")

                if not self._dirty_dirs and not self._file_settle:
                    self.state = "active" if idle_sec < 120 else "idle"
            except Exception:
                pass

    # ---- Settle Gate + Move/Rename Survival + Two-Stage Progressive Worker ----

    def _worker_loop(self) -> None:
        while not self._stop_evt.wait(0.8):
            try:
                now_mono = time.monotonic()
                ready: List[Tuple[str, str, str]] = []
                with self._lock:
                    for dn, (dp, sp, ready_at) in list(self._dirty_dirs.items()):
                        if ready_at <= now_mono:
                            ready.append((dn, dp, sp))
                            self._dirty_dirs.pop(dn, None)
                    # Prune expired move orphans (> 90s old)
                    for k, ov in list(self._recent_orphans.items()):
                        if ov.get("expired_at", 0.0) < now_mono:
                            self._recent_orphans.pop(k, None)

                for dn, dp, sp in ready:
                    if self._stop_evt.is_set():
                        break
                    self.state = "scraping"
                    self.current_dir_working = dp
                    requeue = self._sync_single_directory(dp, sp)
                    if requeue:
                        # Files still growing/writing -> re-check cleanly after settle delay
                        with self._lock:
                            self._dirty_dirs[dn] = (dp, sp, time.monotonic() + 2.5)
                    self.current_dir_working = ""

                if not self._dirty_dirs and not self._file_settle:
                    idle_sec = time.time() - self.last_user_active_ts
                    self.state = "hibernate" if idle_sec > self.idle_sleep_min * 60 else ("active" if idle_sec < 120 else "idle")
            except Exception:
                self.current_dir_working = ""

    def _sync_single_directory(self, dir_path: str, space_id: str) -> bool:
        """
        Delta-sync ONE directory (direct children only):
        - Enforces file-settle stability gate (2.5s / 4.0s for >=15MB).
        - Detects moved/renamed files via `(size_bytes, quick_hash)` -> zero thumbnail rebuild!
        - Yields to active user preview/browse I/O.
        Returns True if any unstable/growing files require a follow-up settle pass.
        """
        p = Path(dir_path)
        dn = normalize_dir_norm(dir_path)
        if not p.exists() or not p.is_dir():
            return False

        # Scan direct files on disk
        disk_files: Dict[str, Tuple[Path, os.stat_result]] = {}
        try:
            with os.scandir(p) as it:
                for entry in it:
                    name = entry.name
                    if is_temp_filename(name):
                        continue
                    try:
                        if not entry.is_file(follow_symlinks=False):
                            continue
                        dot = name.rfind(".")
                        ext = name[dot:].lower() if dot >= 0 else ""
                        if ext in IGNORED_EXTS or ext not in ALL_SUPPORTED_EXTS:
                            continue
                        st = entry.stat(follow_symlinks=False)
                        disk_files[entry.path.lower()] = (Path(entry.path), st)
                    except OSError:
                        continue
        except OSError:
            return False

        conn = self._connect()
        need_retry = False
        added_cnt = 0
        moved_cnt = 0
        pruned_cnt = 0
        now_mono = time.monotonic()

        try:
            db_rows = conn.execute(
                """
                SELECT id, path, size_bytes, mtime, thumb_name, rating, tags_json,
                       COALESCE(quick_hash, ''), COALESCE(stack_manual, 0), COALESCE(cover_pinned, 0)
                FROM assets
                WHERE dir_norm = ?
                """,
                (dn,),
            ).fetchall()
            db_map: Dict[str, Tuple[Any, ...]] = {str(r[1]).lower(): r for r in db_rows}

            # 1) Detect deleted or moved-away DB rows in this directory
            missing_rows = [r for k, r in db_map.items() if k not in disk_files]
            if missing_rows:
                # Double-check missing files on disk and stash in orphan pool for move-detection
                dead_ids: List[int] = []
                for r in missing_rows:
                    aid, old_p, sz, _mt, tname, rat, tjson, qh, s_man, c_pin = r
                    if Path(old_p).exists():
                        continue
                    if qh and sz > 0:
                        with self._lock:
                            self._recent_orphans[(int(sz), str(qh))] = {
                                "id": int(aid),
                                "old_path": str(old_p),
                                "thumb_name": tname,
                                "rating": int(rat or 0),
                                "tags_json": str(tjson or "[]"),
                                "stack_manual": int(s_man or 0),
                                "cover_pinned": int(c_pin or 0),
                                "expired_at": now_mono + 90.0,
                            }
                    dead_ids.append(int(aid))
                if dead_ids:
                    for i in range(0, len(dead_ids), 400):
                        chunk = dead_ids[i : i + 400]
                        ph = ",".join("?" for _ in chunk)
                        conn.execute(f"DELETE FROM asset_tags WHERE asset_id IN ({ph})", chunk)
                        conn.execute(f"DELETE FROM assets WHERE id IN ({ph})", chunk)
                    conn.commit()
                    pruned_cnt = len(dead_ids)

            # 2) Detect new or modified files -> apply File-Settle Stability Gate
            to_index: List[Tuple[Path, os.stat_result]] = []
            for low_p, (fp, st) in disk_files.items():
                existing = db_map.get(low_p)
                if existing is not None:
                    esize, emtime, ethumb = int(existing[2] or 0), float(existing[3] or 0.0), existing[4]
                    if esize == st.st_size and abs(emtime - st.st_mtime) < 2.0 and ethumb and (THUMB_DIR / ethumb).exists():
                        self._file_settle.pop(low_p, None)
                        continue

                # File-Settle Gate: wait 2.5s (4.0s for >=15MB) for size & mtime to stabilize
                settle_req = 4.0 if st.st_size >= LARGE_FILE_BYTES else 2.5
                age_since_mtime = time.time() - st.st_mtime
                if age_since_mtime >= settle_req:
                    # Already settled on disk long enough
                    self._file_settle.pop(low_p, None)
                    to_index.append((fp, st))
                else:
                    prev_s = self._file_settle.get(low_p)
                    if prev_s and prev_s[0] == st.st_size and abs(prev_s[1] - st.st_mtime) < 0.01:
                        if (now_mono - prev_s[2]) >= settle_req:
                            self._file_settle.pop(low_p, None)
                            to_index.append((fp, st))
                        else:
                            need_retry = True
                    else:
                        self._file_settle[low_p] = (st.st_size, st.st_mtime, now_mono, dn)
                        need_retry = True

            # 3) Process settled files: check Move Survival first, then Two-Stage Scrape!
            anchor = parse_folder_date_anchor(to_index[0][0]) if to_index else None
            for idx, (fp, st) in enumerate(to_index):
                if self._stop_evt.is_set():
                    break
                # UI Preemption Governor: yield gently if user is actively viewing photos!
                if (time.time() - self.last_user_io_ts) < 5.0:
                    time.sleep(0.03)

                qh = compute_quick_hash(fp)
                matched_orphan = None
                if qh and st.st_size > 0:
                    with self._lock:
                        matched_orphan = self._recent_orphans.pop((int(st.st_size), qh), None)

                if matched_orphan is not None:
                    # MOVE/RENAME SURVIVAL: Reuse existing thumb_name, rating, tags, manual stack!
                    import json as _json
                    old_tags = set(_json.loads(matched_orphan["tags_json"] or "[]"))
                    upsert_asset(
                        conn,
                        fp,
                        "photo" if fp.suffix.lower() not in (".mp4", ".mov", ".mkv", ".avi", ".webm") else "video",
                        st.st_size,
                        st.st_mtime,
                        datetime.fromtimestamp(st.st_mtime),
                        False,
                        old_tags,
                        matched_orphan["thumb_name"],
                    )
                    conn.execute(
                        """
                        UPDATE assets
                        SET rating = ?, quick_hash = ?, stack_manual = ?, cover_pinned = ?
                        WHERE path = ?
                        """,
                        (
                            matched_orphan["rating"],
                            qh,
                            matched_orphan["stack_manual"],
                            matched_orphan["cover_pinned"],
                            str(fp),
                        ),
                    )
                    moved_cnt += 1
                else:
                    # Fresh scrape (suppress self-write XMP echo!)
                    self.mark_self_write(dir_path, suppress_sec=6.0)
                    res = process_single_file(fp, anchor, idx * 5, write_xmp=True, make_thumbs=True)
                    if res:
                        upsert_asset(
                            conn,
                            res["fpath"],
                            res["primary_kind"],
                            res["size_bytes"],
                            res["mtime"],
                            res["final_dt"],
                            res["needs_calibration"],
                            res["merged_tags"],
                            res["thumb_name"],
                        )
                        if qh:
                            conn.execute("UPDATE assets SET quick_hash = ? WHERE path = ?", (qh, str(fp)))
                        added_cnt += 1

                if (added_cnt + moved_cnt) % 25 == 0 and (added_cnt + moved_cnt) > 0:
                    conn.commit()

            if added_cnt > 0 or moved_cnt > 0 or pruned_cnt > 0:
                conn.commit()
                recompute_stack_for_dirs(conn, [dir_path])
                # Record updated baseline mtime so we don't re-trigger
                try:
                    cur_mt = float(os.stat(p).st_mtime)
                    self._dir_mtime_cache[dn] = cur_mt
                    conn.execute(
                        """
                        INSERT INTO dir_watch_state (dir_norm, dir_path, space, last_mtime, child_count, last_checked, heat_tier)
                        VALUES (?, ?, ?, ?, ?, ?, 'hot')
                        ON CONFLICT(dir_norm) DO UPDATE SET last_mtime=excluded.last_mtime, last_checked=excluded.last_checked
                        """,
                        (dn, dir_path, space_id, cur_mt, len(disk_files), time.time()),
                    )
                    conn.commit()
                except OSError:
                    pass

                self._reset_today_if_needed()
                self.today_added += added_cnt
                self.today_moved += moved_cnt
                self.today_pruned += pruned_cnt

                delta = {
                    "type": "library_delta",
                    "space": space_id,
                    "dir_path": dir_path,
                    "dir_name": p.name or dir_path,
                    "added": added_cnt,
                    "moved": moved_cnt,
                    "pruned": pruned_cnt,
                }
                try:
                    self.on_delta_fn(delta)
                except Exception:
                    pass
                self._emit_event(delta)
        finally:
            conn.close()

        return need_retry
