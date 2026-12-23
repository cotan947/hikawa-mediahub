#!/usr/bin/env python3
"""
Persistent Storage Volumes & Ephemeral Camera/Card Import Pipeline for Hikawa MediaHub v1.2.

Strictly enforces v1.2 reviewed guide rules:
- P0-5: `volumes` table owns longest-prefix `space` & `volume_id` assignment (never silently dumps
  extra host-local volumes into `private`!).
- P0-6: Clear separation between long-lived Storage Volumes (indexed in `assets`) and ephemeral
  Import Sources (SD cards / camera USB mass storage -> scanned into `ingest_sessions`/`ingest_items`,
  identified by Windows Volume Serial Number, NEVER deleting source files on card).
- P1-2: Zero bulk NAS hashing — deduplicates via zero-I/O SQL candidate filter (`size_bytes`),
  computing `quick_hash` lazily only on candidates and caching it back to `assets`.
- P1-4: Content-hash deduplication handles repeated camera filenames (`DSC03197.JPG` x8);
  same-name different-content files are auto-renamed and NEVER overwritten.
- P1-5 & P1-6: Copies into user's real directory layout template and scans `PRIVATE\\M4ROOT` for Sony video.
- P1-3: Metadata-first (capture_time + camera_serial / filename stem) + server-side dHash fallback matcher.
"""

from __future__ import annotations

import ctypes
import json
import os
import re
import secrets
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from config_manager import get_libraries, normalize_win_path, save_config
from image_pipeline import compute_dhash64_from_bytes, compute_dhash64_from_file, compute_quick_hash, dhash64_hamming
from stack_manager import recompute_stack_for_dirs

MEDIA_INGEST_EXTS = {
    ".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif",
    ".arw", ".raf", ".nef", ".dng", ".cr3", ".rw2", ".orf", ".pef",
    ".mp4", ".mov", ".m4v", ".avi", ".mkv", ".mts",
}


def ensure_volume_and_ingest_schema(conn: sqlite3.Connection) -> None:
    """Idempotently create volumes, ingest_sessions, and ingest_items tables."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS volumes (
            id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            root_path TEXT NOT NULL UNIQUE,
            root_norm TEXT NOT NULL UNIQUE,
            space TEXT NOT NULL DEFAULT 'shoot',
            kind TEXT NOT NULL DEFAULT 'nas_smb',
            read_only INTEGER NOT NULL DEFAULT 0,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS ingest_sessions (
            session_id TEXT PRIMARY KEY,
            source_label TEXT NOT NULL,
            source_serial TEXT NOT NULL,
            source_root TEXT NOT NULL,
            dest_root TEXT NOT NULL,
            event_name TEXT NOT NULL DEFAULT '',
            device_label TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'scanned',
            summary_json TEXT NOT NULL DEFAULT '{}'
        );

        CREATE TABLE IF NOT EXISTS ingest_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            src_path TEXT NOT NULL,
            rel_path TEXT NOT NULL,
            cam_dir TEXT NOT NULL DEFAULT '',
            is_sony_video INTEGER NOT NULL DEFAULT 0,
            filename TEXT NOT NULL,
            ext TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            mtime REAL NOT NULL,
            capture_time TEXT NOT NULL DEFAULT '',
            quick_hash TEXT NOT NULL DEFAULT '',
            dup_status TEXT NOT NULL DEFAULT 'new',
            existing_asset_id INTEGER NOT NULL DEFAULT 0,
            dest_path TEXT NOT NULL DEFAULT '',
            copied INTEGER NOT NULL DEFAULT 0,
            error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_ingest_items_session ON ingest_items(session_id, copied, dup_status);
        """
    )
    conn.commit()


def _sql_escape(val: str) -> str:
    return val.replace("'", "''")


def sync_volumes_and_space_triggers(
    conn: sqlite3.Connection,
    cfg: Dict[str, Any],
    recompute_existing_rows: bool = False,
) -> List[Dict[str, Any]]:
    """
    Sync `volumes` table from config (`shoot_root`, `private_roots`, `extra_volumes`)
    and regenerate longest-prefix-first SQLite triggers for `space` and `volume_id` (P0-5 fix).
    """
    ensure_volume_and_ingest_schema(conn)
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    desired: List[Dict[str, Any]] = []
    seen_norms = set()

    libs = get_libraries(cfg)
    valid_spaces = {l["id"] for l in libs}
    default_space = libs[0]["id"] if libs else "shoot"
    fallback_space = next((l["id"] for l in libs if l.get("is_private")), default_space)

    def _push(vid: str, label: str, root: str, space: str, kind: str, read_only: int = 0) -> None:
        if not root or not str(root).strip():
            return
        rp = normalize_win_path(str(root))
        rn = rp.lower().rstrip("\\")
        if rn in seen_norms:
            return
        seen_norms.add(rn)
        clean_sp = space if space in valid_spaces else default_space
        desired.append(
            {
                "id": vid,
                "label": label,
                "root_path": rp,
                "root_norm": rn,
                "space": clean_sp,
                "kind": kind,
                "read_only": int(bool(read_only)),
            }
        )

    for lib in libs:
        lid = lib["id"]
        lname = lib["name"]
        for idx, root_p in enumerate(lib.get("roots", [])):
            p_clean = normalize_win_path(str(root_p))
            if not p_clean:
                continue
            if lid == "shoot" and idx == 0:
                vid = "nas_shoot"
                lbl = f"{lname}主库"
            elif lid == "private":
                vid = f"nas_priv_{idx + 1}"
                lbl = f"{lname} · {Path(p_clean).name or p_clean}"
            else:
                vid = f"lib_{lid}_{idx + 1}"
                lbl = f"{lname} · {Path(p_clean).name or p_clean}"
            _push(vid, lbl, p_clean, lid, "nas_smb", 0)

    for ev in cfg.get("extra_volumes", []):
        if isinstance(ev, dict) and ev.get("root_path") and ev.get("enabled", True):
            vid = str(ev.get("id") or f"vol_{secrets.token_hex(4)}")
            _push(
                vid,
                str(ev.get("label") or Path(str(ev["root_path"])).name or vid),
                str(ev["root_path"]),
                str(ev.get("space") or default_space),
                str(ev.get("kind") or "local_disk"),
                int(bool(ev.get("read_only", False))),
            )

    # Upsert desired volumes and remove stale config-managed entries no longer present
    desired_ids = {v["id"] for v in desired}
    for v in desired:
        conn.execute(
            """
            INSERT INTO volumes (id, label, root_path, root_norm, space, kind, read_only, enabled, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
            ON CONFLICT(id) DO UPDATE SET
                label=excluded.label,
                root_path=excluded.root_path,
                root_norm=excluded.root_norm,
                space=excluded.space,
                kind=excluded.kind,
                read_only=excluded.read_only,
                enabled=1
            """,
            (v["id"], v["label"], v["root_path"], v["root_norm"], v["space"], v["kind"], v["read_only"], now_iso),
        )
    if desired_ids:
        ph = ",".join("?" for _ in desired_ids)
        conn.execute(f"DELETE FROM volumes WHERE id NOT IN ({ph})", list(desired_ids))

    # Build longest-prefix-first CASE expressions so nested or extra local volumes NEVER fall into wrong space
    ordered = sorted(desired, key=lambda x: len(x["root_norm"]), reverse=True)

    def _build_case(col_expr: str, field: str, fallback: str) -> str:
        if not ordered:
            return f"'{fallback}'"
        parts = ["CASE"]
        for v in ordered:
            rn_esc = _sql_escape(v["root_norm"])
            val_esc = _sql_escape(v[field])
            # Match exact root or child under root + backslash
            parts.append(
                f"WHEN LOWER(REPLACE({col_expr}, '/', '\\')) = '{rn_esc}' "
                f"OR LOWER(REPLACE({col_expr}, '/', '\\')) LIKE '{rn_esc}\\%' THEN '{val_esc}'"
            )
        parts.append(f"ELSE '{fallback}' END")
        return " ".join(parts)

    space_expr_row = _build_case("path", "space", fallback_space)
    vol_expr_row = _build_case("path", "id", "default")
    space_expr_new = _build_case("NEW.path", "space", fallback_space)
    vol_expr_new = _build_case("NEW.path", "id", "default")

    conn.executescript(
        f"""
        DROP TRIGGER IF EXISTS trg_assets_sync_meta_ins;
        CREATE TRIGGER trg_assets_sync_meta_ins AFTER INSERT ON assets
        BEGIN
            UPDATE assets
            SET space = {space_expr_new},
                volume_id = {vol_expr_new},
                dir_norm = RTRIM(LOWER(REPLACE(NEW.dir_path, '/', '\\')), '\\')
            WHERE id = NEW.id;
        END;

        DROP TRIGGER IF EXISTS trg_assets_sync_meta_upd;
        CREATE TRIGGER trg_assets_sync_meta_upd AFTER UPDATE OF path, dir_path ON assets
        BEGIN
            UPDATE assets
            SET space = {space_expr_new},
                volume_id = {vol_expr_new},
                dir_norm = RTRIM(LOWER(REPLACE(NEW.dir_path, '/', '\\')), '\\')
            WHERE id = NEW.id;
        END;
        """
    )

    if recompute_existing_rows:
        conn.execute(
            f"""
            UPDATE assets
            SET space = {space_expr_row},
                volume_id = {vol_expr_row},
                dir_norm = RTRIM(LOWER(REPLACE(dir_path, '/', '\\')), '\\')
            """
        )

    conn.commit()
    return list_volumes(conn)


def list_volumes(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """List all configured persistent storage volumes with live online status and asset counts."""
    ensure_volume_and_ingest_schema(conn)
    counts = {
        r[0]: int(r[1])
        for r in conn.execute("SELECT volume_id, COUNT(*) FROM assets GROUP BY volume_id").fetchall()
    }
    rows = conn.execute(
        """
        SELECT id, label, root_path, root_norm, space, kind, read_only, enabled, created_at
        FROM volumes
        ORDER BY CASE WHEN id = 'nas_shoot' THEN 0 WHEN kind = 'local_disk' THEN 1 ELSE 2 END, label ASC
        """
    ).fetchall()
    out = []
    for vid, label, rp, rn, sp, kind, ro, en, created in rows:
        try:
            online = Path(rp).exists()
        except Exception:
            online = False
        out.append(
            {
                "id": vid,
                "label": label,
                "root_path": rp,
                "space": sp,
                "kind": kind,
                "read_only": bool(ro),
                "enabled": bool(en),
                "online": online,
                "asset_count": counts.get(vid, 0),
                "created_at": created,
            }
        )
    return out


def add_extra_volume(
    conn: sqlite3.Connection,
    cfg: Dict[str, Any],
    label: str,
    root_path: str,
    space: str = "shoot",
    kind: str = "local_disk",
    read_only: bool = False,
) -> Dict[str, Any]:
    """Register a persistent host-local directory (e.g. D:\\Exports) as a first-class volume."""
    rp = normalize_win_path(root_path)
    p = Path(rp)
    if not p.exists() or not p.is_dir():
        raise ValueError(f"Directory does not exist: {rp}")
    libs = get_libraries(cfg)
    valid_spaces = {l["id"] for l in libs}
    default_space = libs[0]["id"] if libs else "shoot"
    sp = space if space in valid_spaces else default_space
    extras = list(cfg.get("extra_volumes", []))
    rn_low = rp.lower().rstrip("\\")
    for ev in extras:
        if normalize_win_path(str(ev.get("root_path", ""))).lower().rstrip("\\") == rn_low:
            raise ValueError(f"Volume already registered: {rp}")

    vid = f"local_{secrets.token_hex(4)}"
    entry = {
        "id": vid,
        "label": (label or p.name or vid).strip()[:64],
        "root_path": rp,
        "space": sp,
        "kind": kind if kind in ("local_disk", "nas_smb") else "local_disk",
        "read_only": bool(read_only),
        "enabled": True,
    }
    extras.append(entry)
    cfg["extra_volumes"] = extras
    save_config(cfg)
    vols = sync_volumes_and_space_triggers(conn, cfg, recompute_existing_rows=True)
    return {"volume": entry, "volumes": vols}


def remove_extra_volume(conn: sqlite3.Connection, cfg: Dict[str, Any], volume_id: str) -> List[Dict[str, Any]]:
    """Unregister an extra host-local volume without touching any files on disk."""
    if volume_id in ("nas_shoot",) or volume_id.startswith("nas_priv_") or volume_id.startswith("lib_"):
        raise ValueError("Library root volumes are managed via Library Manager")
    extras = [ev for ev in cfg.get("extra_volumes", []) if ev.get("id") != volume_id]
    cfg["extra_volumes"] = extras
    save_config(cfg)
    return sync_volumes_and_space_triggers(conn, cfg, recompute_existing_rows=True)


# ==============================================================================
# EPHEMERAL IMPORT SOURCES (SD CARDS / CAMERA USB MASS STORAGE — P0-6, P1-4/5/6)
# ==============================================================================

def get_volume_serial_and_label(root_path: str) -> Tuple[str, str]:
    """Read Windows Volume Serial Number & Label (stable across drive-letter changes!)."""
    p = Path(root_path)
    anchor = p.anchor or str(p)
    if os.name == "nt" and len(anchor) >= 2 and anchor[1] == ":":
        root_dir = anchor if anchor.endswith("\\") else anchor + "\\"
        vol_name_buf = ctypes.create_unicode_buffer(261)
        fs_name_buf = ctypes.create_unicode_buffer(261)
        serial = ctypes.c_uint32(0)
        max_comp = ctypes.c_uint32(0)
        fs_flags = ctypes.c_uint32(0)
        try:
            ok = ctypes.windll.kernel32.GetVolumeInformationW(
                ctypes.c_wchar_p(root_dir),
                vol_name_buf,
                260,
                ctypes.byref(serial),
                ctypes.byref(max_comp),
                ctypes.byref(fs_flags),
                fs_name_buf,
                260,
            )
            if ok:
                return f"{serial.value:08X}", (vol_name_buf.value or root_dir)
        except Exception:
            pass
    # Non-drive directory fallback: deterministic hash of canonical path
    return f"DIR_{abs(hash(str(p.resolve()).lower())) & 0xFFFFFFFF:08X}", (p.name or str(p))


def detect_import_sources() -> List[Dict[str, Any]]:
    """Detect mounted removable/camera SD cards (DRIVE_REMOVABLE=2) and DCIM roots."""
    sources: List[Dict[str, Any]] = []
    if os.name != "nt":
        return sources
    for letter in "DEFGHIJKLMNOPQRSTUVWXYZ":
        root = f"{letter}:\\"
        try:
            dtype = ctypes.windll.kernel32.GetDriveTypeW(ctypes.c_wchar_p(root))
        except Exception:
            continue
        if dtype != 2:  # DRIVE_REMOVABLE
            continue
        rp = Path(root)
        if not rp.exists():
            continue
        has_dcim = (rp / "DCIM").is_dir()
        has_m4root = (rp / "PRIVATE" / "M4ROOT").is_dir()
        serial, label = get_volume_serial_and_label(root)
        hint = "unknown"
        if has_m4root:
            hint = "sony"
        elif has_dcim:
            try:
                subnames = [d.name.upper() for d in (rp / "DCIM").iterdir() if d.is_dir()]
                if any("FUJI" in n for n in subnames):
                    hint = "fuji"
                elif any("MSDCF" in n or re.match(r"^\d{3}\d{5}$", n) for n in subnames):
                    hint = "sony"
            except Exception:
                pass
        sources.append(
            {
                "root_path": root,
                "label": label or f"SD Card ({letter}:)",
                "volume_serial": serial,
                "has_dcim": has_dcim,
                "has_sony_video": has_m4root,
                "device_hint": hint,
            }
        )
    return sources


def _infer_device_from_source(source_root: Path, cfg: Dict[str, Any], override: str = "") -> str:
    if override and override.strip():
        return re.sub(r'[\\/:*?"<>|]+', "_", override.strip())
    if (source_root / "PRIVATE" / "M4ROOT").is_dir():
        return "sony"
    dcim = source_root / "DCIM"
    if dcim.is_dir():
        try:
            for d in dcim.iterdir():
                if d.is_dir():
                    up = d.name.upper()
                    if "FUJI" in up:
                        return "fuji"
                    if "DJI" in up:
                        return "dji"
                    if "MSDCF" in up or re.match(r"^\d{8}$", up):
                        return "sony"
        except Exception:
            pass
    low = str(source_root).lower()
    for k, v in (cfg.get("ingest_device_map") or {}).items():
        if k.lower() in low:
            return str(v)
    return "camera"


def _iter_ingest_files(source_root: Path, include_sony_video: bool = True) -> List[Tuple[Path, str, str, bool]]:
    """
    Enumerate camera media files from DCIM/ and (optionally) PRIVATE/M4ROOT/.
    If neither exists, scans the chosen source_root directly.
    Returns list of (abs_path, rel_path, cam_dir, is_sony_video).
    """
    results: List[Tuple[Path, str, str, bool]] = []
    dcim = source_root / "DCIM"
    m4root = source_root / "PRIVATE" / "M4ROOT"

    def _walk(base: Path, is_vid: bool) -> None:
        if not base.exists():
            return
        stack = [base]
        while stack:
            cur = stack.pop()
            try:
                with os.scandir(cur) as it:
                    for entry in it:
                        if entry.is_dir(follow_symlinks=False):
                            if not entry.name.startswith("."):
                                stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            p = Path(entry.path)
                            if p.suffix.lower() in MEDIA_INGEST_EXTS:
                                rel = str(p.relative_to(source_root))
                                cam_dir = p.parent.name if p.parent != source_root else "IMPORT"
                                results.append((p, rel, cam_dir, is_vid))
            except OSError:
                continue

    if dcim.is_dir() or m4root.is_dir():
        if dcim.is_dir():
            _walk(dcim, False)
        if include_sony_video and m4root.is_dir():
            _walk(m4root, True)
    else:
        _walk(source_root, False)

    results.sort(key=lambda x: x[1].lower())
    return results


def _ensure_asset_quick_hash(conn: sqlite3.Connection, asset_id: int, path_str: str, size_bytes: int, cached_qh: str) -> str:
    """Lazily compute and cache `quick_hash` for an existing library asset ONLY when matched as a candidate."""
    if cached_qh:
        return cached_qh
    p = Path(path_str)
    if not p.exists():
        return ""
    try:
        qh = compute_quick_hash(p, size_bytes=size_bytes)
        conn.execute("UPDATE assets SET quick_hash = ? WHERE id = ?", (qh, asset_id))
        return qh
    except Exception:
        return ""


def _build_ingest_dest_path(
    cfg: Dict[str, Any],
    dest_root: str,
    event_name: str,
    device_label: str,
    cam_dir: str,
    filename: str,
    capture_time: str,
    is_sony_video: bool,
) -> Path:
    """Build destination path matching user's real NAS layout template (P1-5)."""
    dt_str = capture_time or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    year = dt_str[:4] if len(dt_str) >= 4 and dt_str[:4].isdigit() else datetime.now().strftime("%Y")
    month = dt_str[5:7] if len(dt_str) >= 7 and dt_str[5:7].isdigit() else datetime.now().strftime("%m")
    day = dt_str[8:10] if len(dt_str) >= 10 and dt_str[8:10].isdigit() else datetime.now().strftime("%d")
    ym = f"{year}{month}"
    md = f"{month}{day}"
    safe_event = re.sub(r'[\\/:*?"<>|]+', "_", (event_name or "").strip())
    session_folder = f"{md}-{safe_event}" if safe_event else md
    safe_dev = re.sub(r'[\\/:*?"<>|]+', "_", (device_label or "camera").strip())
    safe_cam_dir = re.sub(r'[\\/:*?"<>|]+', "_", (cam_dir or "IMPORT").strip())

    base_root = normalize_win_path(dest_root or str(cfg.get("shoot_root") or ""))
    if not base_root:
        raise ValueError("No shoot_root or target destination configured for ingest")

    if is_sony_video:
        return Path(base_root) / year / f"{year}_PIC" / ym / session_folder / safe_dev / "PRIVATE" / "M4ROOT" / safe_cam_dir / filename

    tpl = str(cfg.get("ingest_template") or "{shoot_root}\\{year}\\{year}_PIC\\{ym}\\{md}-{event}\\{device}\\DCIM\\{cam_dir}")
    if not safe_event:
        tpl = tpl.replace("{md}-{event}", "{md}")
    rel_dir = tpl.format(
        shoot_root=base_root,
        year=year,
        ym=ym,
        md=md,
        event=safe_event,
        device=safe_dev,
        cam_dir=safe_cam_dir,
    )
    return Path(normalize_win_path(rel_dir)) / filename


def scan_ingest_source(
    conn: sqlite3.Connection,
    source_root: str,
    cfg: Dict[str, Any],
    dest_root: str = "",
    event_name: str = "",
    device_override: str = "",
    include_sony_video: bool = True,
) -> Dict[str, Any]:
    """
    Scan an ephemeral SD card / camera source into `ingest_sessions` + `ingest_items` (NEVER touching `assets`).
    Deduplicates via zero-I/O size pre-filter + lazy BLAKE2b quick_hash on candidates only (P1-2 & P1-4).
    """
    ensure_volume_and_ingest_schema(conn)
    src_p = Path(normalize_win_path(source_root))
    if not src_p.exists() or not src_p.is_dir():
        raise ValueError(f"Import source directory not found: {src_p}")

    serial, vol_label = get_volume_serial_and_label(str(src_p))
    device_label = _infer_device_from_source(src_p, cfg, override=device_override)
    files = _iter_ingest_files(src_p, include_sony_video=include_sony_video)
    target_root = normalize_win_path(dest_root or str(cfg.get("shoot_root") or ""))

    session_id = f"ing_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{secrets.token_hex(3)}"
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Zero-I/O pre-index of all library asset sizes -> candidate rows
    # Fetch only sizes that actually appear in the source card to keep RAM tiny!
    src_entries: List[Tuple[Path, str, str, bool, int, float, str]] = []
    size_set = set()
    for fp, rel, cam_dir, is_vid in files:
        try:
            st = fp.stat()
            ct = datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S")
            src_entries.append((fp, rel, cam_dir, is_vid, int(st.st_size), float(st.st_mtime), ct))
            size_set.add(int(st.st_size))
        except OSError:
            continue

    candidates_by_size: Dict[int, List[Tuple[int, str, str, int, str]]] = {}
    size_list = list(size_set)
    for i in range(0, len(size_list), 400):
        chunk = size_list[i : i + 400]
        ph = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"SELECT id, path, filename, size_bytes, quick_hash FROM assets WHERE size_bytes IN ({ph})",
            chunk,
        ).fetchall()
        for aid, ap, afn, asz, aqh in rows:
            candidates_by_size.setdefault(int(asz), []).append((int(aid), str(ap), str(afn), int(asz), str(aqh or "")))

    # Also check filename collisions (for duplicate camera numbering like DSC03197.JPG)
    fn_set = {fp.name.lower() for fp, *_ in src_entries}
    existing_names_low = set()
    fn_list = list(fn_set)
    for i in range(0, len(fn_list), 400):
        chunk = fn_list[i : i + 400]
        ph = ",".join("?" for _ in chunk)
        for (fn_row,) in conn.execute(f"SELECT lower(filename) FROM assets WHERE lower(filename) IN ({ph})", chunk).fetchall():
            existing_names_low.add(fn_row)

    counts = {"total": 0, "new": 0, "exact_in_library": 0, "name_collision_diff_content": 0, "total_bytes_new": 0}
    item_rows: List[Tuple[Any, ...]] = []
    preview_items: List[Dict[str, Any]] = []

    for fp, rel, cam_dir, is_vid, sz, mt, ct in src_entries:
        counts["total"] += 1
        cands = candidates_by_size.get(sz, [])
        src_qh = ""
        dup_status = "new"
        matched_id = 0

        if cands:
            try:
                src_qh = compute_quick_hash(fp, size_bytes=sz)
            except Exception:
                src_qh = ""
            if src_qh:
                for aid, ap, afn, asz, aqh in cands:
                    cand_qh = _ensure_asset_quick_hash(conn, aid, ap, asz, aqh)
                    if cand_qh and cand_qh == src_qh:
                        dup_status = "exact_in_library"
                        matched_id = aid
                        break

        if dup_status != "exact_in_library":
            if fp.name.lower() in existing_names_low:
                dup_status = "name_collision_diff_content"
            counts["total_bytes_new"] += sz

        counts[dup_status] += 1
        dest_p = ""
        if target_root:
            try:
                dest_p = str(
                    _build_ingest_dest_path(
                        cfg, target_root, event_name, device_label, cam_dir, fp.name, ct, is_vid
                    )
                )
            except Exception:
                dest_p = ""

        item_rows.append(
            (
                session_id,
                str(fp),
                rel,
                cam_dir,
                1 if is_vid else 0,
                fp.name,
                fp.suffix.lower(),
                sz,
                mt,
                ct,
                src_qh,
                dup_status,
                matched_id,
                dest_p,
                0,
                "",
            )
        )
        if len(preview_items) < 200:
            preview_items.append(
                {
                    "filename": fp.name,
                    "rel_path": rel,
                    "size_mb": round(sz / 1048576.0, 2),
                    "capture_time": ct,
                    "is_sony_video": is_vid,
                    "dup_status": dup_status,
                    "existing_asset_id": matched_id,
                    "dest_path": dest_p,
                }
            )

    summary = {
        **counts,
        "total_mb_new": round(counts["total_bytes_new"] / 1048576.0, 2),
        "device_label": device_label,
        "volume_serial": serial,
        "source_label": vol_label,
    }
    conn.execute(
        """
        INSERT INTO ingest_sessions
            (session_id, source_label, source_serial, source_root, dest_root, event_name, device_label, created_at, status, summary_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'scanned', ?)
        """,
        (session_id, vol_label, serial, str(src_p), target_root, event_name, device_label, now_iso, json.dumps(summary, ensure_ascii=False)),
    )
    conn.executemany(
        """
        INSERT INTO ingest_items
            (session_id, src_path, rel_path, cam_dir, is_sony_video, filename, ext, size_bytes, mtime, capture_time,
             quick_hash, dup_status, existing_asset_id, dest_path, copied, error)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        item_rows,
    )
    conn.commit()
    return {
        "session_id": session_id,
        "source_root": str(src_p),
        "dest_root": target_root,
        "summary": summary,
        "items_preview": preview_items,
    }


def _unique_non_overwrite_dest(dest: Path) -> Path:
    """Never overwrite an existing file with different content (P1-4)."""
    if not dest.exists():
        return dest
    stem = dest.stem
    suf = dest.suffix
    parent = dest.parent
    for n in range(1, 9999):
        cand = parent / f"{stem}_dup{n}{suf}"
        if not cand.exists():
            return cand
    return parent / f"{stem}_{secrets.token_hex(3)}{suf}"


def execute_ingest_session(
    conn: sqlite3.Connection,
    session_id: str,
    index_single_fn: Optional[Callable[[Path], Optional[int]]] = None,
) -> Dict[str, Any]:
    """
    Execute or resume an ingest session:
    - Copies only `new` and `name_collision_diff_content` items that have `copied = 0`.
    - Verifies copied size & quick_hash, indexes immediately, updates RAW+JPG stacks.
    - NEVER modifies or deletes any file on the camera card!
    """
    sess = conn.execute(
        "SELECT session_id, source_root, dest_root, status FROM ingest_sessions WHERE session_id = ?",
        (session_id,),
    ).fetchone()
    if not sess:
        raise ValueError(f"Ingest session not found: {session_id}")

    pending = conn.execute(
        """
        SELECT id, src_path, filename, size_bytes, quick_hash, dup_status, dest_path
        FROM ingest_items
        WHERE session_id = ? AND copied = 0 AND dup_status != 'exact_in_library'
        ORDER BY id ASC
        """,
        (session_id,),
    ).fetchall()

    copied_ok = 0
    skipped_existing = 0
    errors: List[Dict[str, str]] = []
    touched_dirs = set()

    for item_id, src_str, fn, sz, qh, dstat, dest_str in pending:
        src_p = Path(src_str)
        if not src_p.exists():
            err = "Source file disappeared (card disconnected?)"
            conn.execute("UPDATE ingest_items SET error = ? WHERE id = ?", (err, item_id))
            errors.append({"filename": fn, "error": err})
            continue
        if not dest_str:
            err = "Destination path empty"
            conn.execute("UPDATE ingest_items SET error = ? WHERE id = ?", (err, item_id))
            errors.append({"filename": fn, "error": err})
            continue

        dest_p = Path(dest_str)
        try:
            dest_p.parent.mkdir(parents=True, exist_ok=True)
            src_hash = qh or compute_quick_hash(src_p, size_bytes=sz)

            # Resume safety: if destination already exists with IDENTICAL quick_hash, mark copied without re-copying!
            if dest_p.exists():
                if dest_p.stat().st_size == sz and compute_quick_hash(dest_p, size_bytes=sz) == src_hash:
                    conn.execute("UPDATE ingest_items SET copied = 1, quick_hash = ?, error = '' WHERE id = ?", (src_hash, item_id))
                    skipped_existing += 1
                    continue
                dest_p = _unique_non_overwrite_dest(dest_p)

            tmp_p = dest_p.parent / f".mh_ing_{secrets.token_hex(4)}_{dest_p.name}"
            shutil.copy2(str(src_p), str(tmp_p))
            if tmp_p.stat().st_size != sz or compute_quick_hash(tmp_p, size_bytes=sz) != src_hash:
                tmp_p.unlink(missing_ok=True)
                raise IOError("Post-copy quick_hash integrity mismatch")
            os.replace(tmp_p, dest_p)

            if index_single_fn is not None:
                aid = index_single_fn(dest_p)
                if aid:
                    conn.execute("UPDATE assets SET quick_hash = ? WHERE id = ?", (src_hash, aid))
            touched_dirs.add(str(dest_p.parent))
            conn.execute(
                "UPDATE ingest_items SET copied = 1, quick_hash = ?, dest_path = ?, error = '' WHERE id = ?",
                (src_hash, str(dest_p), item_id),
            )
            conn.commit()
            copied_ok += 1
        except Exception as exc:
            err = str(exc)
            conn.execute("UPDATE ingest_items SET error = ? WHERE id = ?", (err, item_id))
            conn.commit()
            errors.append({"filename": fn, "error": err})

    if touched_dirs:
        recompute_stack_for_dirs(conn, touched_dirs)

    final_status = "completed" if not errors else "partial_error"
    conn.execute("UPDATE ingest_sessions SET status = ? WHERE session_id = ?", (final_status, session_id))
    conn.commit()
    return {
        "session_id": session_id,
        "status": final_status,
        "copied_count": copied_ok,
        "resumed_skipped": skipped_existing,
        "errors": errors[:50],
        "touched_dirs": sorted(touched_dirs),
    }


# ==============================================================================
# METADATA-FIRST + SERVER-DHASH MATCHER FOR CLIENT-LOCAL COMPARE (P1-3)
# ==============================================================================

def match_client_local_to_library(
    conn: sqlite3.Connection,
    filename: str = "",
    size_bytes: int = 0,
    capture_time: str = "",
    orig_filename: str = "",
    sample_jpeg_bytes: Optional[bytes] = None,
    space: str = "shoot",
    limit: int = 5,
) -> List[Dict[str, Any]]:
    """
    Find matching original asset(s) in NAS library for a client-local file (e.g. edited JPG on Mac/Phone).
    Strictly follows P1-3:
      1) Exact size + capture_time
      2) Stem / original-filename + capture_time (or stem match preferring RAW originals)
      3) Server-side uniform dHash64 fallback on candidate images
    """
    matches: List[Dict[str, Any]] = []
    seen_ids = set()

    def _add_rows(rows: List[Tuple[Any, ...]], reason: str, score: float) -> None:
        for r in rows:
            aid = int(r[0])
            if aid in seen_ids:
                continue
            seen_ids.add(aid)
            matches.append(
                {
                    "id": aid,
                    "path": r[1],
                    "filename": r[2],
                    "ext": r[3],
                    "size_bytes": r[4],
                    "capture_time": r[5],
                    "thumb_name": r[6],
                    "match_reason": reason,
                    "confidence": score,
                }
            )

    # 1. Exact size + capture_time
    if size_bytes > 0 and capture_time:
        rows = conn.execute(
            """
            SELECT id, path, filename, ext, size_bytes, capture_time, thumb_name
            FROM assets
            WHERE space = ? AND size_bytes = ? AND substr(capture_time, 1, 16) = substr(?, 1, 16)
            LIMIT ?
            """,
            (space, size_bytes, capture_time, limit),
        ).fetchall()
        _add_rows(rows, "exact_size_and_time", 0.99)

    # 2. Stem match (preferring RAW / same capture date — catches Lightroom-exported DSC09937-Edit.jpg -> DSC09937.ARW!)
    raw_name = orig_filename or filename
    if raw_name and len(matches) < limit:
        base_stem = Path(raw_name).stem.lower()
        # Strip common export suffixes like -Edit, _edited, -1, _web
        clean_stem = re.sub(r"([-_](edit|edited|export|web|final|retouch|copy|\d+))$", "", base_stem, flags=re.I)
        stems_to_try = [clean_stem] if clean_stem and clean_stem != base_stem else [base_stem]
        for st in stems_to_try:
            if len(st) < 4:
                continue
            params: List[Any] = [space, f"{st}%"]
            sql = """
                SELECT id, path, filename, ext, size_bytes, capture_time, thumb_name
                FROM assets
                WHERE space = ? AND lower(filename) LIKE ?
            """
            if capture_time and len(capture_time) >= 10:
                sql += " AND substr(capture_time, 1, 10) = ?"
                params.append(capture_time[:10])
            sql += " ORDER BY CASE WHEN lower(ext) IN ('.arw','.raf','.nef','.dng') THEN 0 ELSE 1 END, capture_time DESC LIMIT ?"
            params.append(limit)
            rows = conn.execute(sql, params).fetchall()
            _add_rows(rows, "filename_stem_and_date" if capture_time else "filename_stem", 0.88 if capture_time else 0.75)

    # 3. Uniform server-side dHash fallback (computed only when JPEG bytes provided and < limit matches)
    if sample_jpeg_bytes and len(matches) < limit:
        try:
            target_dh = compute_dhash64_from_bytes(sample_jpeg_bytes)
            date_prefix = capture_time[:10] if (capture_time and len(capture_time) >= 10) else ""
            if date_prefix:
                rows = conn.execute(
                    """
                    SELECT id, path, filename, ext, size_bytes, capture_time, thumb_name, dhash64
                    FROM assets
                    WHERE space = ? AND dhash64 != 0 AND substr(capture_time, 1, 10) = ?
                    LIMIT 500
                    """,
                    (space, date_prefix),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, path, filename, ext, size_bytes, capture_time, thumb_name, dhash64
                    FROM assets
                    WHERE space = ? AND dhash64 != 0
                    ORDER BY capture_time DESC
                    LIMIT 500
                    """,
                    (space,),
                ).fetchall()
            scored = []
            for r in rows:
                dist = dhash64_hamming(target_dh, int(r[7]))
                if dist <= 8:
                    scored.append((dist, r[:7]))
            scored.sort(key=lambda x: x[0])
            for dist, r7 in scored[:limit]:
                _add_rows([r7], f"server_dhash_dist_{dist}", round(max(0.5, 1.0 - dist / 16.0), 2))
        except Exception:
            pass

    return matches[:limit]
