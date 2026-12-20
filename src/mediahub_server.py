#!/usr/bin/env python3
"""
Hikawa MediaHub v2.0 - High-Performance Multi-Dimensional NAS Media & Tag Manager.
Features:
  - 10,000x Performance Engine: Indexed space/dir_norm columns, composite B-tree covering
    indexes, 512MB SQLite mmap, pre-warmed in-memory tag/folder/info caches, LRU count cache,
    tag-first INNER JOIN query planner, GZip compression, immutable thumbnail caching.
  - High-Res Fast Preview endpoint (/preview/{id}) for instant 4G/5G fullscreen swiping.
  - Apple Photos / Immich-grade Fullscreen Swipeable Lightbox with live drag-follow,
    double-tap zoom, keyboard navigation, adjacent preloading, and slide-up XMP tag drawer.
  - Studio-grade UI with 4 curated color palettes (Obsidian Studio, Nordic Slate, Warm Gallery,
    Emerald Darkroom) and Auto (system) / Dark / Light mode switching.
  - First-class Mobile & Desktop Bookmarks quick-strip, multi-folder scoping, collapsible
    Year -> Month Time tree, and Windows Explorer-style global sorting & view modes.
"""

from __future__ import annotations

import hashlib
import io
import json
import mimetypes
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import qrcode
import uvicorn
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, Query, Request, Response, UploadFile
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from PIL import Image, ImageOps
from pydantic import BaseModel

from config_manager import (
    CONFIG_PATH,
    detect_lan_ip,
    get_configured_roots,
    load_config,
    normalize_win_path,
    save_config,
)
from fs_manager import (
    create_folder as fs_create_folder,
    create_text_file as fs_create_text_file,
    delete_entries as fs_delete_entries,
    find_owning_root as fs_find_owning_root,
    invalidate_disk_subdir_cache,
    list_disk_subdirs,
    rename_entry as fs_rename_entry,
    restore_trash_entry as fs_restore_trash_entry,
    save_uploaded_stream as fs_save_uploaded_stream,
    stat_entry as fs_stat_entry,
    transfer_entries as fs_transfer_entries,
)
from media_tag_engine import (
    DB_PATH,
    EXIFTOOL_BIN,
    RAW_EXTS,
    THUMB_DIR,
    generate_thumbnail,
    init_db,
    read_existing_xmp_tags,
    scan_directory,
    write_xmp_sidecar,
)
from perf_engine import (
    ASSET_META_CACHE,
    FOLDER_TREE,
    LRUCache,
    POOL,
    PREVIEW_LOCK_POOL,
    RESPONSE_CACHE,
    build_fts_match_query,
    bump_cache_epoch,
    ensure_v11_db_optimizations,
    get_cache_epoch,
    is_fts_ready,
    make_cached_json_response,
)
from smb_manager import (
    detect_mapped_smb_drives,
    mount_smb_share,
    scan_lan_smb_hosts,
)

app = FastAPI(title="Hikawa MediaHub", version="1.1.0")
app.add_middleware(GZipMiddleware, minimum_size=500)

APP_CFG = load_config()
SHOOT_PREFIX = normalize_win_path(APP_CFG.get("shoot_root", "")) if APP_CFG.get("shoot_root") else ""
SHOOT_PREFIX_LOWER = SHOOT_PREFIX.lower()
DEFAULT_SHOOT_FOLDER = normalize_win_path(APP_CFG.get("default_shoot_folder", "")) if APP_CFG.get("default_shoot_folder") else SHOOT_PREFIX
P2P_VIRTUAL_IP = str(APP_CFG.get("p2p_virtual_ip", "")).strip()
SERVER_PORT = int(APP_CFG.get("port", 8765))


def _sql_escape_literal(val: str) -> str:
    return val.replace("'", "''")


def reload_runtime_config(recompute_db_spaces: bool = False) -> Dict[str, Any]:
    global APP_CFG, SHOOT_PREFIX, SHOOT_PREFIX_LOWER, DEFAULT_SHOOT_FOLDER, P2P_VIRTUAL_IP, SERVER_PORT
    APP_CFG = load_config()
    SHOOT_PREFIX = normalize_win_path(APP_CFG.get("shoot_root", "")) if APP_CFG.get("shoot_root") else ""
    SHOOT_PREFIX_LOWER = SHOOT_PREFIX.lower()
    DEFAULT_SHOOT_FOLDER = normalize_win_path(APP_CFG.get("default_shoot_folder", "")) if APP_CFG.get("default_shoot_folder") else SHOOT_PREFIX
    P2P_VIRTUAL_IP = str(APP_CFG.get("p2p_virtual_ip", "")).strip()
    SERVER_PORT = int(APP_CFG.get("port", 8765))
    if recompute_db_spaces:
        sync_space_triggers_and_rows()
    invalidate_caches(spaces_only=False)
    return APP_CFG
BOOKMARKS_FILE = DB_PATH.parent / "bookmarks.json"
PREVIEW_DIR = DB_PATH.parent / "previews"
PREVIEW_DIR.mkdir(parents=True, exist_ok=True)

init_db().close()


def get_conn() -> sqlite3.Connection:
    """Return persistent thread-local pooled SQLite connection (hot 128MB page cache)."""
    return POOL.get_conn(DB_PATH)


def sync_space_triggers_and_rows(existing_conn: Optional[sqlite3.Connection] = None) -> None:
    """Dynamically synchronize SQLite space classification and triggers from configured shoot_root."""
    conn = existing_conn or get_conn()
    if SHOOT_PREFIX_LOWER:
        like_pat = _sql_escape_literal(SHOOT_PREFIX_LOWER) + "%"
        case_expr = f"CASE WHEN LOWER(REPLACE(path, '/', '\\')) LIKE '{like_pat}' THEN 'shoot' ELSE 'private' END"
        new_case_expr = f"CASE WHEN LOWER(REPLACE(NEW.path, '/', '\\')) LIKE '{like_pat}' THEN 'shoot' ELSE 'private' END"
    else:
        case_expr = "'shoot'"
        new_case_expr = "'shoot'"

    conn.execute(
        f"""
        UPDATE assets
        SET space = {case_expr},
            dir_norm = RTRIM(LOWER(REPLACE(dir_path, '/', '\\')), '\\')
        """
    )
    conn.executescript(
        f"""
        DROP TRIGGER IF EXISTS trg_assets_sync_meta_ins;
        CREATE TRIGGER trg_assets_sync_meta_ins AFTER INSERT ON assets
        BEGIN
            UPDATE assets
            SET space = {new_case_expr},
                dir_norm = RTRIM(LOWER(REPLACE(NEW.dir_path, '/', '\\')), '\\')
            WHERE id = NEW.id;
        END;

        DROP TRIGGER IF EXISTS trg_assets_sync_meta_upd;
        CREATE TRIGGER trg_assets_sync_meta_upd AFTER UPDATE OF path, dir_path ON assets
        BEGIN
            UPDATE assets
            SET space = {new_case_expr},
                dir_norm = RTRIM(LOWER(REPLACE(NEW.dir_path, '/', '\\')), '\\')
            WHERE id = NEW.id;
        END;
        """
    )
    if existing_conn is None:
        conn.commit()


def ensure_db_optimizations() -> None:
    """Ensure space/dir_norm columns, triggers, covering indexes, and FTS5 trigram index exist."""
    conn = get_conn()
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    cols = {r[1] for r in conn.execute("PRAGMA table_info(assets)").fetchall()}
    changed = False
    if "space" not in cols:
        conn.execute("ALTER TABLE assets ADD COLUMN space TEXT NOT NULL DEFAULT 'private'")
        changed = True
    if "dir_norm" not in cols:
        conn.execute("ALTER TABLE assets ADD COLUMN dir_norm TEXT NOT NULL DEFAULT ''")
        changed = True
    if changed:
        sync_space_triggers_and_rows(conn)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_time ON assets(space, capture_time DESC, filename ASC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_size ON assets(space, size_bytes DESC, filename ASC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_rating ON assets(space, rating DESC, capture_time DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_dir ON assets(space, dir_norm, capture_time DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_asset_tags_tag_asset ON asset_tags(tag, asset_id)")
    conn.commit()
    ensure_v11_db_optimizations(DB_PATH, sync_fts=False)


_CACHE_LOCK = threading.Lock()
_INFO_CACHE: Optional[Dict[str, int]] = None
_TAG_CACHE = LRUCache(maxsize=256)
_TAG_COUNT_MAP: Dict[str, Dict[str, int]] = {}
_COUNT_CACHE = LRUCache(maxsize=512)


def invalidate_caches(
    spaces_only: bool = False,
    *,
    clear_asset_meta: bool = False,
    clear_disk_subdirs: bool = False,
    space: Optional[str] = None,
) -> None:
    global _INFO_CACHE
    with _CACHE_LOCK:
        _INFO_CACHE = None
        if not spaces_only:
            FOLDER_TREE.invalidate_space(space)
        _TAG_CACHE.clear()
        _TAG_COUNT_MAP.clear()
        _COUNT_CACHE.clear()
        if clear_asset_meta:
            ASSET_META_CACHE.clear()
    if clear_disk_subdirs:
        invalidate_disk_subdir_cache()
    bump_cache_epoch()


def _normalize_folder(folder: str) -> str:
    return folder.strip().replace("/", "\\").rstrip("\\").lower()


def is_shoot_path(path_str: str) -> bool:
    if not SHOOT_PREFIX_LOWER:
        return True
    return path_str.replace("/", "\\").lower().startswith(SHOOT_PREFIX_LOWER)


def folder_sql_clause(folders: List[str]) -> Tuple[Optional[str], List[Any]]:
    """Prefix range scan on indexed dir_norm (uses B-tree index instead of LIKE scan)."""
    cleaned = [_normalize_folder(f) for f in folders if f.strip()]
    if not cleaned:
        return None, []
    or_parts: List[str] = []
    params: List[Any] = []
    for f in cleaned:
        prefix_lo = f + "\\"
        prefix_hi = f + "]"  # ASCII ']' (93) is immediately after '\\' (92)
        or_parts.append("(a.dir_norm = ? OR (a.dir_norm >= ? AND a.dir_norm < ?))")
        params.extend([f, prefix_lo, prefix_hi])
    return "(" + " OR ".join(or_parts) + ")", params


def _compute_info_counts() -> Dict[str, int]:
    global _INFO_CACHE
    if _INFO_CACHE is not None:
        return _INFO_CACHE
    conn = get_conn()
    rows = conn.execute("SELECT space, COUNT(*) AS cnt FROM assets GROUP BY space").fetchall()
    counts = {"shoot": 0, "private": 0}
    for r in rows:
        if r[0] in counts:
            counts[r[0]] = int(r[1])
    with _CACHE_LOCK:
        _INFO_CACHE = counts
    return counts


def _compute_folders_for_space(space: str) -> List[Dict[str, Any]]:
    conn = get_conn()
    return FOLDER_TREE.get_flat_folders(conn, space, SHOOT_PREFIX, is_shoot_path)


def _compute_tags(space: str, folders: List[str]) -> Dict[str, Any]:
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    cache_key = (space, norm_folders)
    cached = _TAG_CACHE.get(cache_key)
    if cached is not None:
        return cached

    clauses = ["a.space = ?"]
    params: List[Any] = [space]
    f_clause, f_params = folder_sql_clause(list(norm_folders))
    if f_clause:
        clauses.append(f_clause)
        params.extend(f_params)

    conn = get_conn()
    rows = conn.execute(
        f"""
        SELECT t.tag, COUNT(*) AS cnt
        FROM asset_tags t
        JOIN assets a ON a.id = t.asset_id
        WHERE {' AND '.join(clauses)}
        GROUP BY t.tag
        ORDER BY t.tag ASC
        """,
        params,
    ).fetchall()

    grouped: Dict[str, List[Dict[str, Any]]] = {}
    flat_counts: Dict[str, int] = {}
    for r in rows:
        t = r[0]
        cnt = int(r[1])
        flat_counts[t] = cnt
        ns = t.split("/")[0]
        grouped.setdefault(ns, []).append({"tag": t, "count": cnt})

    payload = {"space": space, "namespaces": grouped}
    _TAG_CACHE.set(cache_key, payload)
    if not norm_folders:
        with _CACHE_LOCK:
            _TAG_COUNT_MAP[space] = flat_counts
    return payload


def _warmup_caches() -> None:
    """Pre-warm base caches in background thread so first user click is < 1ms."""
    try:
        _compute_info_counts()
        _compute_folders_for_space("shoot")
        _compute_folders_for_space("private")
        if DEFAULT_SHOOT_FOLDER:
            _compute_tags("shoot", [DEFAULT_SHOOT_FOLDER])
        _compute_tags("shoot", [])
        _compute_tags("private", [])
    except Exception:
        pass


ensure_db_optimizations()
threading.Thread(target=_warmup_caches, daemon=True).start()


def _load_bookmarks_file() -> List[Dict[str, Any]]:
    if not BOOKMARKS_FILE.exists():
        return []
    try:
        return json.loads(BOOKMARKS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return []


def _save_bookmarks_file(items: List[Dict[str, Any]]) -> None:
    BOOKMARKS_FILE.parent.mkdir(parents=True, exist_ok=True)
    BOOKMARKS_FILE.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")


def get_lan_ip() -> str:
    return detect_lan_ip()


ORDER_BY_MAP: Dict[str, str] = {
    "time_desc": "a.capture_time DESC, a.id DESC",
    "time_asc": "a.capture_time ASC, a.id ASC",
    "size_desc": "a.size_bytes DESC, a.id DESC",
    "size_asc": "a.size_bytes ASC, a.id ASC",
    "name_asc": "a.filename COLLATE NOCASE ASC, a.capture_time DESC, a.id ASC",
    "name_desc": "a.filename COLLATE NOCASE DESC, a.capture_time DESC, a.id DESC",
    "rating_desc": "a.rating DESC, a.capture_time DESC, a.id DESC",
}


class CreateFolderRequest(BaseModel):
    parent_dir: str
    name: str
    space: str = "shoot"


class CreateFileRequest(BaseModel):
    parent_dir: str
    filename: str
    content: str = ""
    overwrite: bool = False
    space: str = "shoot"


class RenameEntryRequest(BaseModel):
    target_type: str  # "file" | "folder"
    new_name: str
    asset_id: Optional[int] = None
    folder_path: str = ""
    space: str = "shoot"


class TransferEntriesRequest(BaseModel):
    mode: str  # "move" | "copy"
    dest_dir: str
    asset_ids: List[int] = []
    folder_paths: List[str] = []
    conflict: str = "rename"  # "rename" | "overwrite" | "skip"
    space: str = "shoot"


class DeleteEntriesRequest(BaseModel):
    asset_ids: List[int] = []
    folder_paths: List[str] = []
    permanent: bool = False
    space: str = "shoot"


class RestoreTrashRequest(BaseModel):
    trash_id: str
    space: str = "shoot"


class RefreshDirRequest(BaseModel):
    dir_path: str = ""
    space: str = "shoot"


class TagUpdateRequest(BaseModel):
    asset_ids: List[int]
    add_tags: List[str] = []
    remove_tags: List[str] = []
    rating: Optional[int] = None


class BookmarkCreateRequest(BaseModel):
    space: str = "shoot"
    name: str
    folders: List[str]


class ScanRequest(BaseModel):
    root_path: str
    max_files: int = 0


class OrganizeRequest(BaseModel):
    asset_ids: List[int] = []
    space: str = "shoot"
    folders: List[str] = []
    include: List[str] = []
    exclude: List[str] = []
    q: str = ""
    min_rating: int = 0
    target_subfolder: str = "选片"
    mode: str = "move"
    classify_by_type: bool = True
    dry_run: bool = False


class ZipDownloadRequest(BaseModel):
    asset_ids: List[int] = []
    space: str = "shoot"
    folders: List[str] = []
    include: List[str] = []
    exclude: List[str] = []
    q: str = ""
    min_rating: int = 0
    layout: str = "by_type"
    quality: str = "original"
    zip_name: str = "HikawaMediaHub_Export.zip"
    max_files: int = 500


VIDEO_EXTS_SET = {".mp4", ".mov", ".mkv", ".avi", ".mts", ".m2ts", ".insv", ".lrv", ".m4v", ".webm", ".3gp"}
JPG_DISPLAY_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".heic", ".heif", ".tif", ".tiff"}
BROWSER_NATIVE_IMG_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp"}


def _classify_bucket(ext: str, primary_kind: str) -> str:
    el = ext.lower()
    if el in RAW_EXTS:
        return "RAW"
    if el in VIDEO_EXTS_SET or primary_kind == "video":
        return "VIDEO"
    if el in JPG_DISPLAY_EXTS or primary_kind == "photo":
        return "JPG"
    return "OTHER"


def _query_matching_assets(
    conn: sqlite3.Connection,
    asset_ids: List[int],
    space: str,
    folders: List[str],
    include: List[str],
    exclude: List[str],
    q: str,
    min_rating: int,
    limit: int = 2000,
) -> List[sqlite3.Row]:
    if asset_ids:
        placeholders = ",".join("?" for _ in asset_ids)
        return conn.execute(
            f"SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, rating, thumb_name FROM assets WHERE id IN ({placeholders})",
            asset_ids,
        ).fetchall()

    clean_space = "private" if space == "private" else "shoot"
    join_sql = ""
    where_clauses: List[str] = ["a.space = ?"]
    params: List[Any] = [clean_space]

    clean_inc = [t for t in include if t.strip()]
    if clean_inc:
        tag_counts = _TAG_COUNT_MAP.get(clean_space, {})
        clean_inc.sort(key=lambda t: tag_counts.get(t, 10**9))
        join_sql = "INNER JOIN asset_tags t0 ON t0.asset_id = a.id AND t0.tag = ?"
        params = [clean_inc[0]] + params
        for inc in clean_inc[1:]:
            where_clauses.append("EXISTS (SELECT 1 FROM asset_tags tx WHERE tx.asset_id = a.id AND tx.tag = ?)")
            params.append(inc)

    f_clause, f_params = folder_sql_clause(folders)
    if f_clause:
        where_clauses.append(f_clause)
        params.extend(f_params)

    for exc in exclude:
        if exc.strip():
            where_clauses.append("NOT EXISTS (SELECT 1 FROM asset_tags te WHERE te.asset_id = a.id AND te.tag = ?)")
            params.append(exc)

    if q.strip():
        fts_q = build_fts_match_query(q) if is_fts_ready() else None
        if fts_q:
            where_clauses.append("a.id IN (SELECT rowid FROM assets_fts WHERE assets_fts MATCH ?)")
            params.append(fts_q)
        else:
            like_q = f"%{q.strip()}%"
            where_clauses.append("(a.filename LIKE ? OR a.dir_path LIKE ? OR a.tags_json LIKE ?)")
            params.extend([like_q, like_q, like_q])

    if min_rating > 0:
        where_clauses.append("a.rating >= ?")
        params.append(min_rating)

    return conn.execute(
        f"""
        SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes, a.rating, a.thumb_name
        FROM assets a
        {join_sql}
        WHERE {' AND '.join(where_clauses)}
        ORDER BY a.capture_time DESC, a.filename ASC
        LIMIT ?
        """,
        params + [limit],
    ).fetchall()


@app.get("/api/info")
def api_info() -> Dict[str, Any]:
    ip = get_lan_ip()
    counts = _compute_info_counts()
    return {
        "version": "1.1.0",
        "lan_ip": ip,
        "url": f"http://{ip}:{SERVER_PORT}",
        "p2p_ip": P2P_VIRTUAL_IP,
        "p2p_url": f"http://{P2P_VIRTUAL_IP}:{SERVER_PORT}" if P2P_VIRTUAL_IP else "",
        "shoot_prefix": SHOOT_PREFIX,
        "default_shoot_folder": DEFAULT_SHOOT_FOLDER,
        "private_roots": APP_CFG.get("private_roots", []),
        "configured": bool(SHOOT_PREFIX or APP_CFG.get("private_roots")),
        "shoot_assets": counts["shoot"],
        "private_assets": counts["private"],
        "db_path": str(DB_PATH),
        "fts_ready": is_fts_ready(),
    }


@app.get("/api/qr")
def api_qr(mode: str = Query(default="lan")) -> Response:
    if mode == "p2p":
        url = f"http://{P2P_VIRTUAL_IP}:{SERVER_PORT}" if P2P_VIRTUAL_IP else f"http://{get_lan_ip()}:{SERVER_PORT}"
    else:
        url = f"http://{get_lan_ip()}:{SERVER_PORT}"
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return Response(content=buf.getvalue(), media_type="image/png", headers={"Cache-Control": "public, max-age=3600"})




class SmbMountRequest(BaseModel):
    unc_path: str
    username: str = ""
    password: str = ""
    drive_letter: str = ""
    persistent: bool = True
    assign_as: str = ""  # "shoot" | "private" | ""


class StorageConfigRequest(BaseModel):
    shoot_root: str = ""
    default_shoot_folder: str = ""
    private_roots: List[str] = []
    p2p_virtual_ip: str = ""
    trigger_scan: bool = False


def _require_localhost(request: Request) -> None:
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Storage & SMB configuration is restricted to localhost only")


@app.get("/api/smb/status")
def api_smb_status() -> Dict[str, Any]:
    return {
        "config": APP_CFG,
        "config_path": str(CONFIG_PATH),
        "lan_ip": get_lan_ip(),
        "mapped_drives": detect_mapped_smb_drives(),
    }


@app.get("/api/smb/scan")
def api_smb_scan(request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    return scan_lan_smb_hosts()


@app.post("/api/smb/mount")
def api_smb_mount(req: SmbMountRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    res = mount_smb_share(
        unc_path=req.unc_path,
        username=req.username,
        password=req.password,
        drive_letter=req.drive_letter,
        persistent=req.persistent,
    )
    if res.get("ok") and req.assign_as in ("shoot", "private"):
        cfg = load_config()
        root_p = res["root_path"]
        if req.assign_as == "shoot":
            cfg["shoot_root"] = root_p
            if not cfg.get("default_shoot_folder"):
                cfg["default_shoot_folder"] = root_p
        else:
            privs = list(cfg.get("private_roots", []))
            if root_p not in privs:
                privs.append(root_p)
            cfg["private_roots"] = privs
        save_config(cfg)
        reload_runtime_config(recompute_db_spaces=True)
        res["config_updated"] = True
    return res


@app.post("/api/config/storage")
def api_save_storage_config(req: StorageConfigRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    cfg = load_config()
    cfg["shoot_root"] = normalize_win_path(req.shoot_root) if req.shoot_root.strip() else ""
    cfg["default_shoot_folder"] = normalize_win_path(req.default_shoot_folder) if req.default_shoot_folder.strip() else cfg["shoot_root"]
    cfg["private_roots"] = [normalize_win_path(x) for x in req.private_roots if x.strip()]
    cfg["p2p_virtual_ip"] = req.p2p_virtual_ip.strip()
    save_config(cfg)
    reload_runtime_config(recompute_db_spaces=True)

    scan_started = False
    if req.trigger_scan:
        roots_to_scan = get_configured_roots(cfg)
        if roots_to_scan:
            scan_started = True
            def _bg_scan() -> None:
                for r in roots_to_scan:
                    rp = Path(r)
                    if rp.exists():
                        try:
                            scan_directory(rp, write_xmp=True, make_thumbs=True, max_files=0)
                        except Exception:
                            pass
                invalidate_caches(spaces_only=False)
                _warmup_caches()
            threading.Thread(target=_bg_scan, daemon=True).start()

    return {"ok": True, "config": APP_CFG, "scan_started": scan_started}


@app.get("/api/bookmarks")
def api_list_bookmarks(space: str = Query(default="shoot")) -> Dict[str, Any]:
    items = [b for b in _load_bookmarks_file() if b.get("space") == space]
    items.sort(key=lambda x: x.get("id", 0), reverse=True)
    return {"space": space, "bookmarks": items}


@app.post("/api/bookmarks")
def api_create_bookmark(req: BookmarkCreateRequest) -> Dict[str, Any]:
    clean_folders = [f.strip().replace("/", "\\").rstrip("\\") for f in req.folders if f.strip()]
    if not clean_folders:
        raise HTTPException(status_code=400, detail="Select at least one folder before bookmarking")
    name = req.name.strip() or clean_folders[0].split("\\")[-1]
    all_bm = _load_bookmarks_file()
    next_id = max((int(b.get("id", 0)) for b in all_bm), default=0) + 1
    entry = {"id": next_id, "space": req.space, "name": name, "folders": clean_folders}
    all_bm.append(entry)
    _save_bookmarks_file(all_bm)
    return entry


@app.delete("/api/bookmarks/{bookmark_id}")
def api_delete_bookmark(bookmark_id: int) -> Dict[str, Any]:
    all_bm = _load_bookmarks_file()
    target = next((b for b in all_bm if b.get("id") == bookmark_id), None)
    if not target:
        raise HTTPException(status_code=404, detail="Bookmark not found")
    all_bm = [b for b in all_bm if b.get("id") != bookmark_id]
    _save_bookmarks_file(all_bm)
    return {"deleted": bookmark_id}


def _rows_to_items(rows: List[Any]) -> List[Dict[str, Any]]:
    """Fast tuple-index row serializer (avoids sqlite3.Row dict-name overhead)."""
    items: List[Dict[str, Any]] = []
    _loads = json.loads
    for r in rows:
        aid = r[0]
        tname = r[10]
        pkind = r[5]
        thumb_url = f"/thumb/{tname}" if tname else f"/thumb/asset/{aid}"
        items.append(
            {
                "id": aid,
                "path": r[1],
                "filename": r[2],
                "dir_path": r[3],
                "ext": r[4],
                "primary_kind": pkind,
                "size_bytes": r[6],
                "size_mb": round(r[6] / 1048576.0, 2),
                "capture_time": r[7],
                "time_calibrated": bool(r[8]),
                "rating": r[9],
                "thumb_url": thumb_url,
                "preview_url": f"/preview/{aid}" if pkind == "photo" else thumb_url,
                "file_url": f"/file/{aid}",
                "tags": _loads(r[11]),
            }
        )
    return items


def _build_cursor_clause(sort: str, cursor: str) -> Tuple[Optional[str], List[Any]]:
    """Decode keyset pagination cursor using SQLite row-value tuple seek (true O(log N) B-tree seek)."""
    if not cursor or "|" not in cursor:
        return None, []
    parts = cursor.split("|")
    try:
        if sort == "time_desc" and len(parts) == 2:
            return "(a.capture_time, a.id) < (?, ?)", [parts[0], int(parts[1])]
        if sort == "time_asc" and len(parts) == 2:
            return "(a.capture_time, a.id) > (?, ?)", [parts[0], int(parts[1])]
        if sort == "size_desc" and len(parts) == 2:
            return "(a.size_bytes, a.id) < (?, ?)", [int(parts[0]), int(parts[1])]
        if sort == "size_asc" and len(parts) == 2:
            return "(a.size_bytes, a.id) > (?, ?)", [int(parts[0]), int(parts[1])]
        if sort == "rating_desc" and len(parts) == 3:
            return "(a.rating, a.capture_time, a.id) < (?, ?, ?)", [int(parts[0]), parts[1], int(parts[2])]
    except ValueError:
        return None, []
    return None, []


def _encode_next_cursor(sort: str, rows: List[Any], limit: int) -> Optional[str]:
    if len(rows) < limit:
        return None
    last = rows[-1]
    if sort in ("time_desc", "time_asc"):
        return f"{last[7]}|{last[0]}"
    if sort in ("size_desc", "size_asc"):
        return f"{last[6]}|{last[0]}"
    if sort == "rating_desc":
        return f"{last[9]}|{last[7]}|{last[0]}"
    return None


@app.get("/api/folders")
def api_folders(
    request: Request,
    space: str = Query(default="shoot"),
    q: str = Query(default=""),
) -> Response:
    ql = q.strip().lower()

    def _build() -> Dict[str, Any]:
        all_folders = _compute_folders_for_space(space)
        if ql:
            filtered = [f for f in all_folders if ql in f["path"].lower()]
        else:
            filtered = all_folders
        return {"space": space, "total": len(filtered), "folders": filtered}

    return make_cached_json_response(request, ("folders", space, ql), _build)


@app.get("/api/tags")
def api_tags(
    request: Request,
    space: str = Query(default="shoot"),
    folders: List[str] = Query(default=[]),
) -> Response:
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    return make_cached_json_response(
        request,
        ("tags", space, norm_folders),
        lambda: _compute_tags(space, list(norm_folders)),
    )


def _natural_folder_key(name: str) -> List[Any]:
    return [int(tok) if tok.isdigit() else tok.lower() for tok in re.split(r"(\d+)", name)]


@app.get("/api/browse")
def api_browse(
    request: Request,
    space: str = Query(default="shoot"),
    dir: str = Query(default=""),
    q: str = Query(default=""),
    recursive: bool = Query(default=False),
    kind: str = Query(default=""),
    min_rating: int = Query(default=0),
    sort: str = Query(default="time_desc"),
    limit: int = Query(default=150, le=500),
    offset: int = Query(default=0, ge=0),
    cursor: str = Query(default=""),
) -> Response:
    """
    v1.1 High-Speed Physical Folder Browser:
      - O(1) RAM folder graph & single-query precomputed covers (zero N+1 queries)
      - Live empty-folder merging via cached os.scandir()
      - Instant current-folder & recursive subtree search powered by FTS5 trigram
      - Pre-serialized JSON + GZip + ETag/304 response caching
    """
    clean_space = "private" if space == "private" else "shoot"
    cur_dir = dir.strip().replace("/", "\\").rstrip("\\")
    if not cur_dir and clean_space == "shoot":
        cur_dir = SHOOT_PREFIX
    ql = q.strip()
    clean_kind = kind.strip().lower()

    cache_key = (
        "browse",
        clean_space,
        _normalize_folder(cur_dir),
        ql.lower(),
        recursive,
        clean_kind,
        min_rating,
        sort,
        limit,
        offset,
        cursor,
    )

    def _build() -> Dict[str, Any]:
        t0 = time.perf_counter()
        conn = get_conn()
        cur_norm = _normalize_folder(cur_dir) if cur_dir else ""
        allowed_roots = get_configured_roots(APP_CFG)

        # 1. O(1) indexed direct subfolders (with precomputed covers — ZERO SQL queries!)
        indexed_children = FOLDER_TREE.get_direct_children(
            conn, clean_space, cur_norm, SHOOT_PREFIX, is_shoot_path
        )

        # Merge live disk subdirectories (including newly created empty folders) in a single SMB check
        merged_map: Dict[str, Dict[str, Any]] = {
            _normalize_folder(ch["path"]): dict(ch) for ch in indexed_children
        }
        cur_dir_exists = False
        if cur_dir and fs_find_owning_root(cur_dir, allowed_roots):
            disk_subs = list_disk_subdirs(cur_dir, allowed_roots)
            cur_dir_exists = bool(disk_subs) or Path(cur_dir).exists()
            for disk_ch in disk_subs:
                dk = _normalize_folder(disk_ch["path"])
                if dk not in merged_map:
                    merged_map[dk] = dict(disk_ch)
        elif not cur_norm and clean_space == "private":
            # Ensure configured private roots always appear even when completely empty
            for pr in APP_CFG.get("private_roots", []):
                pr_clean = normalize_win_path(str(pr))
                if pr_clean:
                    pk = _normalize_folder(pr_clean)
                    if pk not in merged_map and Path(pr_clean).exists():
                        merged_map[pk] = {
                            "path": pr_clean,
                            "name": pr_clean.rsplit("\\", 1)[-1] or pr_clean,
                            "count": 0,
                            "direct_count": 0,
                            "total_bytes": 0,
                            "cover_url": None,
                            "is_empty": True,
                        }

        direct_children = list(merged_map.values())

        # Search filter on subfolders (current level or recursive descendant folders)
        if ql:
            ql_low = ql.lower()
            if recursive and cur_norm:
                all_space_folders = FOLDER_TREE.get_flat_folders(conn, clean_space, SHOOT_PREFIX, is_shoot_path)
                prefix = cur_norm + "\\"
                matched_dirs: Dict[str, Dict[str, Any]] = {}
                for f in all_space_folders:
                    fn = _normalize_folder(f["path"])
                    if fn.startswith(prefix) and ql_low in f["path"][len(prefix):].lower():
                        idx_node = FOLDER_TREE.get_space_index(conn, clean_space, SHOOT_PREFIX, is_shoot_path)["nodes"].get(fn)
                        matched_dirs[fn] = {
                            "path": f["path"],
                            "name": f["path"].rsplit("\\", 1)[-1],
                            "rel_path": f["path"][len(cur_dir) + 1:] if len(f["path"]) > len(cur_dir) else f["path"],
                            "count": f["count"],
                            "direct_count": idx_node["direct_count"] if idx_node else 0,
                            "total_bytes": idx_node["total_bytes"] if idx_node else 0,
                            "cover_url": idx_node["cover_url"] if idx_node else None,
                            "is_empty": f["count"] == 0,
                        }
                # Include matching empty direct children as well
                for ch in direct_children:
                    if ql_low in ch["name"].lower():
                        ck = _normalize_folder(ch["path"])
                        if ck not in matched_dirs:
                            matched_dirs[ck] = ch
                direct_children = list(matched_dirs.values())
            else:
                direct_children = [ch for ch in direct_children if ql_low in ch["name"].lower()]

        # Sort subfolders cleanly (newest year/event first at shoot root, natural sort elsewhere)
        if sort == "name_desc":
            direct_children.sort(key=lambda x: _natural_folder_key(x["name"]), reverse=True)
        elif sort == "size_desc":
            direct_children.sort(key=lambda x: (x.get("total_bytes", 0), x.get("count", 0)), reverse=True)
        elif sort == "size_asc":
            direct_children.sort(key=lambda x: (x.get("total_bytes", 0), x.get("count", 0)))
        else:
            direct_children.sort(
                key=lambda x: _natural_folder_key(x["name"]),
                reverse=(cur_norm == SHOOT_PREFIX_LOWER and sort != "name_asc"),
            )

        # 2. Build clickable breadcrumbs
        breadcrumbs: List[Dict[str, str]] = []
        if clean_space == "shoot":
            breadcrumbs.append({"name": "拍摄库", "path": SHOOT_PREFIX})
            if SHOOT_PREFIX and cur_dir.lower().startswith(SHOOT_PREFIX_LOWER + "\\"):
                rel_parts = cur_dir[len(SHOOT_PREFIX) + 1:].split("\\")
                acc = SHOOT_PREFIX
                for part in rel_parts:
                    acc = f"{acc}\\{part}"
                    breadcrumbs.append({"name": part, "path": acc})
        else:
            breadcrumbs.append({"name": "私人库", "path": ""})
            if cur_dir:
                parts = cur_dir.split("\\")
                if cur_dir.startswith("\\\\"):
                    non_empty = [p for p in parts if p]
                    if len(non_empty) >= 2:
                        acc = "\\\\" + non_empty[0] + "\\" + non_empty[1]
                        breadcrumbs.append({"name": non_empty[1], "path": acc})
                        for part in non_empty[2:]:
                            acc = f"{acc}\\{part}"
                            breadcrumbs.append({"name": part, "path": acc})
                elif len(parts) >= 2 and parts[0].endswith(":"):
                    acc = parts[0]
                    for part in parts[1:]:
                        acc = f"{acc}\\{part}"
                        breadcrumbs.append({"name": part, "path": acc})

        parent_dir = breadcrumbs[-2]["path"] if len(breadcrumbs) >= 2 else ""

        # 3. Query files in current folder (or recursive subtree when searching)
        order_sql = ORDER_BY_MAP.get(sort, ORDER_BY_MAP["time_desc"])
        fts_used = False
        if cur_norm:
            where_clauses: List[str] = ["a.space = ?"]
            params: List[Any] = [clean_space]
            if recursive and ql:
                prefix_lo = cur_norm + "\\"
                prefix_hi = cur_norm + "]"
                where_clauses.append("(a.dir_norm = ? OR (a.dir_norm >= ? AND a.dir_norm < ?))")
                params.extend([cur_norm, prefix_lo, prefix_hi])
            else:
                where_clauses.append("a.dir_norm = ?")
                params.append(cur_norm)

            if clean_kind:
                where_clauses.append("a.primary_kind = ?")
                params.append(clean_kind)

            if min_rating > 0:
                where_clauses.append("a.rating >= ?")
                params.append(min_rating)

            if ql:
                fts_q = build_fts_match_query(ql) if is_fts_ready() else None
                if fts_q:
                    where_clauses.append("a.id IN (SELECT rowid FROM assets_fts WHERE assets_fts MATCH ?)")
                    params.append(fts_q)
                    fts_used = True
                else:
                    like_q = f"%{ql}%"
                    where_clauses.append("(a.filename LIKE ? OR a.dir_path LIKE ? OR a.tags_json LIKE ?)")
                    params.extend([like_q, like_q, like_q])

            base_where = " AND ".join(where_clauses)
            count_key = ("browse_cnt", clean_space, cur_norm, ql.lower(), recursive, clean_kind, min_rating)
            total = _COUNT_CACHE.get(count_key)
            if total is None:
                total = int(
                    conn.execute(f"SELECT COUNT(*) FROM assets a WHERE {base_where}", params).fetchone()[0]
                )
                _COUNT_CACHE.set(count_key, total)

            cur_clause, cur_params = _build_cursor_clause(sort, cursor)
            if cur_clause:
                rows = conn.execute(
                    f"""
                    SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                           a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json
                    FROM assets a
                    WHERE {base_where} AND {cur_clause}
                    ORDER BY {order_sql}
                    LIMIT ?
                    """,
                    params + cur_params + [limit],
                ).fetchall()
            else:
                rows = conn.execute(
                    f"""
                    SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                           a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json
                    FROM assets a
                    WHERE {base_where}
                    ORDER BY {order_sql}
                    LIMIT ? OFFSET ?
                    """,
                    params + [limit, offset],
                ).fetchall()
        else:
            total = 0
            rows = []

        can_write = bool(cur_dir and cur_dir_exists)
        items = _rows_to_items(rows)
        next_cursor = _encode_next_cursor(sort, rows, limit)
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        return {
            "space": clean_space,
            "current_dir": cur_dir,
            "parent_dir": parent_dir,
            "can_write": can_write,
            "breadcrumbs": breadcrumbs,
            "subfolders": direct_children,
            "total_subfolders": len(direct_children),
            "total": total,
            "items": items,
            "next_cursor": next_cursor,
            "fts_used": fts_used,
            "query_ms": elapsed_ms,
        }

    return make_cached_json_response(request, cache_key, _build)


@app.get("/api/assets")
def api_assets(
    request: Request,
    space: str = Query(default="shoot"),
    folders: List[str] = Query(default=[]),
    include: List[str] = Query(default=[]),
    exclude: List[str] = Query(default=[]),
    q: str = Query(default=""),
    min_rating: int = Query(default=0),
    sort: str = Query(default="time_desc"),
    limit: int = Query(default=150, le=500),
    offset: int = Query(default=0, ge=0),
    cursor: str = Query(default=""),
) -> Response:
    clean_space = "private" if space == "private" else "shoot"
    clean_inc = sorted({t for t in include if t.strip()})
    clean_exc = sorted({e for e in exclude if e.strip()})
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    ql = q.strip()

    cache_key = (
        "assets",
        clean_space,
        norm_folders,
        tuple(clean_inc),
        tuple(clean_exc),
        ql.lower(),
        min_rating,
        sort,
        limit,
        offset,
        cursor,
    )

    def _build() -> Dict[str, Any]:
        join_sql = ""
        where_clauses: List[str] = ["a.space = ?"]
        params: List[Any] = [clean_space]

        # Tag-first INNER JOIN: pick rarest include tag first so SQLite enters via idx_asset_tags_tag_asset
        inc_list = list(clean_inc)
        if inc_list:
            tag_counts = _TAG_COUNT_MAP.get(clean_space, {})
            inc_list.sort(key=lambda t: tag_counts.get(t, 10**9))
            first_tag = inc_list[0]
            join_sql = "INNER JOIN asset_tags t0 ON t0.asset_id = a.id AND t0.tag = ?"
            params = [first_tag] + params
            for inc in inc_list[1:]:
                where_clauses.append("EXISTS (SELECT 1 FROM asset_tags tx WHERE tx.asset_id = a.id AND tx.tag = ?)")
                params.append(inc)

        f_clause, f_params = folder_sql_clause(list(norm_folders))
        if f_clause:
            where_clauses.append(f_clause)
            params.extend(f_params)

        for exc in clean_exc:
            where_clauses.append("NOT EXISTS (SELECT 1 FROM asset_tags te WHERE te.asset_id = a.id AND te.tag = ?)")
            params.append(exc)

        fts_used = False
        if ql:
            fts_q = build_fts_match_query(ql) if is_fts_ready() else None
            if fts_q:
                where_clauses.append("a.id IN (SELECT rowid FROM assets_fts WHERE assets_fts MATCH ?)")
                params.append(fts_q)
                fts_used = True
            else:
                like_q = f"%{ql}%"
                where_clauses.append("(a.filename LIKE ? OR a.dir_path LIKE ? OR a.tags_json LIKE ?)")
                params.extend([like_q, like_q, like_q])

        if min_rating > 0:
            where_clauses.append("a.rating >= ?")
            params.append(min_rating)

        where_sql = " AND ".join(where_clauses)
        order_sql = ORDER_BY_MAP.get(sort, ORDER_BY_MAP["time_desc"])

        count_key = (
            clean_space,
            norm_folders,
            tuple(clean_inc),
            tuple(clean_exc),
            ql.lower(),
            min_rating,
        )

        conn = get_conn()
        total = _COUNT_CACHE.get(count_key)
        if total is None:
            total = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM assets a {join_sql} WHERE {where_sql}",
                    params,
                ).fetchone()[0]
            )
            _COUNT_CACHE.set(count_key, total)

        cur_clause, cur_params = _build_cursor_clause(sort, cursor)
        if cur_clause:
            rows = conn.execute(
                f"""
                SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                       a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json
                FROM assets a
                {join_sql}
                WHERE {where_sql} AND {cur_clause}
                ORDER BY {order_sql}
                LIMIT ?
                """,
                params + cur_params + [limit],
            ).fetchall()
        else:
            rows = conn.execute(
                f"""
                SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                       a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json
                FROM assets a
                {join_sql}
                WHERE {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                params + [limit, offset],
            ).fetchall()

        items = _rows_to_items(rows)
        next_cursor = _encode_next_cursor(sort, rows, limit)
        return {
            "space": clean_space,
            "total": total,
            "items": items,
            "next_cursor": next_cursor,
            "fts_used": fts_used,
        }

    return make_cached_json_response(request, cache_key, _build)


# ================= v1.1 FOLDER VIEW FILE & FOLDER CRUD ENDPOINTS =================


@app.post("/api/fs/folder")
def api_fs_create_folder(req: CreateFolderRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    res = fs_create_folder(req.parent_dir, req.name, allowed)
    clean_space = "private" if req.space == "private" else "shoot"
    FOLDER_TREE.patch_add_folder(clean_space, res["folder"]["path"])
    bump_cache_epoch()
    return res


@app.post("/api/fs/file")
def api_fs_create_file(req: CreateFileRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    res = fs_create_text_file(
        conn, req.parent_dir, req.filename, req.content, allowed, overwrite=req.overwrite
    )
    invalidate_caches(spaces_only=False, space="private" if req.space == "private" else "shoot")
    return res


@app.post("/api/fs/upload")
def api_fs_upload(
    target_dir: str = Form(...),
    space: str = Form(default="shoot"),
    conflict: str = Form(default="rename"),
    files: List[UploadFile] = File(...),
) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    if not files:
        raise HTTPException(status_code=400, detail="No files provided for upload")
    conn = get_conn()
    uploaded: List[Dict[str, Any]] = []
    skipped: List[str] = []
    errors: List[str] = []
    total_bytes = 0
    for uf in files:
        fname = uf.filename or "unnamed"
        try:
            res = fs_save_uploaded_stream(conn, target_dir, fname, uf.file, conflict, allowed)
            if res["status"] == "uploaded":
                uploaded.append(res["item"])
                total_bytes += int(res.get("bytes", 0))
            else:
                skipped.append(fname)
        except HTTPException as he:
            errors.append(f"{fname}: {he.detail}")
        except Exception as exc:
            errors.append(f"{fname}: {exc}")
        finally:
            try:
                uf.file.close()
            except Exception:
                pass

    if uploaded:
        invalidate_caches(spaces_only=False, space="private" if space == "private" else "shoot")
    return {
        "ok": True,
        "uploaded_count": len(uploaded),
        "skipped_count": len(skipped),
        "total_bytes": total_bytes,
        "items": uploaded,
        "errors": errors[:20],
    }


@app.post("/api/fs/rename")
def api_fs_rename(req: RenameEntryRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    res = fs_rename_entry(
        conn,
        req.target_type,
        req.new_name,
        allowed,
        asset_id=req.asset_id,
        folder_path=req.folder_path,
        bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
    )
    if req.target_type == "file" and req.asset_id is not None:
        ASSET_META_CACHE.delete(req.asset_id)
        bump_cache_epoch()
    else:
        invalidate_caches(spaces_only=False, clear_asset_meta=True)
    return res


@app.post("/api/fs/transfer")
def api_fs_transfer(req: TransferEntriesRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    res = fs_transfer_entries(
        conn,
        req.mode,
        req.dest_dir,
        req.asset_ids,
        req.folder_paths,
        req.conflict,
        allowed,
        bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
    )
    if res["processed_files"] > 0 or res["processed_folders"] > 0:
        invalidate_caches(spaces_only=False, clear_asset_meta=True)
    return res


@app.post("/api/fs/delete")
def api_fs_delete(req: DeleteEntriesRequest) -> Dict[str, Any]:
    if not req.asset_ids and not req.folder_paths:
        raise HTTPException(status_code=400, detail="Nothing selected to delete")
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    res = fs_delete_entries(
        conn,
        req.asset_ids,
        req.folder_paths,
        req.permanent,
        allowed,
        bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
    )
    for aid in res.get("removed_ids", []):
        ASSET_META_CACHE.delete(aid)
    invalidate_caches(spaces_only=False, clear_disk_subdirs=True)
    return res


@app.post("/api/fs/restore")
def api_fs_restore(req: RestoreTrashRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    res = fs_restore_trash_entry(conn, req.trash_id, allowed)
    invalidate_caches(spaces_only=False, clear_disk_subdirs=True)
    return res


@app.get("/api/fs/stat")
def api_fs_stat(
    target_type: str = Query(default="folder"),
    asset_id: Optional[int] = Query(default=None),
    folder_path: str = Query(default=""),
) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    conn = get_conn()
    return fs_stat_entry(conn, target_type, allowed, asset_id=asset_id, folder_path=folder_path)


@app.post("/api/fs/refresh")
def api_fs_refresh(req: RefreshDirRequest) -> Dict[str, Any]:
    invalidate_disk_subdir_cache(req.dir_path or None)
    invalidate_caches(spaces_only=False, space="private" if req.space == "private" else "shoot")
    return {"ok": True, "epoch": get_cache_epoch()}


@app.get("/api/perf/stats")
def api_perf_stats() -> Dict[str, Any]:
    return {
        "version": "1.1.0",
        "cache_epoch": get_cache_epoch(),
        "fts_ready": is_fts_ready(),
        "response_cache": {"size": len(RESPONSE_CACHE), "hits": RESPONSE_CACHE.hits, "misses": RESPONSE_CACHE.misses},
        "asset_meta_cache": {"size": len(ASSET_META_CACHE), "hits": ASSET_META_CACHE.hits, "misses": ASSET_META_CACHE.misses},
        "count_cache": {"size": len(_COUNT_CACHE), "hits": _COUNT_CACHE.hits, "misses": _COUNT_CACHE.misses},
        "tag_cache": {"size": len(_TAG_CACHE), "hits": _TAG_CACHE.hits, "misses": _TAG_CACHE.misses},
    }


@app.post("/api/assets/tag")
def api_update_tags(req: TagUpdateRequest) -> Dict[str, Any]:
    if not req.asset_ids:
        raise HTTPException(status_code=400, detail="No asset_ids provided")

    conn = get_conn()
    updated = 0
    xmp_synced = 0
    for aid in req.asset_ids:
        row = conn.execute("SELECT path, tags_json, rating FROM assets WHERE id = ?", (aid,)).fetchone()
        if not row:
            continue
        fpath = Path(row["path"])
        xmp_path = Path(f"{fpath}.xmp")
        current_tags = set(json.loads(row["tags_json"])) | read_existing_xmp_tags(xmp_path)

        for t in req.add_tags:
            clean = t.strip().strip("/")
            if clean:
                current_tags.add(clean)
        for t in req.remove_tags:
            clean = t.strip().strip("/")
            current_tags.discard(clean)

        new_rating = max(0, min(5, int(req.rating))) if req.rating is not None else int(row["rating"])
        if req.rating is not None:
            # Sync rating cleanly into Rating/N星 tag namespace for instant sidebar filtering
            current_tags = {t for t in current_tags if not (t == "Rating" or t.startswith("Rating/"))}
            if new_rating > 0:
                current_tags.add(f"Rating/{new_rating}星")
        sorted_tags = sorted(current_tags)

        conn.execute(
            "UPDATE assets SET tags_json = ?, rating = ? WHERE id = ?",
            (json.dumps(sorted_tags, ensure_ascii=False), new_rating, aid),
        )
        conn.execute("DELETE FROM asset_tags WHERE asset_id = ?", (aid,))
        expanded = set()
        for t in sorted_tags:
            parts = t.split("/")
            for i in range(1, len(parts) + 1):
                expanded.add("/".join(parts[:i]))
        conn.executemany(
            "INSERT OR IGNORE INTO asset_tags (asset_id, tag) VALUES (?, ?)",
            [(aid, t) for t in expanded],
        )
        updated += 1

        try:
            if fpath.parent.exists():
                write_xmp_sidecar(xmp_path, current_tags, rating=new_rating if new_rating > 0 else None)
                xmp_synced += 1
        except OSError:
            pass

    conn.commit()
    invalidate_caches(spaces_only=True)
    return {"updated": updated, "xmp_synced": xmp_synced}


@app.post("/api/scan")
def api_scan(req: ScanRequest, request: Request) -> Dict[str, Any]:
    """Security hardening: only allow triggering disk scans from localhost (127.0.0.1)."""
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Scan API is restricted to localhost only")
    p = Path(req.root_path)
    if not p.exists():
        raise HTTPException(status_code=404, detail=f"Directory not found: {req.root_path}")
    res = scan_directory(p, write_xmp=True, make_thumbs=True, max_files=req.max_files)
    invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)
    threading.Thread(target=_warmup_caches, daemon=True).start()
    return res


def _get_asset_meta_cached(asset_id: int) -> Optional[Dict[str, Any]]:
    """Zero-DB LRU lookup for media serving endpoints (/preview, /original-view, /thumb, /file)."""
    cached = ASSET_META_CACHE.get(asset_id)
    if cached is not None:
        return cached
    conn = get_conn()
    row = conn.execute(
        "SELECT path, filename, ext, primary_kind, thumb_name FROM assets WHERE id = ?",
        (asset_id,),
    ).fetchone()
    if not row:
        return None
    meta = {
        "path": row[0],
        "filename": row[1],
        "ext": row[2],
        "primary_kind": row[3],
        "thumb_name": row[4],
    }
    ASSET_META_CACHE.set(asset_id, meta)
    return meta


def _build_hd_preview(src: Path, dest: Path) -> bool:
    """Generate a crisp 1600px JPEG preview with per-key lock deduplication and DCT draft decoding."""
    lk = PREVIEW_LOCK_POOL.acquire_lock(str(dest))
    with lk:
        if dest.exists():
            return True
        ext = src.suffix.lower()
        tmp_dest = dest.with_suffix(".tmp.jpg")
        try:
            if ext in RAW_EXTS and EXIFTOOL_BIN:
                for tag in ("-JpgFromRaw", "-PreviewImage"):
                    proc = subprocess.run(
                        [EXIFTOOL_BIN, "-b", tag, str(src)],
                        capture_output=True,
                        timeout=15,
                    )
                    if proc.returncode == 0 and len(proc.stdout) > 4096:
                        with Image.open(io.BytesIO(proc.stdout)) as im:
                            try:
                                im.draft("RGB", (1600, 1600))
                            except Exception:
                                pass
                            im = ImageOps.exif_transpose(im)
                            im.thumbnail((1600, 1600))
                            im.convert("RGB").save(tmp_dest, "JPEG", quality=84, optimize=True)
                        os.replace(tmp_dest, dest)
                        return True
                return False
            with Image.open(src) as im:
                if ext in (".jpg", ".jpeg"):
                    try:
                        im.draft("RGB", (1600, 1600))
                    except Exception:
                        pass
                im = ImageOps.exif_transpose(im)
                im.thumbnail((1600, 1600))
                im.convert("RGB").save(tmp_dest, "JPEG", quality=84, optimize=True)
            os.replace(tmp_dest, dest)
            return True
        except Exception:
            try:
                tmp_dest.unlink(missing_ok=True)
            except Exception:
                pass
            return False


@app.get("/original-view/{asset_id}")
def serve_original_view(asset_id: int) -> FileResponse:
    """Serve true 1:1 original photo for Compare View; for RAW files extract full-res embedded JPEG."""
    meta = _get_asset_meta_cached(asset_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Asset not found")
    p = Path(meta["path"])
    if not p.exists():
        raise HTTPException(status_code=404, detail="Original file offline")
    ext = p.suffix.lower()
    if ext in BROWSER_NATIVE_IMG_EXTS:
        mime, _ = mimetypes.guess_type(str(p))
        return FileResponse(
            str(p),
            media_type=mime or "image/jpeg",
            headers={"Cache-Control": "public, max-age=86400"},
        )
    if ext in RAW_EXTS and EXIFTOOL_BIN:
        key = hashlib.sha1(str(p).encode("utf-8")).hexdigest()[:20]
        full_jpg = PREVIEW_DIR / f"{key}_full.jpg"
        if not full_jpg.exists():
            lk = PREVIEW_LOCK_POOL.acquire_lock(str(full_jpg))
            with lk:
                if not full_jpg.exists():
                    for tag in ("-JpgFromRaw", "-PreviewImage"):
                        try:
                            proc = subprocess.run([EXIFTOOL_BIN, "-b", tag, str(p)], capture_output=True, timeout=20)
                            if proc.returncode == 0 and len(proc.stdout) > 8192:
                                tmp_f = full_jpg.with_suffix(".tmp.jpg")
                                tmp_f.write_bytes(proc.stdout)
                                os.replace(tmp_f, full_jpg)
                                break
                        except Exception:
                            pass
        if full_jpg.exists():
            return FileResponse(
                str(full_jpg),
                media_type="image/jpeg",
                headers={"Cache-Control": "public, max-age=86400"},
            )
    return serve_preview(asset_id)


def _resolve_date_base_dir(fpath: Path, target_sub: str) -> Path:
    """Anchor selection folder inside the parent date/shoot folder without double-nesting."""
    parent = fpath.parent
    sub_low = target_sub.lower()
    if parent.name.lower() in ("jpg", "raw", "video", "other") and parent.parent.name.lower() == sub_low:
        return parent.parent.parent
    if parent.name.lower() == sub_low:
        return parent.parent
    return parent


def _safe_unique_dest(dest_dir: Path, filename: str) -> Path:
    cand = dest_dir / filename
    if not cand.exists():
        return cand
    stem = cand.stem
    suf = cand.suffix
    for i in range(1, 1000):
        c2 = dest_dir / f"{stem}_{i}{suf}"
        if not c2.exists():
            return c2
    return dest_dir / f"{stem}_copy{suf}"


@app.post("/api/organize")
def api_organize(req: OrganizeRequest) -> Dict[str, Any]:
    """Organize selected or filtered NAS files into <date_dir>/<target_subfolder>/(JPG|RAW|VIDEO|OTHER)."""
    sub = re.sub(r'[\\/:*?"<>|]+', "", req.target_subfolder.strip()) or "选片"
    if sub in (".", ".."):
        sub = "选片"
    mode = "copy" if req.mode == "copy" else "move"

    conn = get_conn()
    rows = _query_matching_assets(
        conn, req.asset_ids, req.space, req.folders, req.include, req.exclude, req.q, req.min_rating, limit=5000
    )
    summary = {"JPG": 0, "RAW": 0, "VIDEO": 0, "OTHER": 0}
    planned: List[Tuple[sqlite3.Row, Path, Path, str]] = []
    skipped = 0
    allowed_roots = [r.lower() for r in get_configured_roots(APP_CFG)]

    for r in rows:
        src = Path(r["path"])
        if allowed_roots and not any(str(src).lower().startswith(rt) for rt in allowed_roots):
            skipped += 1
            continue
        bucket = _classify_bucket(r["ext"], r["primary_kind"])
        base_dir = _resolve_date_base_dir(src, sub)
        dest_dir = (base_dir / sub / bucket) if req.classify_by_type else (base_dir / sub)
        if src.parent.resolve() == dest_dir.resolve() if (src.exists() and dest_dir.exists()) else (str(src.parent).lower() == str(dest_dir).lower()):
            skipped += 1
            continue
        summary[bucket] = summary.get(bucket, 0) + 1
        planned.append((r, src, dest_dir, bucket))

    if req.dry_run:
        samples = [f"{src.name} -> {dest_dir}\\{src.name}" for _, src, dest_dir, _ in planned[:8]]
        return {
            "dry_run": True,
            "matched": len(rows),
            "to_process": len(planned),
            "skipped": skipped,
            "buckets": summary,
            "samples": samples,
        }

    processed = 0
    errors: List[str] = []
    for r, src, dest_dir, bucket in planned:
        if not src.exists():
            errors.append(f"Missing: {src.name}")
            continue
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest_path = _safe_unique_dest(dest_dir, src.name)
            src_xmp = Path(f"{src}.xmp")
            dest_xmp = Path(f"{dest_path}.xmp")

            if mode == "move":
                shutil.move(str(src), str(dest_path))
                if src_xmp.exists():
                    shutil.move(str(src_xmp), str(dest_xmp))
                new_dir_str = str(dest_dir)
                new_dir_norm = _normalize_folder(new_dir_str)
                conn.execute(
                    "UPDATE assets SET path = ?, filename = ?, dir_path = ?, dir_norm = ? WHERE id = ?",
                    (str(dest_path), dest_path.name, new_dir_str, new_dir_norm, r["id"]),
                )
                ASSET_META_CACHE.delete(r["id"])
            else:
                shutil.copy2(str(src), str(dest_path))
                if src_xmp.exists():
                    shutil.copy2(str(src_xmp), str(dest_xmp))
            processed += 1
        except Exception as exc:
            errors.append(f"{src.name}: {exc}")

    if mode == "move" and processed > 0:
        conn.commit()
        invalidate_caches(spaces_only=False, clear_disk_subdirs=True)

    return {
        "dry_run": False,
        "mode": mode,
        "processed": processed,
        "skipped": skipped,
        "buckets": summary,
        "errors": errors[:15],
    }


def _cleanup_temp_file(path_str: str) -> None:
    try:
        Path(path_str).unlink(missing_ok=True)
    except Exception:
        pass


@app.post("/api/download/zip")
def api_download_zip(req: ZipDownloadRequest, background_tasks: BackgroundTasks) -> FileResponse:
    """Package selected or filtered assets into a fast ZIP_STORED archive for phone/laptop download."""
    cap = max(1, min(500, int(req.max_files)))
    conn = get_conn()
    rows = _query_matching_assets(
        conn, req.asset_ids, req.space, req.folders, req.include, req.exclude, req.q, req.min_rating, limit=cap
    )

    if not rows:
        raise HTTPException(status_code=404, detail="No matching files to download")

    tmp_fd, tmp_zip = tempfile.mkstemp(prefix="mediahub_export_", suffix=".zip")
    os.close(tmp_fd)

    added = 0
    used_names: Dict[str, int] = {}
    with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_STORED) as zf:
        for r in rows:
            src = Path(r["path"])
            if not src.exists():
                continue
            file_to_add = src
            arc_name = src.name
            if req.quality == "preview" and r["primary_kind"] == "photo":
                key = hashlib.sha1(str(src).encode("utf-8")).hexdigest()[:20]
                cached_hd = PREVIEW_DIR / f"{key}.jpg"
                if not cached_hd.exists():
                    _build_hd_preview(src, cached_hd)
                if cached_hd.exists():
                    file_to_add = cached_hd
                    arc_name = f"{src.stem}_HD.jpg"

            if req.layout == "by_type":
                bucket = _classify_bucket(r["ext"], r["primary_kind"])
                arc_path = f"{bucket}/{arc_name}"
            elif req.layout == "keep_folders":
                rel = re.sub(r"^[A-Za-z]:/?|^//+", "", str(src.parent).replace("\\", "/")).strip("/")
                arc_path = f"{rel}/{arc_name}" if rel else arc_name
            else:
                arc_path = arc_name

            low = arc_path.lower()
            if low in used_names:
                used_names[low] += 1
                p_arc = Path(arc_path)
                arc_path = str(p_arc.with_name(f"{p_arc.stem}_{used_names[low]}{p_arc.suffix}")).replace("\\", "/")
            else:
                used_names[low] = 1

            zf.write(str(file_to_add), arcname=arc_path)
            added += 1

    if added == 0:
        _cleanup_temp_file(tmp_zip)
        raise HTTPException(status_code=404, detail="Selected files are offline on NAS")

    safe_zip_name = re.sub(r'[\\/:*?"<>|]+', "_", req.zip_name.strip()) or "HikawaMediaHub_Export.zip"
    if not safe_zip_name.lower().endswith(".zip"):
        safe_zip_name += ".zip"
    background_tasks.add_task(_cleanup_temp_file, tmp_zip)
    return FileResponse(tmp_zip, media_type="application/zip", filename=safe_zip_name)


@app.get("/preview/{asset_id}")
def serve_preview(asset_id: int) -> FileResponse:
    meta = _get_asset_meta_cached(asset_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Asset not found")

    p = Path(meta["path"])
    if meta["primary_kind"] == "photo" and p.exists():
        key = hashlib.sha1(str(p).encode("utf-8")).hexdigest()[:20]
        cached_hd = PREVIEW_DIR / f"{key}.jpg"
        if not cached_hd.exists():
            _build_hd_preview(p, cached_hd)
        if cached_hd.exists():
            return FileResponse(
                str(cached_hd),
                media_type="image/jpeg",
                headers={"Cache-Control": "public, max-age=604800, immutable"},
            )

    if meta["thumb_name"]:
        tpath = THUMB_DIR / Path(meta["thumb_name"]).name
        if tpath.exists():
            return FileResponse(
                str(tpath),
                media_type="image/jpeg",
                headers={"Cache-Control": "public, max-age=604800, immutable"},
            )
    raise HTTPException(status_code=404, detail="Preview unavailable")


@app.get("/thumb/asset/{asset_id}")
def serve_thumb_on_demand(asset_id: int) -> FileResponse:
    meta = _get_asset_meta_cached(asset_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Asset not found")
    if meta["thumb_name"]:
        cached = THUMB_DIR / Path(meta["thumb_name"]).name
        if cached.exists():
            return FileResponse(
                str(cached),
                media_type="image/jpeg",
                headers={"Cache-Control": "public, max-age=604800, immutable"},
            )
    p = Path(meta["path"])
    if not p.exists():
        raise HTTPException(status_code=404, detail="Original file offline")
    tname = generate_thumbnail(p, meta["primary_kind"])
    if not tname:
        raise HTTPException(status_code=404, detail="Thumbnail unavailable")
    try:
        conn = get_conn()
        conn.execute("UPDATE assets SET thumb_name = ? WHERE id = ?", (tname, asset_id))
        conn.commit()
        meta["thumb_name"] = tname
        ASSET_META_CACHE.set(asset_id, meta)
    except Exception:
        pass
    return FileResponse(
        str(THUMB_DIR / tname),
        media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=604800, immutable"},
    )


@app.get("/thumb/{name}")
def serve_thumb(name: str) -> FileResponse:
    safe_name = Path(name).name
    p = THUMB_DIR / safe_name
    if not p.exists():
        raise HTTPException(status_code=404, detail="Thumbnail not found")
    return FileResponse(
        str(p),
        media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=604800, immutable"},
    )


@app.get("/file/{asset_id}")
def serve_file(asset_id: int) -> FileResponse:
    meta = _get_asset_meta_cached(asset_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Asset not found")
    p = Path(meta["path"])
    if not p.exists():
        raise HTTPException(status_code=404, detail="Original file offline or missing on NAS")
    mime, _ = mimetypes.guess_type(str(p))
    return FileResponse(str(p), media_type=mime or "application/octet-stream", filename=meta["filename"])


_PWA_ICON_CACHE: Dict[int, bytes] = {}


def _render_pwa_png(size: int) -> bytes:
    if size in _PWA_ICON_CACHE:
        return _PWA_ICON_CACHE[size]
    from PIL import ImageDraw
    img = Image.new("RGBA", (size, size), (20, 23, 28, 255))
    draw = ImageDraw.Draw(img)
    pad = int(size * 0.14)
    draw.rounded_rectangle([pad, int(size * 0.24), size - pad, int(size * 0.76)], radius=int(size * 0.09), fill=(59, 130, 246, 255))
    cx, cy = size // 2, size // 2
    r1, r2 = int(size * 0.16), int(size * 0.09)
    draw.ellipse([cx - r1, cy - r1, cx + r1, cy + r1], fill=(13, 15, 18, 255))
    draw.ellipse([cx - r2, cy - r2, cx + r2, cy + r2], fill=(147, 197, 253, 255))
    dx, dy, dr = int(size * 0.73), int(size * 0.34), int(size * 0.04)
    draw.ellipse([dx - dr, dy - dr, dx + dr, dy + dr], fill=(245, 158, 11, 255))
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    data = buf.getvalue()
    _PWA_ICON_CACHE[size] = data
    return data


@app.get("/icon-192.png")
def serve_icon_192() -> Response:
    return Response(content=_render_pwa_png(192), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
def serve_icon_512() -> Response:
    return Response(content=_render_pwa_png(512), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/sw.js")
def serve_sw() -> Response:
    sw_js = (
        "self.addEventListener('install', () => self.skipWaiting());\n"
        "self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));\n"
        "self.addEventListener('fetch', () => {});\n"
    )
    return Response(content=sw_js, media_type="application/javascript", headers={"Cache-Control": "no-cache"})


@app.get("/manifest.json")
def serve_manifest() -> Response:
    manifest = {
        "name": "Hikawa MediaHub",
        "short_name": "Hikawa MediaHub",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "background_color": "#0d0f12",
        "theme_color": "#14171c",
        "icons": [
            {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable"},
            {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"},
            {"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any"},
        ],
    }
    return Response(
        content=json.dumps(manifest, ensure_ascii=False),
        media_type="application/manifest+json",
        headers={"Cache-Control": "public, max-age=3600"},
    )


@app.get("/icon.svg")
def serve_icon() -> Response:
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">'
        '<rect width="512" height="512" rx="112" fill="#14171c"/>'
        '<rect x="76" y="128" width="360" height="256" rx="44" fill="#3b82f6"/>'
        '<circle cx="256" cy="256" r="74" fill="#0d0f12"/>'
        '<circle cx="256" cy="256" r="42" fill="#93c5fd"/>'
        '<circle cx="372" cy="176" r="18" fill="#f59e0b"/>'
        '</svg>'
    )
    return Response(content=svg, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/", response_class=HTMLResponse)
def index_page() -> str:
    return r"""<!DOCTYPE html>
<html lang="zh-CN" data-palette="hina" data-theme="light">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no, viewport-fit=cover" />
<meta name="theme-color" id="metaThemeColor" content="#ffffff" />
<meta name="mobile-web-app-capable" content="yes" />
<meta name="apple-mobile-web-app-capable" content="yes" />
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent" />
<link rel="manifest" href="/manifest.json" />
<link rel="icon" href="/icon.svg" type="image/svg+xml" />
<link rel="preconnect" href="https://cdn.jsdelivr.net" crossorigin />
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/misans@5.0.0/lib/Normal/MiSans-Regular.min.css" />
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/misans@5.0.0/lib/Normal/MiSans-Medium.min.css" />
<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/misans@5.0.0/lib/Normal/MiSans-Semibold.min.css" />
<title>Hikawa MediaHub · 媒体与标签工作台</title>
<style>
  /* ================= DESIGN TOKENS: HIKAWA HINA x PASTEL*PALETTES FLAT CONCEPT SKIN ================= */
  :root,
  [data-palette="hina"][data-theme="light"] {
    --bg:#f6fcfb; --bg-elev:#ffffff; --glass:rgba(255,255,255,.94);
    --surface:#ffffff; --surface-hover:#e7faf6; --input:#edf9f7;
    --border:rgba(46,196,182,.24); --border-strong:rgba(46,196,182,.42);
    --text:#173238; --text-sub:#527279; --text-faint:#89a7ad;
    --accent:#32c5b5; --accent-soft:rgba(50,197,181,.16); --accent-text:#0e8e81;
    --priv:#ee6a9f; --priv-soft:rgba(238,106,159,.15); --priv-text:#c43f77;
    --ok:#27be8b; --ok-soft:rgba(39,190,139,.14); --ok-text:#0d855c;
    --gold:#f2bc3b; --gold-soft:rgba(242,188,59,.18); --gold-text:#a87206;
    --danger:#ef536e; --danger-soft:rgba(239,83,110,.14);
    --shadow:0 3px 0 rgba(50,197,181,.18);
    --pp-pink:#ee5f9b; --pp-mint:#4ddcc8; --pp-gold:#f7d266; --pp-green:#8ad97b; --pp-lav:#b8a8f8;
    --card-min:132px; --radius:15px; --radius-sm:10px;
    --ease-out:cubic-bezier(0.23, 1, 0.32, 1);
    --ease-in-out:cubic-bezier(0.77, 0, 0.175, 1);
    --ease-drawer:cubic-bezier(0.32, 0.72, 0, 1);
  }
  [data-palette="hina"][data-theme="dark"] {
    --bg:#0a1418; --bg-elev:#101e24; --glass:rgba(16,30,36,.92);
    --surface:#14252c; --surface-hover:#1c333c; --input:#0e1b20;
    --border:rgba(77,220,200,.22); --border-strong:rgba(77,220,200,.40);
    --text:#eefaf9; --text-sub:#96bcc1; --text-faint:#60868c;
    --accent:#4ddcc8; --accent-soft:rgba(77,220,200,.18); --accent-text:#85f3e5;
    --priv:#f483b0; --priv-soft:rgba(244,131,176,.18); --priv-text:#fbbad4;
    --ok:#43d99f; --ok-soft:rgba(67,217,159,.16); --ok-text:#7ef0c2;
    --gold:#f7d266; --gold-soft:rgba(247,210,102,.17); --gold-text:#fde68a;
    --danger:#fb7185; --danger-soft:rgba(251,113,133,.16);
    --shadow:0 3px 0 rgba(0,0,0,.42);
    --pp-pink:#f47bb0; --pp-mint:#4ddcc8; --pp-gold:#f7d266; --pp-green:#8ad97b; --pp-lav:#b8a8f8;
    --card-min:132px; --radius:15px; --radius-sm:10px;
  }

  /* Pastel*Palettes x Hikawa Hina Multi-Layered Backdrop:
     Top/Bottom Polka-Dot Bands + Center 45deg Mint/Pink Candy Diagonal Stripes + 5-Member Ribbon */
  [data-palette="hina"][data-theme="light"] header,
  [data-palette="hina"][data-theme="light"] .bm-strip,
  [data-palette="hina"][data-theme="light"] .sidebar,
  [data-palette="hina"][data-theme="light"] .batch-bar {
    background-color:#ffffff;
    background-image:
      radial-gradient(rgba(238,95,155,.17) 1.5px, transparent 1.7px),
      radial-gradient(rgba(77,220,200,.21) 1.5px, transparent 1.7px);
    background-size:18px 18px;
    background-position:0 0, 9px 9px;
  }
  [data-palette="hina"][data-theme="dark"] header,
  [data-palette="hina"][data-theme="dark"] .bm-strip,
  [data-palette="hina"][data-theme="dark"] .sidebar,
  [data-palette="hina"][data-theme="dark"] .batch-bar {
    background-color:#101e24;
    background-image:
      radial-gradient(rgba(244,123,176,.13) 1.3px, transparent 1.6px),
      radial-gradient(rgba(77,220,200,.16) 1.3px, transparent 1.6px);
    background-size:18px 18px;
    background-position:0 0, 9px 9px;
  }

  /* 5-Member Pastel*Palettes Segmented Ribbon on Top of Header (Aya / Hina / Chisato / Maya / Eve) */
  [data-palette="hina"] header {
    border-top:4px solid transparent;
    border-image:linear-gradient(90deg,
      #ff88b8 0% 20%,
      #4ddcc8 20% 40%,
      #f7d266 40% 60%,
      #8ad97b 60% 80%,
      #b8a8f8 80% 100%) 1;
    border-bottom:1.5px solid rgba(238,95,155,.22);
  }
  [data-palette="hina"] .bm-strip,
  [data-palette="hina"] .status-bar {
    border-bottom:1.5px dashed rgba(50,197,181,.26);
  }
  [data-palette="hina"] .crumb-bar,
  [data-palette="hina"] .fs-toolbar {
    background:var(--glass);
    backdrop-filter:blur(10px);
    -webkit-backdrop-filter:blur(10px);
  }

  /* Center Stage 45deg Diagonal Candy Stripes (Alternating Hina Mint & Pastel*Palettes Pink + Ambient Blooms) */
  [data-palette="hina"][data-theme="light"] body,
  [data-palette="hina"][data-theme="light"] .main-stage {
    background-color:#f6fcfb;
    background-image:
      radial-gradient(circle at 8% 12%, rgba(77,220,200,.18) 0%, transparent 42%),
      radial-gradient(circle at 92% 88%, rgba(255,136,184,.16) 0%, transparent 44%),
      radial-gradient(circle at 88% 16%, rgba(184,168,248,.11) 0%, transparent 35%),
      repeating-linear-gradient(
        -45deg,
        transparent 0px,
        transparent 22px,
        rgba(77,220,200,.115) 22px,
        rgba(77,220,200,.115) 44px,
        transparent 44px,
        transparent 66px,
        rgba(255,142,188,.095) 66px,
        rgba(255,142,188,.095) 88px
      );
    background-attachment:local;
  }
  [data-palette="hina"][data-theme="dark"] body,
  [data-palette="hina"][data-theme="dark"] .main-stage {
    background-color:#0a1418;
    background-image:
      radial-gradient(circle at 10% 14%, rgba(77,220,200,.12) 0%, transparent 44%),
      radial-gradient(circle at 90% 86%, rgba(244,123,176,.10) 0%, transparent 44%),
      radial-gradient(circle at 86% 18%, rgba(184,168,248,.07) 0%, transparent 36%),
      repeating-linear-gradient(
        -45deg,
        transparent 0px,
        transparent 22px,
        rgba(77,220,200,.062) 22px,
        rgba(77,220,200,.062) 44px,
        transparent 44px,
        transparent 66px,
        rgba(244,123,176,.050) 66px,
        rgba(244,123,176,.050) 88px
      );
    background-attachment:local;
  }

  [data-palette="hina"] .space-seg,
  [data-palette="hina"] .mode-switch,
  [data-palette="hina"] .view-btns,
  [data-palette="hina"] .fs-kind-pills {
    border:1.5px solid var(--border);
    box-shadow:0 2px 0 rgba(50,197,181,.08);
  }
  [data-palette="hina"] .seg-btn.active-shoot,
  [data-palette="hina"] .mode-btn.on,
  [data-palette="hina"] .btn.primary {
    box-shadow:0 2.5px 0 rgba(14,142,129,.28);
    font-weight:600;
  }
  [data-palette="hina"][data-theme="dark"] .seg-btn.active-shoot,
  [data-palette="hina"][data-theme="dark"] .mode-btn.on,
  [data-palette="hina"][data-theme="dark"] .btn.primary {
    color:#072422;
  }
  [data-palette="hina"] .seg-btn.active-priv {
    box-shadow:0 2.5px 0 rgba(196,63,119,.28);
  }
  [data-palette="hina"][data-theme="dark"] .seg-btn.active-priv {
    color:#2b0917;
  }
  [data-palette="hina"] .btn,
  [data-palette="hina"] .crumb-item,
  [data-palette="hina"] .bm-chip,
  [data-palette="hina"] .pill,
  [data-palette="hina"] select.ctrl-select {
    border-width:1.5px;
    box-shadow:0 1.5px 0 rgba(50,197,181,.10);
  }
  [data-palette="hina"] .vbtn.on,
  [data-palette="hina"] .fs-kind-btn.on {
    background:var(--bg-elev);
    color:var(--accent-text);
    box-shadow:0 1.5px 0 var(--border);
    font-weight:600;
  }
  [data-palette="hina"] .card,
  [data-palette="hina"] .folder-card {
    border-width:1.5px;
    border-radius:15px;
    box-shadow:0 3px 0 rgba(50,197,181,.20);
  }
  [data-palette="hina"] .card.selected,
  [data-palette="hina"] .folder-card.selected {
    border-color:var(--pp-pink);
    box-shadow:0 0 0 3px rgba(238,95,155,.22), 0 3px 0 rgba(238,95,155,.30);
  }
  [data-palette="hina"] .badge {
    background:rgba(15,44,47,.82);
    border:1px solid rgba(77,220,200,.42);
    color:#b2f7ee;
  }
  [data-palette="hina"] .folder-badge {
    background:rgba(15,44,47,.84);
    border:1px solid rgba(247,210,102,.50);
    color:#fde68a;
  }
  [data-palette="hina"] .fs-mobile-fab {
    background:linear-gradient(135deg, #45d8c5 0%, #2ec4b6 65%, #f076a8 100%);
    color:#ffffff;
    border:2.5px solid #ffffff;
    box-shadow:0 4px 0 rgba(14,142,129,.28), 0 10px 22px rgba(50,197,181,.32);
  }
  [data-palette="hina"] .fs-action-sheet,
  [data-palette="hina"] .modal-box,
  [data-palette="hina"] .fs-ctx-menu {
    border-width:1.5px;
    box-shadow:0 5px 0 rgba(50,197,181,.16), 0 18px 42px rgba(15,44,47,.20);
  }
  [data-palette="hina"] .ico { filter:none; }

  /* Pastel*Palettes Interactive Sidebar Brand Card (Click to Toggle Dark/Light Ripple!) */
  .hina-brand-banner {
    display:none; align-items:center; justify-content:space-between; gap:8px;
    padding:9px 11px; margin-bottom:12px; border-radius:14px; cursor:pointer;
    border:1.5px solid rgba(77,220,200,.40);
    background:
      repeating-linear-gradient(-45deg, transparent 0 10px, rgba(77,220,200,.10) 10px 20px, transparent 20px 30px, rgba(255,142,188,.08) 30px 40px),
      var(--bg-elev);
    box-shadow:0 2.5px 0 rgba(50,197,181,.16);
    transition:transform .14s ease, border-color .14s ease;
  }
  .hina-brand-banner:hover { border-color:var(--pp-pink); transform:translateY(-1px); }
  .hina-brand-banner:active { transform:scale(.98); }
  [data-palette="hina"] .hina-brand-banner { display:flex; }

  /* Header Theme Button Morph: Show Official 6-Petal PasuPare Flower When Hina Skin Is Active */
  .ico-theme-hina { display:none !important; }
  [data-palette="hina"] .ico-theme-default { display:none !important; }
  [data-palette="hina"] .ico-theme-hina { display:inline-block !important; width:23px !important; height:23px !important; }

  /* Functional Back-to-Top Flower Button (Zero Space at Top, Appears Only When Deeply Scrolled!) */
  .hina-top-btn {
    position:fixed; z-index:31;
    left:16px; bottom:max(22px, calc(env(safe-area-inset-bottom) + 16px));
    width:46px; height:46px; border-radius:50%; padding:0;
    background:var(--bg-elev); border:1.5px solid var(--border-strong);
    box-shadow:0 3px 0 rgba(50,197,181,.20), 0 8px 22px rgba(0,0,0,.18);
    display:flex; align-items:center; justify-content:center; cursor:pointer;
    opacity:0; transform:translateY(16px) scale(.86); pointer-events:none;
    transition:opacity .22s ease, transform .24s cubic-bezier(.19,1,.22,1);
  }
  .hina-top-btn.show { opacity:1; transform:translateY(0) scale(1); pointer-events:auto; }
  .hina-top-btn:active { transform:scale(.9); }
  .hina-top-btn.spinning svg { animation:hinaPetalSpin .55s cubic-bezier(.22,1,.36,1); }
  @keyframes hinaPetalSpin { from { transform:rotate(0deg); } to { transform:rotate(180deg); } }
  body.in-select-mode .hina-top-btn { opacity:0 !important; pointer-events:none !important; }
  @media (min-width: 960px) {
    .hina-top-btn { left:auto; right:24px; bottom:24px; }
  }

  /* Zero-Overlap Gallery End-of-List Sign-Off Footer (Hina Skin Only) */
  .hina-gallery-footer {
    display:none; flex-direction:column; align-items:center; justify-content:center;
    gap:6px; padding:18px 16px 28px; opacity:.88; user-select:none;
  }
  [data-palette="hina"] .hina-gallery-footer { display:flex; }

  .hina-five-dots { display:inline-flex; align-items:center; gap:4px; }
  .hina-five-dots i { width:7px; height:7px; border-radius:50%; display:inline-block; }

  .palette-card.featured {
    grid-column:1 / -1;
    border-width:1.5px;
    border-color:rgba(77,220,200,.45);
    background:
      repeating-linear-gradient(-45deg, transparent 0 12px, rgba(77,220,200,.11) 12px 24px, transparent 24px 36px, rgba(255,142,188,.09) 36px 48px),
      var(--bg-elev);
  }

  [data-palette="obsidian"][data-theme="dark"] {
    --bg:#0d0f12; --bg-elev:#14171c; --glass:rgba(19,22,27,.82);
    --surface:#1a1e25; --surface-hover:#222731; --input:#101318;
    --border:rgba(255,255,255,.09); --border-strong:rgba(255,255,255,.16);
    --text:#f1f3f7; --text-sub:#98a2b3; --text-faint:#667085;
    --accent:#3b82f6; --accent-soft:rgba(59,130,246,.16); --accent-text:#93c5fd;
    --priv:#a855f7; --priv-soft:rgba(168,85,247,.16); --priv-text:#d8b4fe;
    --ok:#10b981; --ok-soft:rgba(16,185,129,.15); --ok-text:#6ee7b7;
    --gold:#f59e0b; --gold-soft:rgba(245,158,11,.15); --gold-text:#fcd34d;
    --danger:#ef4444; --danger-soft:rgba(239,68,68,.16);
    --shadow:0 8px 30px rgba(0,0,0,.42);
    --card-min:132px; --radius:12px; --radius-sm:8px;
  }
  [data-palette="obsidian"][data-theme="light"] {
    --bg:#f4f5f7; --bg-elev:#ffffff; --glass:rgba(255,255,255,.84);
    --surface:#ffffff; --surface-hover:#eef1f5; --input:#eef0f4;
    --border:rgba(15,23,42,.08); --border-strong:rgba(15,23,42,.16);
    --text:#111827; --text-sub:#4b5563; --text-faint:#9ca3af;
    --accent:#2563eb; --accent-soft:rgba(37,99,235,.10); --accent-text:#1d4ed8;
    --priv:#7c3aed; --priv-soft:rgba(124,58,237,.10); --priv-text:#6d28d9;
    --ok:#059669; --ok-soft:rgba(5,150,105,.10); --ok-text:#047857;
    --gold:#d97706; --gold-soft:rgba(217,119,6,.12); --gold-text:#b45309;
    --danger:#dc2626; --danger-soft:rgba(220,38,38,.10);
    --shadow:0 8px 28px rgba(15,23,42,.08);
  }

  [data-palette="nordic"][data-theme="dark"] {
    --bg:#0b101b; --bg-elev:#111827; --glass:rgba(15,23,42,.82);
    --surface:#162033; --surface-hover:#1e2b42; --input:#0e1525;
    --border:rgba(148,163,184,.13); --border-strong:rgba(148,163,184,.24);
    --text:#f1f5f9; --text-sub:#94a3b8; --text-faint:#64748b;
    --accent:#6366f1; --accent-soft:rgba(99,102,241,.18); --accent-text:#a5b4fc;
    --priv:#c084fc; --priv-soft:rgba(192,132,252,.16); --priv-text:#e9d5ff;
    --ok:#14b8a6; --ok-soft:rgba(20,184,166,.16); --ok-text:#5eead4;
    --gold:#f59e0b; --gold-soft:rgba(245,158,11,.15); --gold-text:#fcd34d;
    --danger:#f43f5e; --danger-soft:rgba(244,63,94,.16);
    --shadow:0 10px 32px rgba(2,6,23,.55);
  }
  [data-palette="nordic"][data-theme="light"] {
    --bg:#f1f5f9; --bg-elev:#f8fafc; --glass:rgba(248,250,252,.86);
    --surface:#ffffff; --surface-hover:#e2e8f0; --input:#e9eef5;
    --border:rgba(15,23,42,.08); --border-strong:rgba(15,23,42,.16);
    --text:#0f172a; --text-sub:#475569; --text-faint:#94a3b8;
    --accent:#4f46e5; --accent-soft:rgba(79,70,229,.11); --accent-text:#4338ca;
    --priv:#9333ea; --priv-soft:rgba(147,51,234,.10); --priv-text:#7e22ce;
    --ok:#0d9488; --ok-soft:rgba(13,148,136,.10); --ok-text:#0f766e;
    --gold:#d97706; --gold-soft:rgba(217,119,6,.12); --gold-text:#b45309;
    --danger:#e11d48; --danger-soft:rgba(225,29,72,.10);
    --shadow:0 8px 26px rgba(15,23,42,.08);
  }

  [data-palette="gallery"][data-theme="dark"] {
    --bg:#121110; --bg-elev:#1a1816; --glass:rgba(24,22,20,.84);
    --surface:#211e1b; --surface-hover:#2b2723; --input:#161412;
    --border:rgba(245,235,220,.09); --border-strong:rgba(245,235,220,.18);
    --text:#f5f0e8; --text-sub:#a89f94; --text-faint:#756d63;
    --accent:#d99b38; --accent-soft:rgba(217,155,56,.18); --accent-text:#f3c878;
    --priv:#c08497; --priv-soft:rgba(192,132,151,.17); --priv-text:#e6b8c6;
    --ok:#4d9e77; --ok-soft:rgba(77,158,119,.17); --ok-text:#86d4ae;
    --gold:#e8a93e; --gold-soft:rgba(232,169,62,.16); --gold-text:#f7cf7d;
    --danger:#e05a4f; --danger-soft:rgba(224,90,79,.16);
    --shadow:0 10px 32px rgba(0,0,0,.5);
  }
  [data-palette="gallery"][data-theme="light"] {
    --bg:#f6f3ee; --bg-elev:#fbf9f6; --glass:rgba(251,249,246,.86);
    --surface:#ffffff; --surface-hover:#efe9e0; --input:#ede8df;
    --border:rgba(60,48,36,.09); --border-strong:rgba(60,48,36,.18);
    --text:#1f1b16; --text-sub:#5e5449; --text-faint:#9c9082;
    --accent:#b57614; --accent-soft:rgba(181,118,20,.12); --accent-text:#925d0b;
    --priv:#9d4c68; --priv-soft:rgba(157,76,104,.11); --priv-text:#833a54;
    --ok:#2f7d57; --ok-soft:rgba(47,125,87,.11); --ok-text:#236344;
    --gold:#c27d0e; --gold-soft:rgba(194,125,14,.12); --gold-text:#9a6108;
    --danger:#c94238; --danger-soft:rgba(201,66,56,.10);
    --shadow:0 8px 26px rgba(60,48,36,.08);
  }

  [data-palette="emerald"][data-theme="dark"] {
    --bg:#0a110f; --bg-elev:#101a17; --glass:rgba(14,24,21,.84);
    --surface:#15231f; --surface-hover:#1d302a; --input:#0d1714;
    --border:rgba(167,243,208,.09); --border-strong:rgba(167,243,208,.18);
    --text:#ecf7f3; --text-sub:#8fb0a5; --text-faint:#5d7c72;
    --accent:#10b981; --accent-soft:rgba(16,185,129,.18); --accent-text:#6ee7b7;
    --priv:#8b5cf6; --priv-soft:rgba(139,92,246,.17); --priv-text:#c4b5fd;
    --ok:#22c55e; --ok-soft:rgba(34,197,94,.16); --ok-text:#86efac;
    --gold:#f59e0b; --gold-soft:rgba(245,158,11,.15); --gold-text:#fcd34d;
    --danger:#f43f5e; --danger-soft:rgba(244,63,94,.16);
    --shadow:0 10px 32px rgba(0,12,8,.5);
  }
  [data-palette="emerald"][data-theme="light"] {
    --bg:#f0f6f4; --bg-elev:#f7fbf9; --glass:rgba(247,251,249,.86);
    --surface:#ffffff; --surface-hover:#e2efe9; --input:#e5f0eb;
    --border:rgba(6,78,59,.09); --border-strong:rgba(6,78,59,.18);
    --text:#0b221c; --text-sub:#3f6258; --text-faint:#7d9c93;
    --accent:#059669; --accent-soft:rgba(5,150,105,.12); --accent-text:#047857;
    --priv:#7c3aed; --priv-soft:rgba(124,58,237,.10); --priv-text:#6d28d9;
    --ok:#16a34a; --ok-soft:rgba(22,163,74,.10); --ok-text:#15803d;
    --gold:#d97706; --gold-soft:rgba(217,119,6,.12); --gold-text:#b45309;
    --danger:#dc2626; --danger-soft:rgba(220,38,38,.10);
    --shadow:0 8px 26px rgba(6,78,59,.08);
  }

  * { box-sizing:border-box; margin:0; padding:0; -webkit-tap-highlight-color:transparent; }
  html, body {
    height:100%; max-width:100vw; overflow-x:clip;
    background:var(--bg); color:var(--text);
    font-family:"MiSans","MiLanPro","OPPOSans","HarmonyOS Sans SC","PingFang SC",-apple-system,BlinkMacSystemFont,"Microsoft YaHei",sans-serif;
    font-feature-settings:"tnum" 1;
    -webkit-font-smoothing:antialiased;
    -webkit-overflow-scrolling:touch;
    overscroll-behavior-y:auto;
  }

  /* Classic Google Material Origami SVG Icon Styling */
  .ico {
    width:18px; height:18px; display:inline-block; vertical-align:middle; flex-shrink:0;
    filter:drop-shadow(0 1.5px 1.8px rgba(0,0,0,.28));
  }
  .btn.icon-only .ico, .lb-btn.icon-only .ico { width:20px; height:20px; }
  .ico-sm { width:15px; height:15px; }

  /* View Transitions API: Circular Ripple Reveal (Zero Full-Screen Flash) */
  ::view-transition-old(root),
  ::view-transition-new(root) {
    animation:none;
    mix-blend-mode:normal;
  }
  ::view-transition-old(root) { z-index:1; }
  ::view-transition-new(root) { z-index:9999; }

  /* Custom subtle scrollbars */
  ::-webkit-scrollbar { width:6px; height:6px; }
  ::-webkit-scrollbar-track { background:transparent; }
  ::-webkit-scrollbar-thumb { background:var(--border-strong); border-radius:99px; }

  /* ================= HEADER (CONCENTRIC PILL GEOMETRY & PWA CUTOUT SAFE) ================= */
  header {
    position:sticky; top:0; z-index:30; width:100%; max-width:100vw;
    background:var(--bg-elev);
    transform:translateZ(0); will-change:transform;
    border-bottom:1px solid var(--border);
    padding:max(10px, env(safe-area-inset-top)) max(14px, env(safe-area-inset-right)) 10px max(14px, env(safe-area-inset-left));
    display:flex; flex-direction:column; gap:9px;
  }
  /* Guarantee safe clearance below mobile top punch-hole camera in installed PWA mode */
  @media (max-width: 959px) and (display-mode: standalone),
         (max-width: 959px) and (display-mode: fullscreen) {
    header {
      padding-top:max(42px, calc(env(safe-area-inset-top) + 12px));
      padding-left:max(16px, env(safe-area-inset-left));
      padding-right:max(16px, env(safe-area-inset-right));
    }
    .lb-topbar, .cmp-topbar {
      padding-top:max(42px, calc(env(safe-area-inset-top) + 12px));
    }
  }
  .header-row { display:flex; gap:7px; align-items:center; width:100%; min-width:0; }
  .space-seg {
    display:inline-flex; background:var(--input); border:1px solid var(--border);
    border-radius:999px; padding:3px; gap:2px; flex-shrink:0;
  }
  .seg-btn {
    background:transparent; color:var(--text-sub); border:none;
    border-radius:999px; min-height:36px; padding:7px 12px; font-size:13.5px; font-weight:600;
    cursor:pointer; white-space:nowrap;
    transition:transform 140ms var(--ease-out), background-color 160ms var(--ease-out), color 160ms var(--ease-out), box-shadow 160ms var(--ease-out);
    display:inline-flex; align-items:center; gap:4px;
  }
  .seg-btn:active { transform:scale(.97); }
  .seg-btn.active-shoot { background:var(--accent); color:#fff; box-shadow:0 2px 10px rgba(0,0,0,.22); }
  .seg-btn.active-priv { background:var(--priv); color:#fff; box-shadow:0 2px 10px rgba(0,0,0,.22); }

  .search-wrap { position:relative; flex:1; min-width:0; }
  .search-input {
    width:100%; min-width:0; min-height:40px; background:var(--input); border:1px solid var(--border);
    color:var(--text); border-radius:999px; padding:8px 14px; font-size:14px;
    outline:none; transition:border-color 160ms var(--ease-out), box-shadow 160ms var(--ease-out);
  }
  .search-input:focus { border-color:var(--accent); box-shadow:0 0 0 3px var(--accent-soft); }

  .btn {
    background:var(--surface); color:var(--text); border:1px solid var(--border);
    border-radius:999px; min-height:38px; padding:8px 13px; font-size:13.5px; font-weight:500;
    cursor:pointer; white-space:nowrap; flex-shrink:0;
    display:inline-flex; align-items:center; justify-content:center; gap:5px;
    transition:transform 140ms var(--ease-out), background-color 150ms var(--ease-out), border-color 150ms var(--ease-out), color 150ms var(--ease-out);
  }
  @media (hover: hover) and (pointer: fine) {
    .btn:hover { background:var(--surface-hover); border-color:var(--border-strong); }
  }
  .btn:active { transform:scale(.97); }
  .btn.primary { background:var(--accent); border-color:var(--accent); color:#fff; }
  .btn.primary:hover { filter:brightness(1.08); }
  .btn.active { background:var(--accent-soft); border-color:var(--accent); color:var(--accent-text); }
  .btn.folder-active { background:var(--ok-soft); border-color:var(--ok); color:var(--ok-text); }
  .btn.gold { background:var(--gold-soft); border-color:var(--gold); color:var(--gold-text); }
  .btn.danger { background:var(--danger-soft); border-color:var(--danger); color:var(--danger); }
  .btn.danger:hover { background:var(--danger); color:#fff; }
  .btn.icon-only {
    width:38px; height:38px; min-height:38px; padding:0;
    border-radius:50%; font-size:16px; line-height:1;
  }

  /* Narrow screen safeguard (<= 380px logical width) */
  @media (max-width: 380px) {
    .seg-btn { padding:6px 9px; font-size:12.5px; min-height:34px; }
    .btn { padding:7px 10px; font-size:12.5px; min-height:36px; }
    .btn.icon-only { width:36px; height:36px; min-height:36px; font-size:15px; }
  }

  /* ================= MOBILE & DESKTOP QUICK BOOKMARKS STRIP ================= */
  .bm-strip {
    display:flex; flex-wrap:wrap; align-items:center; gap:7px; width:100%; max-width:100vw;
    padding:8px max(14px, env(safe-area-inset-left)); background:var(--bg-elev); border-bottom:1px solid var(--border);
  }
  .bm-strip-label { font-size:12px; color:var(--text-faint); white-space:nowrap; font-weight:600; flex-shrink:0; }
  .bm-chip {
    display:inline-flex; align-items:center; gap:5px; max-width:calc(100% - 12px); min-height:32px;
    padding:5px 12px; border-radius:999px; font-size:12.5px; font-weight:500;
    background:var(--surface); border:1px solid var(--border); color:var(--text);
    cursor:pointer; min-width:0;
    transition:transform 140ms var(--ease-out), border-color 150ms var(--ease-out), background-color 150ms var(--ease-out);
  }
  .bm-chip:active { transform:scale(.97); }
  .bm-chip-text { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; max-width:200px; }
  @media (hover: hover) and (pointer: fine) {
    .bm-chip:hover { border-color:var(--gold); background:var(--gold-soft); color:var(--gold-text); }
  }
  .bm-chip.active { border-color:var(--gold); background:var(--gold-soft); color:var(--gold-text); }
  .bm-chip .bm-x { font-size:14px; color:var(--text-faint); margin-left:2px; padding:0 3px; flex-shrink:0; }
  .bm-chip .bm-x:hover { color:var(--danger); }
  .bm-add-chip {
    flex-shrink:0; min-height:32px; padding:5px 12px; border-radius:999px; font-size:12.5px; font-weight:600;
    background:var(--gold-soft); border:1px dashed var(--gold); color:var(--gold-text);
    cursor:pointer; white-space:nowrap;
    transition:transform 140ms var(--ease-out);
  }
  .bm-add-chip:active { transform:scale(.97); }

  /* ================= WORKSPACE SHELL ================= */
  .workspace { display:flex; flex-direction:column; }
  .sidebar {
    background:var(--bg-elev); border-bottom:1px solid var(--border);
    padding:12px; max-height:52vh; overflow-y:auto;
  }
  .sidebar.mobile-collapsed { display:none; }
  .sidebar-head { display:flex; justify-content:space-between; align-items:center; margin-bottom:9px; }
  .sidebar-head h4 { font-size:11.5px; color:var(--text-sub); letter-spacing:.4px; font-weight:600; text-transform:uppercase; }

  .ns-group { margin-bottom:14px; }
  .ns-title { font-size:11px; color:var(--text-faint); margin-bottom:6px; text-transform:uppercase; letter-spacing:.6px; font-weight:700; }
  .pills { display:flex; flex-wrap:wrap; gap:5px; }
  .pill {
    font-size:13px; min-height:32px; padding:5px 12px; border-radius:999px;
    background:var(--surface); border:1px solid var(--border); color:var(--text);
    cursor:pointer; user-select:none;
    transition:transform 130ms var(--ease-out), background-color 120ms ease, border-color 120ms ease;
    display:inline-flex; align-items:center;
  }
  .pill:active { transform:scale(.97); }
  @media (hover: hover) and (pointer: fine) {
    .pill:hover { border-color:var(--border-strong); background:var(--surface-hover); }
  }
  .pill.inc { background:var(--accent); border-color:var(--accent); color:#fff; }
  .pill.exc { background:var(--danger); border-color:var(--danger); color:#fff; text-decoration:line-through; }

  /* Collapsible Multi-level Time Tree (Smooth CSS Grid Accordion) */
  .time-tree { display:flex; flex-direction:column; gap:5px; }
  .time-year-node { border:1px solid var(--border); border-radius:10px; background:var(--surface); padding:5px 8px; }
  .time-year-row { display:flex; align-items:center; gap:6px; }
  .tree-arrow {
    width:22px; height:22px; display:inline-flex; align-items:center; justify-content:center;
    border-radius:6px; color:var(--text-sub); cursor:pointer; font-size:12px; user-select:none;
    transition:transform 200ms var(--ease-out), background-color 140ms ease, color 140ms ease;
  }
  .tree-arrow.open { transform:rotate(90deg); color:var(--accent-text); }
  .tree-arrow:hover { background:var(--surface-hover); color:var(--text); }
  .time-months-wrap {
    display:grid; grid-template-rows:0fr; opacity:0;
    transition:grid-template-rows 220ms var(--ease-out), opacity 180ms var(--ease-out);
  }
  .time-months-wrap.open { grid-template-rows:1fr; opacity:1; }
  .time-months-inner { overflow:hidden; }
  .time-months { display:flex; flex-wrap:wrap; gap:5px; padding:7px 0 3px 24px; }

  .bm-box-desktop { display:none; margin-bottom:14px; padding-bottom:12px; border-bottom:1px solid var(--border); }
  .bm-item {
    display:flex; align-items:center; justify-content:space-between; gap:6px;
    padding:6px 9px; border-radius:9px; background:var(--surface); border:1px solid var(--border);
    margin-top:5px; font-size:12px; cursor:pointer; transition:all .14s;
  }
  .bm-item:hover { background:var(--surface-hover); border-color:var(--gold); }
  .bm-del { color:var(--text-faint); padding:0 4px; font-size:14px; }
  .bm-del:hover { color:var(--danger); }

  /* ================= MAIN STAGE ================= */
  .main-stage { flex:1; min-width:0; width:100%; padding-bottom:90px; }
  .active-folders-bar {
    display:none; flex-wrap:wrap; gap:6px; align-items:center; width:100%;
    padding:7px 10px; background:var(--ok-soft); border-bottom:1px solid var(--border); font-size:12px;
  }
  .active-folders-bar.show { display:flex; }
  .f-chip {
    background:var(--surface); border:1px solid var(--ok); color:var(--ok-text);
    min-height:32px; padding:5px 12px; border-radius:999px; font-size:12.5px; cursor:pointer; font-weight:500;
    max-width:100%; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
    display:inline-flex; align-items:center;
  }

  .status-bar {
    display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;
    padding:9px max(14px, env(safe-area-inset-left)); font-size:12.5px; color:var(--text-sub);
    border-bottom:1px solid var(--border); background:var(--bg-elev);
    position:relative; z-index:10;
  }
  .view-toolbar { display:flex; align-items:center; gap:7px; flex-wrap:wrap; }
  select.ctrl-select {
    background:var(--surface); color:var(--text); border:1px solid var(--border);
    border-radius:999px; min-height:34px; padding:5px 12px; font-size:12.5px; cursor:pointer; outline:none;
  }
  .view-btns { display:inline-flex; background:var(--input); border:1px solid var(--border); border-radius:999px; padding:3px; gap:2px; }
  .vbtn {
    background:transparent; color:var(--text-sub); border:none;
    border-radius:999px; min-height:28px; padding:4px 10px; font-size:12px; font-weight:500; cursor:pointer;
  }
  .vbtn.on { background:var(--surface); color:var(--text); box-shadow:0 1px 4px rgba(0,0,0,.18); }

  /* ================= FOLDER TREE VIEW (BREADCRUMBS + SUBFOLDER COVER CARDS) ================= */
  .mode-switch {
    display:inline-flex; background:var(--input); border:1px solid var(--border);
    border-radius:999px; padding:3px; gap:2px; flex-shrink:0;
  }
  .mode-btn {
    background:transparent; color:var(--text-sub); border:none; border-radius:999px;
    min-height:28px; padding:4px 10px; font-size:12px; font-weight:600; cursor:pointer;
    display:inline-flex; align-items:center; gap:4px; white-space:nowrap;
    transition:transform 140ms var(--ease-out), background-color 160ms var(--ease-out), color 160ms var(--ease-out);
  }
  .mode-btn:active { transform:scale(.97); }
  .mode-btn.on { background:var(--accent); color:#fff; box-shadow:0 2px 8px rgba(0,0,0,.18); }

  .crumb-bar {
    display:none; align-items:center; gap:5px; flex-wrap:wrap; width:100%;
    padding:8px max(14px, env(safe-area-inset-left));
    background:var(--bg-elev); border-bottom:1px solid var(--border); font-size:12.5px;
  }
  .crumb-bar.show { display:flex; }
  .crumb-item {
    background:var(--surface); border:1px solid var(--border); color:var(--text);
    border-radius:999px; padding:4px 11px; font-size:12px; font-weight:500;
    cursor:pointer; max-width:200px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
    transition:transform 140ms var(--ease-out), border-color 150ms var(--ease-out), color 150ms var(--ease-out);
  }
  .crumb-item:active { transform:scale(.97); }
  @media (hover: hover) and (pointer: fine) {
    .crumb-item:hover { border-color:var(--accent); color:var(--accent-text); }
  }
  .crumb-item.curr { background:var(--accent-soft); border-color:var(--accent); color:var(--accent-text); font-weight:600; }
  .crumb-sep { color:var(--text-faint); font-size:13px; user-select:none; }

  .section-divider {
    padding:10px 14px 2px; font-size:11.5px; font-weight:700; color:var(--text-faint);
    text-transform:uppercase; letter-spacing:.5px; display:flex; align-items:center; gap:6px;
  }
  .folder-card {
    background:var(--surface); border:1px solid var(--border); border-radius:var(--radius);
    overflow:hidden; cursor:pointer; position:relative;
    contain:layout style paint; content-visibility:auto; contain-intrinsic-size:160px 180px;
  }
  .folder-card:active { transform:scale(.97); }
  @media (hover: hover) and (pointer: fine) {
    .folder-card { transition:transform .16s ease, box-shadow .16s ease, border-color .16s ease; }
    .folder-card:hover { transform:translateY(-2px); box-shadow:var(--shadow); border-color:var(--gold); }
  }
  .folder-card .thumb-wrap { background:var(--input); }
  .folder-card-icon-empty {
    width:100%; height:100%; display:flex; align-items:center; justify-content:center;
    background:linear-gradient(135deg, var(--surface), var(--input));
  }
  .folder-card-icon-empty svg { width:44px; height:44px; }
  .folder-badge {
    position:absolute; top:7px; left:7px;
    background:rgba(12,14,18,.74); color:#fcd34d;
    padding:2px 7px; border-radius:6px; font-size:10.5px; font-weight:600;
    display:inline-flex; align-items:center; gap:3px;
  }

  /* ================= GALLERY GRID (120Hz GPU COMPOSITOR OPTIMIZED) ================= */
  .grid {
    display:grid; grid-template-columns:repeat(auto-fill, minmax(var(--card-min), 1fr));
    gap:10px; padding:12px 14px;
    contain:layout style;
  }
  .card {
    background:var(--surface); border:1px solid var(--border); border-radius:var(--radius);
    overflow:hidden; cursor:pointer; position:relative;
    contain:layout style paint;
    content-visibility:auto;
    contain-intrinsic-size:180px 210px;
    transition:transform 140ms var(--ease-out);
  }
  .card:active { transform:scale(.982); }
  .card.selected { border:2px solid var(--accent); box-shadow:0 0 0 3px var(--accent-soft); }
  .thumb-wrap {
    width:100%; aspect-ratio:4/3; background:var(--input);
    display:flex; align-items:center; justify-content:center; overflow:hidden; position:relative;
  }
  .thumb-wrap img { width:100%; height:100%; object-fit:cover; display:block; }
  @media (hover: hover) and (pointer: fine) {
    .card { transition:transform .16s ease, box-shadow .16s ease, border-color .16s ease; }
    .card:hover { transform:translateY(-2px); box-shadow:var(--shadow); border-color:var(--border-strong); }
    .thumb-wrap img { transition:transform .24s ease; }
    .card:hover .thumb-wrap img { transform:scale(1.03); }
  }
  .badge {
    position:absolute; top:7px; left:7px; font-size:10px; font-weight:600; letter-spacing:.3px;
    background:rgba(12,14,18,.72); color:#fff;
    padding:2px 7px; border-radius:6px; text-transform:uppercase;
  }
  .cal-badge {
    position:absolute; top:7px; right:7px; font-size:10px; font-weight:600;
    background:rgba(217,119,6,.88); color:#fff; padding:2px 6px; border-radius:6px;
  }
  .meta { padding:8px 10px; }
  .fname { font-size:12.5px; font-weight:500; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; color:var(--text); }
  .sub { font-size:11px; color:var(--text-sub); margin-top:3px; display:flex; justify-content:space-between; align-items:center; }

  /* Details Table View */
  .details-table { width:100%; border-collapse:collapse; font-size:12.5px; }
  .details-table th {
    text-align:left; padding:9px 12px; color:var(--text-sub); font-weight:600;
    border-bottom:1px solid var(--border); background:var(--bg-elev); position:sticky; top:43px; z-index:5;
  }
  .details-table td { padding:7px 12px; border-bottom:1px solid var(--border); vertical-align:middle; }
  .details-table tr { cursor:pointer; content-visibility:auto; contain-intrinsic-size:auto 49px; }
  .details-table tr:hover { background:var(--surface-hover); }
  .details-table tr.selected { background:var(--accent-soft); }
  .list-thumb { width:46px; height:34px; object-fit:cover; border-radius:6px; background:var(--input); display:block; }

  .load-more-wrap { text-align:center; padding:14px 0 28px; }

  /* ================= BATCH BAR (SPATIAL EDGE SLIDE) ================= */
  .batch-bar {
    position:fixed; bottom:0; left:0; right:0; background:var(--glass);
    backdrop-filter:blur(18px); border-top:1px solid var(--border);
    padding:10px 14px; display:flex; gap:8px; align-items:center; z-index:35; flex-wrap:wrap;
    visibility:hidden; opacity:0; pointer-events:none;
    transform:translate3d(0, 100%, 0);
    transition:transform 220ms var(--ease-drawer), opacity 180ms var(--ease-out), visibility 0s linear 220ms;
  }
  .batch-bar.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transform:translate3d(0, 0, 0);
    transition:transform 260ms var(--ease-drawer), opacity 200ms var(--ease-out), visibility 0s linear 0s;
  }
  .batch-bar input { flex:1; min-width:150px; }

  /* ================= MODALS (INTERRUPTIBLE GPU RETARGETING) ================= */
  .modal {
    position:fixed; inset:0; background:rgba(0,0,0,.62); backdrop-filter:blur(6px);
    z-index:60; display:flex; align-items:center; justify-content:center; padding:14px;
    visibility:hidden; opacity:0; pointer-events:none;
    transition:opacity 190ms var(--ease-out), visibility 0s linear 190ms;
  }
  .modal.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transition:opacity 220ms var(--ease-out), visibility 0s linear 0s;
  }
  .modal-box {
    background:var(--bg-elev); border:1px solid var(--border-strong); border-radius:22px;
    max-width:600px; width:100%; max-height:88vh; overflow-y:auto; padding:18px;
    box-shadow:var(--shadow);
    transform:translate3d(0, 8px, 0) scale(0.96); opacity:0;
    transition:transform 190ms var(--ease-out), opacity 170ms var(--ease-out);
    will-change:transform, opacity;
  }
  .modal.show .modal-box {
    transform:translate3d(0, 0, 0) scale(1); opacity:1;
    transition:transform 240ms var(--ease-out), opacity 200ms var(--ease-out);
  }

  /* Hold-to-Confirm clip-path Guard for Irreversible Permanent Delete */
  .hold-confirm-btn {
    position:relative; overflow:hidden; user-select:none; -webkit-user-select:none;
    touch-action:none;
  }
  .hold-confirm-btn .hold-fill {
    position:absolute; inset:0; background:#b91c1c; color:#ffffff;
    display:inline-flex; align-items:center; justify-content:center; gap:5px;
    font-weight:600; pointer-events:none;
    clip-path:inset(0 100% 0 0);
    transition:clip-path 200ms var(--ease-out);
  }
  .hold-confirm-btn.holding { transform:scale(.97); border-color:#b91c1c; }
  .hold-confirm-btn.holding .hold-fill {
    clip-path:inset(0 0 0 0);
    transition:clip-path 1400ms linear;
  }
  .hold-hint {
    font-size:11.5px; color:var(--danger); margin-top:-6px; margin-bottom:10px;
    min-height:16px; opacity:0; transform:translateY(-3px);
    transition:opacity 180ms var(--ease-out), transform 180ms var(--ease-out);
  }
  .hold-hint.show { opacity:1; transform:translateY(0); }
  .folder-list {
    max-height:50vh; overflow-y:auto; border:1px solid var(--border);
    border-radius:10px; background:var(--input); margin:10px 0;
  }
  .folder-row {
    display:flex; align-items:center; gap:6px; padding:8px 10px;
    border-bottom:1px solid var(--border); font-size:12.5px; cursor:pointer; min-width:0;
  }
  .folder-row:hover { background:var(--surface-hover); }
  .folder-row input { width:16px; height:16px; accent-color:var(--ok); flex-shrink:0; }
  .ft-toggle {
    width:22px; height:22px; border-radius:6px; flex-shrink:0;
    display:inline-flex; align-items:center; justify-content:center;
    color:var(--text-sub); font-size:12px; user-select:none;
  }
  .ft-toggle:hover { background:var(--surface-hover); color:var(--text); }
  .ft-toggle.leaf { visibility:hidden; pointer-events:none; }
  .folder-path { flex:1; min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; color:var(--text); }
  .folder-subcnt { font-size:10.5px; color:var(--text-faint); background:var(--surface); border:1px solid var(--border); padding:1px 5px; border-radius:99px; flex-shrink:0; }
  .folder-cnt { color:var(--text-sub); font-size:11.5px; white-space:nowrap; flex-shrink:0; }

  /* Theme Palette Cards */
  .theme-grid { display:grid; grid-template-columns:1fr 1fr; gap:10px; margin:12px 0; }
  .palette-card {
    border:1.5px solid var(--border); border-radius:12px; padding:11px;
    background:var(--surface); cursor:pointer; text-align:left;
    transition:transform 140ms var(--ease-out), border-color 150ms var(--ease-out), background-color 150ms var(--ease-out);
  }
  .palette-card:active { transform:scale(.97); }
  @media (hover: hover) and (pointer: fine) {
    .palette-card:hover { border-color:var(--border-strong); }
  }
  .palette-card.active { border-color:var(--accent); background:var(--accent-soft); }
  .swatch-row { display:flex; gap:5px; margin-bottom:7px; }
  .swatch { width:18px; height:18px; border-radius:99px; border:1px solid rgba(128,128,128,.3); }
  .mode-seg { display:grid; grid-template-columns:1fr 1fr 1fr; gap:6px; margin-bottom:14px; }

  /* ================= FULLSCREEN SWIPEABLE LIGHTBOX (APPLE PHOTOS / IMMICH GRADE) ================= */
  .lb-root {
    position:fixed; inset:0; z-index:100; background:rgba(0,0,0,var(--lb-bg-op, 1));
    display:none; flex-direction:column; touch-action:none; user-select:none;
    overscroll-behavior:contain;
    transition:background-color .28s cubic-bezier(.19,1,.22,1);
  }
  .lb-root.show { display:flex; }
  .lb-root.lb-no-bg-trans { transition:none; }

  /* Shared-Element Hero Flying Layer (120Hz Uniform-Scale + Clip-Path FLIP, Zero Distortion) */
  .lb-hero-fly {
    position:fixed; z-index:130; pointer-events:none;
    object-fit:contain; will-change:transform, clip-path, opacity;
    transform-origin:center center;
  }
  /* Fallback CSS full-UI landscape mode when screen.orientation.lock is unavailable */
  .lb-root.lb-landscape-css {
    inset:auto; top:50%; left:50%;
    width:100dvh; height:100vw;
    transform:translate(-50%, -50%) rotate(90deg);
    transform-origin:center center;
  }
  .lb-root.lb-landscape-css .lb-topbar {
    padding-top:12px;
    padding-left:max(44px, env(safe-area-inset-top));
    padding-right:max(18px, env(safe-area-inset-bottom));
  }
  .lb-root.lb-landscape-css .lb-bottombar {
    padding-bottom:12px;
    padding-left:max(44px, env(safe-area-inset-top));
    padding-right:max(18px, env(safe-area-inset-bottom));
  }
  .lb-topbar {
    position:absolute; top:0; left:0; right:0; z-index:105;
    padding:max(14px, env(safe-area-inset-top)) 16px 12px;
    background:linear-gradient(to bottom, rgba(0,0,0,.78), transparent);
    display:flex; align-items:center; justify-content:space-between; gap:10px;
    color:#fff; transition:opacity .22s ease, transform .22s ease;
  }
  .lb-bottombar {
    position:absolute; bottom:0; left:0; right:0; z-index:105;
    padding:14px 14px max(16px, env(safe-area-inset-bottom));
    background:linear-gradient(to top, rgba(0,0,0,.84), transparent);
    display:flex; align-items:center; justify-content:center; gap:10px; flex-wrap:wrap;
    color:#fff; transition:opacity .22s ease, transform .22s ease;
  }
  .lb-root.hud-hidden .lb-topbar { opacity:0; pointer-events:none; transform:translateY(-12px); }
  .lb-root.hud-hidden .lb-bottombar { opacity:0; pointer-events:none; transform:translateY(12px); }

  .lb-btn {
    background:rgba(255,255,255,.14); backdrop-filter:blur(14px);
    -webkit-backdrop-filter:blur(14px);
    border:1px solid rgba(255,255,255,.20); color:#fff;
    border-radius:999px; min-height:38px; padding:7px 12px; font-size:12.5px; font-weight:500;
    cursor:pointer; display:inline-flex; align-items:center; justify-content:center; gap:5px;
    text-decoration:none; transition:background .15s, border-color .15s, transform .12s;
  }
  .lb-btn:hover { background:rgba(255,255,255,.25); }
  .lb-btn:active { transform:scale(.95); }
  .lb-btn.icon-only { width:38px; height:38px; min-height:38px; padding:0; border-radius:50%; }
  .lb-btn.active { background:rgba(59,130,246,.42); border-color:rgba(147,197,253,.7); }
  .lb-title-wrap { flex:1; min-width:0; }
  .lb-title { font-size:14.5px; font-weight:600; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
  .lb-sub { font-size:11.5px; color:rgba(255,255,255,.74); margin-top:2px; }

  /* 3-Slot 120Hz Swiper Music-Player Card Stack Stage */
  .lb-stage {
    flex:1; width:100%; height:100%; position:relative; overflow:hidden;
    perspective:1200px; contain:strict;
  }
  .lb-track {
    position:relative; width:100%; height:100%;
  }
  .lb-slide {
    position:absolute; top:0; left:0; width:100%; height:100%;
    display:flex; align-items:center; justify-content:center;
    overflow:hidden; will-change:transform, opacity;
    backface-visibility:hidden; -webkit-backface-visibility:hidden;
  }
  .lb-slide.prev { z-index:1; transform:translate3d(-10%, 26px, 0) scale(.82) rotate(-2deg); opacity:0; pointer-events:none; }
  .lb-slide.next { z-index:1; transform:translate3d(10%, 26px, 0) scale(.82) rotate(2deg); opacity:0; pointer-events:none; }
  .lb-slide.curr { z-index:3; transform:translate3d(0, 0, 0) scale(1) rotate(0deg); opacity:1; }

  /* Tightly aspect-fitted photo frame: guarantees BOTH pixel-aligned thumb/HD overlap AND true visible rounded card corners! */
  .lb-photo-frame {
    position:relative; overflow:hidden; flex-shrink:0;
    border-radius:var(--card-r, 0px);
    box-shadow:0 22px 54px rgba(0,0,0,var(--card-sh, 0));
    transition:border-radius .28s cubic-bezier(.16,1,.3,1), box-shadow .28s ease;
    will-change:transform, border-radius;
    transform-origin:center center;
  }
  .lb-slide.is-dragging .lb-photo-frame { transition:none; }

  .lb-rot-wrap {
    display:flex; align-items:center; justify-content:center;
    width:100%; height:100%; position:relative;
    transition:transform .28s cubic-bezier(.22,1,.36,1);
    will-change:transform;
  }
  .lb-media {
    width:100%; height:100%; display:block;
    object-fit:cover;
    pointer-events:none; will-change:opacity;
  }
  .lb-media.lb-hd-overlay {
    position:absolute; inset:0; opacity:0;
    transition:opacity .24s ease;
  }
  .lb-media.lb-hd-overlay.loaded { opacity:1; }
  .lb-video-poster-wrap {
    position:relative; width:100%; height:100%;
    display:flex; align-items:center; justify-content:center;
  }
  .lb-play-fab {
    position:absolute; z-index:4; width:74px; height:74px; border-radius:50%;
    background:rgba(15,18,24,.72); backdrop-filter:blur(12px);
    -webkit-backdrop-filter:blur(12px);
    border:1.5px solid rgba(255,255,255,.35);
    display:flex; align-items:center; justify-content:center;
    cursor:pointer; box-shadow:0 14px 36px rgba(0,0,0,.55);
    transition:transform .16s ease, background .16s ease;
  }
  .lb-play-fab:active { transform:scale(.92); }
  .lb-play-fab svg { width:36px; height:36px; margin-left:3px; }
  .lb-video {
    max-width:100%; max-height:84%; width:auto; height:auto;
    border-radius:10px; background:#000;
  }
  .lb-seek-hud {
    position:absolute; top:50%; left:50%; transform:translate(-50%, -50%);
    z-index:109; background:rgba(12,14,18,.86); backdrop-filter:blur(12px);
    border:1px solid rgba(255,255,255,.22); border-radius:14px;
    padding:10px 18px; color:#fff; font-size:15px; font-weight:600;
    pointer-events:none; display:none; text-align:center;
  }
  .lb-seek-hud.show { display:block; }

  /* Slideshow Animations */
  @keyframes ssFadeIn { from { opacity:0; } to { opacity:1; } }
  @keyframes ssKenBurns {
    0% { opacity:0; transform:scale(1.0); }
    12% { opacity:1; transform:scale(1.02); }
    100% { opacity:1; transform:scale(1.11); }
  }
  @keyframes ssFlipIn {
    0% { opacity:0; transform:rotateY(-72deg) scale(.92); }
    100% { opacity:1; transform:rotateY(0deg) scale(1); }
  }
  .lb-anim-fade { animation:ssFadeIn .55s ease both; }
  .lb-anim-kenburns { animation:ssKenBurns var(--ss-dur, 4s) ease-out both; }
  .lb-anim-flip { animation:ssFlipIn .55s cubic-bezier(.22,1,.36,1) both; }

  /* Subtle Slideshow Progress Line */
  .lb-ss-progress {
    position:absolute; left:0; right:0; bottom:0; height:3px; z-index:106;
    background:rgba(255,255,255,.15); display:none; overflow:hidden;
  }
  .lb-ss-progress.show { display:block; }
  .lb-ss-bar {
    height:100%; width:0%; background:linear-gradient(90deg, #60a5fa, #fbbf24);
  }
  .lb-toast {
    position:absolute; top:max(96px, calc(env(safe-area-inset-top) + 64px)); left:50%;
    transform:translateX(-50%); z-index:108;
    background:rgba(20,22,28,.86); backdrop-filter:blur(12px); color:#fff;
    border:1px solid rgba(255,255,255,.16); border-radius:999px;
    padding:6px 14px; font-size:12.5px; font-weight:500; pointer-events:none;
    opacity:0; transition:opacity .2s ease;
  }
  .lb-toast.show { opacity:1; }
  .lb-rate-strip {
    display:flex; align-items:center; justify-content:center; gap:4px;
    background:rgba(20,22,28,.62); backdrop-filter:blur(12px);
    border:1px solid rgba(255,255,255,.16); border-radius:999px;
    padding:4px 10px; margin-bottom:6px;
  }
  .lb-rate-btn {
    background:transparent; border:none; color:rgba(255,255,255,.45);
    font-size:19px; line-height:1; padding:3px 5px; cursor:pointer;
    transition:transform .12s, color .12s;
  }
  .lb-rate-btn.lit { color:#fbbf24; }
  .lb-rate-btn.zero { font-size:11.5px; color:rgba(255,255,255,.7); padding:3px 7px; border-right:1px solid rgba(255,255,255,.18); margin-right:2px; }
  .lb-rate-btn:active { transform:scale(1.2); }

  /* ================= COMPARE VIEW (MOBILE TOP/BOTTOM, DESKTOP LEFT/RIGHT) ================= */
  .cmp-root {
    position:fixed; inset:0; z-index:115; background:#050608;
    display:none; flex-direction:column; touch-action:none; user-select:none;
  }
  .cmp-root.show { display:flex; }
  .cmp-topbar {
    padding:max(10px, env(safe-area-inset-top)) 12px 8px;
    background:rgba(14,16,20,.92); border-bottom:1px solid rgba(255,255,255,.12);
    display:flex; align-items:center; justify-content:space-between; gap:6px; flex-wrap:wrap; color:#fff;
  }
  .cmp-grid {
    flex:1; display:flex; flex-direction:column; overflow:hidden; gap:2px; background:#22262f;
  }
  .cmp-pane {
    flex:1; position:relative; overflow:hidden; background:#000;
    display:flex; align-items:center; justify-content:center;
  }
  .cmp-pane img {
    max-width:100%; max-height:100%; object-fit:contain;
    pointer-events:none; will-change:transform; transform-origin:center center;
  }
  .cmp-label {
    position:absolute; top:8px; left:10px; right:10px; z-index:5;
    display:flex; justify-content:space-between; align-items:center; gap:6px; pointer-events:none;
  }
  .cmp-pill {
    background:rgba(0,0,0,.64); backdrop-filter:blur(8px); color:#fff;
    border:1px solid rgba(255,255,255,.15); border-radius:999px;
    padding:3px 9px; font-size:11.5px; max-width:72%; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
  }
  .cmp-pane-rate {
    position:absolute; bottom:8px; left:50%; transform:translateX(-50%); z-index:6;
    display:flex; align-items:center; gap:2px;
    background:rgba(0,0,0,.66); backdrop-filter:blur(10px);
    border:1px solid rgba(255,255,255,.18); border-radius:999px; padding:3px 9px;
  }
  .cmp-pane-rate button {
    background:transparent; border:none; color:rgba(255,255,255,.45);
    font-size:17px; padding:2px 4px; cursor:pointer;
  }
  .cmp-pane-rate button.lit { color:#fbbf24; }
  .cmp-pane-rate button.zero { font-size:11px; color:rgba(255,255,255,.72); padding-right:6px; border-right:1px solid rgba(255,255,255,.18); }

  /* Batch Rating Pills */
  .batch-rate-group { display:inline-flex; align-items:center; gap:3px; background:var(--input); border:1px solid var(--border); border-radius:999px; padding:2px 6px; }
  .batch-rate-btn { background:transparent; border:none; color:var(--gold-text); font-size:12.5px; font-weight:600; padding:4px 6px; border-radius:999px; cursor:pointer; }
  .batch-rate-btn:hover { background:var(--gold-soft); }

  @media (min-width: 960px) {
    .cmp-grid { flex-direction:row; }
  }
  .lb-nav {
    position:absolute; top:50%; transform:translateY(-50%); z-index:104;
    width:46px; height:46px; border-radius:999px;
    background:rgba(255,255,255,.14); backdrop-filter:blur(10px);
    border:1px solid rgba(255,255,255,.18); color:#fff;
    font-size:22px; cursor:pointer; display:none; align-items:center; justify-content:center;
  }
  .lb-nav:hover { background:rgba(255,255,255,.28); }
  .lb-prev { left:16px; }
  .lb-next { right:16px; }

  /* Slide-up / Side Info & XMP Tag Sheet inside Lightbox */
  .lb-sheet {
    position:absolute; left:0; right:0; bottom:0; z-index:110;
    background:var(--bg-elev); color:var(--text);
    border-top:1px solid var(--border-strong); border-radius:20px 20px 0 0;
    max-height:74dvh; overflow-y:auto; padding:16px 18px max(20px, env(safe-area-inset-bottom));
    transform:translateY(105%); transition:transform .26s cubic-bezier(.22,1,.36,1);
    box-shadow:0 -12px 40px rgba(0,0,0,.5);
  }
  .lb-sheet.open { transform:translateY(0); }
  .lb-stars { display:flex; gap:8px; font-size:24px; cursor:pointer; margin:8px 0; }

  /* ================= v1.1 FOLDER VIEW CRUD (PC + MOBILE ADAPTIVE) ================= */
  .crumb-bar {
    flex-wrap:nowrap; overflow-x:auto; scrollbar-width:none; -webkit-overflow-scrolling:touch;
  }
  .crumb-bar::-webkit-scrollbar { display:none; }
  .crumb-item { flex-shrink:0; transition:border-color .15s, background .15s, transform .12s; }
  .crumb-item.drop-target-active {
    border-color:var(--accent) !important; background:var(--accent-soft) !important;
    box-shadow:0 0 0 3px var(--accent-soft); transform:scale(1.04);
  }
  .fs-toolbar {
    display:none; align-items:center; gap:6px; flex-wrap:nowrap; width:100%;
    overflow-x:auto; scrollbar-width:none; -webkit-overflow-scrolling:touch;
    padding:7px max(12px, env(safe-area-inset-left));
    background:var(--bg-elev); border-bottom:1px solid var(--border);
  }
  .fs-toolbar::-webkit-scrollbar { display:none; }
  .fs-toolbar.show { display:flex; }
  .fs-toolbar-desktop-acts { display:none; align-items:center; gap:6px; flex-shrink:0; }
  .fs-kind-pills {
    display:inline-flex; background:var(--input); border:1px solid var(--border);
    border-radius:999px; padding:2px; gap:1px; flex-shrink:0;
  }
  .fs-kind-btn {
    background:transparent; color:var(--text-sub); border:none; border-radius:999px;
    min-height:26px; padding:3px 8px; font-size:11.5px; font-weight:500; cursor:pointer; white-space:nowrap;
  }
  .fs-kind-btn.on { background:var(--surface); color:var(--text); box-shadow:0 1px 4px rgba(0,0,0,.18); }
  .fs-refresh-btn {
    margin-left:auto; flex-shrink:0; width:30px; height:30px; min-height:30px; padding:0;
    border-radius:50%;
  }
  .fs-refresh-label { display:none; }
  @media (min-width: 960px) {
    .fs-kind-btn { padding:3px 10px; font-size:12px; }
    .fs-refresh-btn { width:auto; padding:3px 11px; border-radius:999px; }
    .fs-refresh-label { display:inline; }
  }

  .folder-card.selected { border:2px solid var(--accent); box-shadow:0 0 0 3px var(--accent-soft); }
  .folder-card.drop-target-active, tr.drop-target-active {
    border:2px dashed var(--accent) !important; background:var(--accent-soft) !important;
    box-shadow:0 0 0 4px var(--accent-soft); transform:scale(1.02);
  }
  .folder-card.cut-dim, .card.cut-dim, tr.cut-dim { opacity:.46; }

  .card-more-btn {
    position:absolute; top:6px; right:6px; z-index:4;
    width:32px; height:32px; border-radius:50%;
    background:rgba(12,14,18,.68); backdrop-filter:blur(6px);
    border:1px solid rgba(255,255,255,.18); color:#fff;
    font-size:16px; line-height:1; cursor:pointer;
    display:inline-flex; align-items:center; justify-content:center;
    transition:opacity .15s, transform .12s, background .15s;
  }
  .card-more-btn:active { transform:scale(.9); }
  .card-sel-dot {
    position:absolute; top:6px; left:6px; z-index:5;
    width:24px; height:24px; border-radius:50%;
    background:rgba(12,14,18,.65); border:1.5px solid rgba(255,255,255,.55);
    color:transparent; font-size:13px; font-weight:700;
    display:none; align-items:center; justify-content:center; cursor:pointer;
  }
  .card.selected .card-sel-dot, .folder-card.selected .card-sel-dot {
    display:inline-flex; background:var(--accent); border-color:var(--accent); color:#fff;
  }
  body.in-select-mode .card-sel-dot { display:inline-flex; }
  @media (hover: hover) and (pointer: fine) {
    .card-more-btn { opacity:0; }
    .card:hover .card-more-btn, .folder-card:hover .card-more-btn, .card-more-btn:focus { opacity:1; }
    .card:hover .card-sel-dot, .folder-card:hover .card-sel-dot { display:inline-flex; }
    .card-more-btn:hover { background:rgba(12,14,18,.9); }
  }
  .list-more-btn {
    background:transparent; border:1px solid transparent; color:var(--text-sub);
    width:32px; height:32px; border-radius:50%; cursor:pointer; font-size:16px;
    display:inline-flex; align-items:center; justify-content:center;
  }
  .list-more-btn:hover { background:var(--surface-hover); color:var(--text); }

  /* Desktop Right-Click Context Menu (Trigger-Anchored Bloom) */
  .fs-ctx-menu {
    position:fixed; z-index:160; min-width:210px; max-width:270px;
    background:var(--bg-elev); border:1px solid var(--border-strong);
    border-radius:14px; padding:6px; box-shadow:0 16px 46px rgba(0,0,0,.48);
    display:flex; flex-direction:column; gap:2px;
    visibility:hidden; opacity:0; pointer-events:none;
    transform:scale(0.95);
    transition:opacity 130ms var(--ease-out), transform 140ms var(--ease-out), visibility 0s linear 140ms;
    will-change:transform, opacity;
  }
  .fs-ctx-menu.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transform:scale(1);
    transition:opacity 150ms var(--ease-out), transform 170ms var(--ease-out), visibility 0s linear 0s;
  }
  .fs-ctx-item {
    display:flex; align-items:center; justify-content:space-between; gap:10px;
    width:100%; background:transparent; border:none; border-radius:9px;
    padding:8px 11px; font-size:13px; color:var(--text); cursor:pointer; text-align:left;
    transition:background-color 120ms ease, transform 120ms var(--ease-out);
  }
  .fs-ctx-item:active { transform:scale(.98); }
  .fs-ctx-item:hover { background:var(--surface-hover); }
  .fs-ctx-item.danger { color:var(--danger); }
  .fs-ctx-item.danger:hover { background:var(--danger-soft); }
  .fs-ctx-kbd { font-size:11px; color:var(--text-faint); font-family:monospace; }
  .fs-ctx-sep { height:1px; background:var(--border); margin:4px 6px; }

  /* Mobile Native-Style Bottom Action Sheet (Vaul-Grade Gesture & Bidirectional Drawer) */
  .fs-sheet-backdrop {
    position:fixed; inset:0; z-index:150; background:rgba(0,0,0,.55);
    backdrop-filter:blur(4px); display:flex; align-items:flex-end; justify-content:center;
    visibility:hidden; opacity:0; pointer-events:none;
    transition:opacity 240ms var(--ease-drawer), visibility 0s linear 240ms;
  }
  .fs-sheet-backdrop.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transition:opacity 280ms var(--ease-drawer), visibility 0s linear 0s;
  }
  .fs-action-sheet {
    width:100%; max-width:520px; background:var(--bg-elev);
    border-top:1px solid var(--border-strong); border-radius:22px 22px 0 0;
    padding:10px 14px max(18px, env(safe-area-inset-bottom));
    box-shadow:0 -14px 44px rgba(0,0,0,.5);
    max-height:82dvh; overflow-y:auto; overscroll-behavior:contain;
    transform:translate3d(0, 100%, 0);
    transition:transform 240ms var(--ease-drawer);
    will-change:transform;
  }
  .fs-sheet-backdrop.show .fs-action-sheet {
    transform:translate3d(0, 0, 0);
    transition:transform 320ms var(--ease-drawer);
  }
  .fs-sheet-backdrop.dragging,
  .fs-sheet-backdrop.dragging .fs-action-sheet { transition:none !important; }
  .fs-sheet-handle { width:40px; height:4px; border-radius:99px; background:var(--border-strong); margin:0 auto 12px; }
  .fs-sheet-head {
    display:flex; align-items:center; gap:10px; padding:4px 6px 12px;
    border-bottom:1px solid var(--border); margin-bottom:8px;
  }
  .fs-sheet-row {
    width:100%; min-height:48px; padding:10px 12px; border:none; border-radius:12px;
    background:transparent; color:var(--text); font-size:14.5px; font-weight:500;
    display:flex; align-items:center; gap:12px; cursor:pointer; text-align:left;
    transition:background-color 120ms ease, transform 130ms var(--ease-out);
  }
  .fs-sheet-row:active { background:var(--surface-hover); transform:scale(.985); }
  @media (hover: hover) and (pointer: fine) {
    .fs-sheet-row:hover { background:var(--surface-hover); }
  }
  .fs-sheet-row.danger { color:var(--danger); }

  /* Mobile Bottom-Right Floating Action Button (+) */
  .fs-mobile-fab {
    position:fixed; right:18px; bottom:max(22px, calc(env(safe-area-inset-bottom) + 16px));
    z-index:32; width:56px; height:56px; border-radius:50%;
    background:var(--accent); color:#fff; border:none;
    font-size:28px; font-weight:400; line-height:1;
    box-shadow:0 8px 26px rgba(0,0,0,.42); cursor:pointer;
    display:flex; align-items:center; justify-content:center;
    visibility:hidden; opacity:0; pointer-events:none;
    transform:translate3d(0, 14px, 0) scale(0.86);
    transition:opacity 180ms var(--ease-out), transform 200ms var(--ease-out), filter 160ms ease, visibility 0s linear 200ms;
  }
  .fs-mobile-fab.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transform:translate3d(0, 0, 0) scale(1);
    transition:opacity 200ms var(--ease-out), transform 220ms var(--ease-out), filter 160ms ease, visibility 0s linear 0s;
  }
  .fs-mobile-fab:active { transform:translate3d(0, 0, 0) scale(.92); }

  /* Floating Clipboard Paste Banner */
  .fs-clip-banner {
    position:fixed; left:50%;
    bottom:max(22px, calc(env(safe-area-inset-bottom) + 16px));
    z-index:34; max-width:calc(100vw - 28px);
    background:var(--bg-elev); border:1px solid var(--accent);
    box-shadow:0 10px 30px rgba(0,0,0,.45); border-radius:999px;
    padding:6px 8px 6px 14px; display:flex; align-items:center; gap:8px; font-size:12.5px;
    visibility:hidden; opacity:0; pointer-events:none;
    transform:translate3d(-50%, 22px, 0) scale(0.96);
    transition:opacity 180ms var(--ease-out), transform 200ms var(--ease-out), visibility 0s linear 200ms;
  }
  .fs-clip-banner.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transform:translate3d(-50%, 0, 0) scale(1);
    transition:opacity 200ms var(--ease-out), transform 240ms var(--ease-out), visibility 0s linear 0s;
  }

  /* Drag-and-Drop External Upload Overlay */
  .fs-drop-overlay {
    position:fixed; inset:0; z-index:140; display:flex;
    align-items:center; justify-content:center;
    background:rgba(13,15,18,.78); backdrop-filter:blur(8px);
    pointer-events:none; visibility:hidden; opacity:0;
    transition:opacity 160ms var(--ease-out), visibility 0s linear 160ms;
  }
  .fs-drop-overlay.show {
    visibility:visible; opacity:1;
    transition:opacity 180ms var(--ease-out), visibility 0s linear 0s;
  }
  .fs-drop-box {
    border:2.5px dashed var(--accent); border-radius:24px;
    padding:36px 44px; text-align:center; background:var(--bg-elev);
    box-shadow:var(--shadow); max-width:440px;
    transform:scale(0.96);
    transition:transform 200ms var(--ease-out);
  }
  .fs-drop-overlay.show .fs-drop-box { transform:scale(1); }

  /* Upload Progress Banner */
  .fs-upload-banner {
    position:fixed; right:16px; bottom:max(86px, calc(env(safe-area-inset-bottom) + 78px));
    z-index:145; width:min(340px, calc(100vw - 32px));
    background:var(--bg-elev); border:1px solid var(--border-strong); border-radius:16px;
    padding:12px 14px; box-shadow:var(--shadow); display:block;
    visibility:hidden; opacity:0; pointer-events:none;
    transform:translate3d(0, 16px, 0) scale(0.97);
    transition:opacity 180ms var(--ease-out), transform 200ms var(--ease-out), visibility 0s linear 200ms;
  }
  .fs-upload-banner.show {
    visibility:visible; opacity:1; pointer-events:auto;
    transform:translate3d(0, 0, 0) scale(1);
    transition:opacity 200ms var(--ease-out), transform 240ms var(--ease-out), visibility 0s linear 0s;
  }
  .fs-upload-bar-bg { height:6px; background:var(--input); border-radius:99px; overflow:hidden; margin-top:8px; }
  .fs-upload-bar-fill { height:100%; width:0%; background:var(--accent); transition:width 150ms linear; }

  /* Global Non-Blocking Toast with 1-Click Undo */
  .global-toast {
    position:fixed; left:50%; transform:translate3d(-50%, 16px, 0) scale(0.97);
    bottom:max(24px, calc(env(safe-area-inset-bottom) + 18px));
    z-index:180; max-width:calc(100vw - 28px);
    background:rgba(20,24,31,.94); color:#fff; backdrop-filter:blur(12px);
    border:1px solid rgba(255,255,255,.16); border-radius:999px;
    padding:8px 14px; font-size:13px; font-weight:500;
    display:flex; align-items:center; gap:10px;
    box-shadow:0 12px 34px rgba(0,0,0,.48);
    opacity:0; pointer-events:none;
    transition:opacity 180ms var(--ease-out), transform 190ms var(--ease-out);
  }
  .global-toast.show {
    opacity:1; pointer-events:auto;
    transform:translate3d(-50%, 0, 0) scale(1);
    transition:opacity 200ms var(--ease-out), transform 220ms var(--ease-out);
  }
  .global-toast-undo {
    background:var(--accent); color:#fff; border:none; border-radius:999px;
    padding:4px 12px; font-size:12px; font-weight:600; cursor:pointer;
    transition:transform 140ms var(--ease-out), filter 140ms ease;
  }
  .global-toast-undo:active { transform:scale(.95); }

  /* ================= DESKTOP WIDESCREEN (>= 960px) ================= */
  @media (min-width: 960px) {
    .fs-toolbar-desktop-acts { display:inline-flex; }
    .fs-mobile-fab { display:none !important; }
    :root { --card-min: 148px; }
    body { overflow:hidden; display:flex; flex-direction:column; }
    header {
      flex-direction:row; align-items:center; justify-content:space-between;
      padding:8px 16px; gap:12px;
    }
    .status-bar { position:sticky; top:0; }
    .seg-btn { min-height:32px; padding:5px 11px; font-size:13px; }
    .btn { min-height:34px; padding:6px 11px; font-size:12.5px; }
    .btn.icon-only { width:34px; height:34px; min-height:34px; font-size:15px; }
    .search-input { min-height:34px; padding:6px 12px; font-size:13px; }
    .header-row { width:auto; }
    .header-row.grow { flex:1; }
    #btnMobileTags { display:none; }
    .bm-strip { display:none; }
    .bm-box-desktop { display:block; }
    .workspace { flex:1; flex-direction:row; overflow:hidden; height:calc(100vh - 54px); }
    .sidebar {
      width:320px; min-width:276px; max-height:none; height:100%;
      border-bottom:none; border-right:1px solid var(--border);
      padding:14px; overflow-y:auto; display:block !important;
    }
    .main-stage { flex:1; height:100%; overflow-y:auto; padding-bottom:90px; }
    .batch-bar { left:320px; }
    .lb-nav { display:flex; }
    .lb-sheet {
      left:auto; top:0; bottom:0; width:380px; max-height:none;
      border-radius:0; border-top:none; border-left:1px solid var(--border-strong);
      transform:translateX(105%);
    }
    .lb-sheet.open { transform:translateX(0); }
  }
  @media (min-width: 1500px) {
    .sidebar { width:348px; }
    .batch-bar { left:348px; }
  }

  /* ================= ACCESSIBILITY: GENTLER (NOT ZERO) REDUCED-MOTION FALLBACK ================= */
  @media (prefers-reduced-motion: reduce) {
    .modal-box, .fs-ctx-menu, .fs-drop-box, .fs-upload-banner, .fs-mobile-fab, .hina-top-btn {
      transform:none !important;
      transition:opacity 140ms ease, visibility 0s linear 140ms !important;
    }
    .modal.show .modal-box, .fs-ctx-menu.show, .fs-drop-overlay.show .fs-drop-box,
    .fs-upload-banner.show, .fs-mobile-fab.show, .hina-top-btn.show {
      transition:opacity 140ms ease, visibility 0s linear 0s !important;
    }
    .batch-bar, .fs-action-sheet {
      transform:none !important;
      transition:opacity 140ms ease !important;
    }
    .fs-clip-banner, .global-toast {
      transform:translateX(-50%) !important;
      transition:opacity 140ms ease !important;
    }
    .btn:active, .seg-btn:active, .mode-btn:active, .pill:active, .card:active, .folder-card:active,
    .bm-chip:active, .crumb-item:active, .palette-card:active {
      transform:none !important;
    }
    .hina-top-btn.spinning svg { animation:none !important; }
    .time-months-wrap { transition:opacity 140ms ease !important; }
    .tree-arrow { transition:none !important; }
  }
</style>
</head>
<body>
<!-- Classic Google Material Origami Layered SVG Icon Sprite -->
<svg xmlns="http://www.w3.org/2000/svg" style="display:none;">
  <!-- Shoot Camera (Origami layered body + folded bevel + optical lens) -->
  <symbol id="ic-camera" viewBox="0 0 24 24">
    <path d="M8.2 4.5h7.6l1.7 2.5H20a2 2 0 0 1 2 2v9.5a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h2.5l1.7-2.5z" fill="#4285F4"/>
    <path d="M4 7h16a2 2 0 0 1 2 2v2H2V9a2 2 0 0 1 2-2z" fill="#669DF6"/>
    <path d="M12 7h8a2 2 0 0 1 2 2v9.5a2 2 0 0 1-2 2h-8V7z" fill="#1A73E8" opacity=".32"/>
    <circle cx="12" cy="13.8" r="4.8" fill="#174EA6"/>
    <circle cx="12" cy="13.4" r="4.1" fill="#E8F0FE"/>
    <circle cx="12" cy="13.4" r="2.7" fill="#1967D2"/>
    <circle cx="10.9" cy="12.2" r="1" fill="#FFFFFF" opacity=".9"/>
    <circle cx="18.2" cy="9.4" r="1" fill="#FBBC04"/>
  </symbol>

  <!-- Private Vault Folder (Layered plum origami paper with inner document) -->
  <symbol id="ic-vault" viewBox="0 0 24 24">
    <path d="M3 6.2A2.2 2.2 0 0 1 5.2 4h4.4l2.1 2.2H18.8A2.2 2.2 0 0 1 21 8.4V18a2.2 2.2 0 0 1-2.2 2.2H5.2A2.2 2.2 0 0 1 3 18V6.2z" fill="#7E57C2"/>
    <rect x="6" y="7.5" width="12" height="4" rx="1" fill="#EDE7F6"/>
    <path d="M2.5 9.8A1.8 1.8 0 0 1 4.3 8h15.4a1.8 1.8 0 0 1 1.8 1.8L20.6 18a2.2 2.2 0 0 1-2.2 2.2H5.6A2.2 2.2 0 0 1 3.4 18L2.5 9.8z" fill="#AB47BC"/>
    <path d="M12 8h7.7a1.8 1.8 0 0 1 1.8 1.8L20.6 18a2.2 2.2 0 0 1-2.2 2.2H12V8z" fill="#6A1B9A" opacity=".28"/>
    <path d="M4.3 8h15.4a1.8 1.8 0 0 1 1.7 1.3H2.6A1.8 1.8 0 0 1 4.3 8z" fill="#FFFFFF" opacity=".32"/>
  </symbol>

  <!-- Folder Picker (Classic Google Drive/Files warm amber origami folder) -->
  <symbol id="ic-folder" viewBox="0 0 24 24">
    <path d="M2.5 6.2A2.2 2.2 0 0 1 4.7 4h4.7l2.2 2.2h7.7a2.2 2.2 0 0 1 2.2 2.2v9.4a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V6.2z" fill="#F29900"/>
    <path d="M2.5 9.4A1.8 1.8 0 0 1 4.3 7.6h15.4a1.8 1.8 0 0 1 1.8 1.8v8.4a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V9.4z" fill="#FBBC04"/>
    <path d="M12 7.6h7.7a1.8 1.8 0 0 1 1.8 1.8v8.4a2.2 2.2 0 0 1-2.2 2.2H12V7.6z" fill="#E37400" opacity=".24"/>
    <path d="M4.3 7.6h15.4a1.8 1.8 0 0 1 1.8 1.2H2.5a1.8 1.8 0 0 1 1.8-1.2z" fill="#FFF8E1" opacity=".55"/>
  </symbol>

  <!-- Tag Filter (Origami folded price tag with crease shadow) -->
  <symbol id="ic-tag" viewBox="0 0 24 24">
    <path d="M3.5 11.4V5.2A1.7 1.7 0 0 1 5.2 3.5h6.2a1.7 1.7 0 0 1 1.2.5l7.9 7.9a1.8 1.8 0 0 1 0 2.5l-6.1 6.1a1.8 1.8 0 0 1-2.5 0L4 12.6a1.7 1.7 0 0 1-.5-1.2z" fill="#26A69A"/>
    <path d="M12.6 4l7.9 7.9a1.8 1.8 0 0 1 0 2.5l-3.1 3.1L7.8 7.9 11.4 3.5c.4 0 .9.2 1.2.5z" fill="#00796B" opacity=".32"/>
    <path d="M3.5 5.2A1.7 1.7 0 0 1 5.2 3.5h6.2l.8.8H5.2a.9.9 0 0 0-.9.9v6.2l-.8-.8V5.2z" fill="#B2DFDB" opacity=".6"/>
    <circle cx="7.8" cy="7.8" r="1.7" fill="#FFFFFF"/>
  </symbol>

  <!-- Batch Select (Stacked origami sheets + green check badge) -->
  <symbol id="ic-batch" viewBox="0 0 24 24">
    <rect x="3" y="5" width="13" height="15" rx="2" fill="#90CAF9"/>
    <rect x="6" y="3" width="14" height="16" rx="2" fill="#E3F2FD"/>
    <path d="M15 3h3a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2h-3V3z" fill="#BBDEFB" opacity=".55"/>
    <circle cx="16.5" cy="16.5" r="5" fill="#34A853"/>
    <path d="M14.2 16.5l1.6 1.6 3.1-3.3" fill="none" stroke="#FFFFFF" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
  </symbol>

  <!-- Fullscreen Enter (Origami folded corner brackets) -->
  <symbol id="ic-fs" viewBox="0 0 24 24">
    <path d="M4 9V5.5A1.5 1.5 0 0 1 5.5 4H9v2.6H6.6V9H4zm11-5h3.5A1.5 1.5 0 0 1 20 5.5V9h-2.6V6.6H15V4zM4 15h2.6v2.4H9V20H5.5A1.5 1.5 0 0 1 4 18.5V15zm13.4 2.4V15H20v3.5a1.5 1.5 0 0 1-1.5 1.5H15v-2.6h2.4z" fill="#4285F4"/>
    <path d="M15 4h3.5A1.5 1.5 0 0 1 20 5.5V9h-2.6V6.6H15V4zm2.4 13.4V15H20v3.5a1.5 1.5 0 0 1-1.5 1.5H15v-2.6h2.4z" fill="#1967D2" opacity=".45"/>
  </symbol>

  <!-- Fullscreen Exit -->
  <symbol id="ic-fs-exit" viewBox="0 0 24 24">
    <path d="M7.4 4H10v4.5A1.5 1.5 0 0 1 8.5 10H4V7.4h3.4V4zm6.6 0h2.6v3.4H20V10h-4.5A1.5 1.5 0 0 1 14 8.5V4zM4 14h4.5a1.5 1.5 0 0 1 1.5 1.5V20H7.4v-3.4H4V14zm10 1.5a1.5 1.5 0 0 1 1.5-1.5H20v2.6h-3.4V20H14v-4.5z" fill="#EA4335"/>
    <path d="M14 4h2.6v3.4H20V10h-4.5A1.5 1.5 0 0 1 14 8.5V4zm0 11.5a1.5 1.5 0 0 1 1.5-1.5H20v2.6h-3.4V20H14v-4.5z" fill="#B31412" opacity=".35"/>
  </symbol>

  <!-- Theme Palette (Classic Material artist palette with 3D paint drops) -->
  <symbol id="ic-palette" viewBox="0 0 24 24">
    <path d="M12 3a9 9 0 0 0 0 18h1.2a2.2 2.2 0 0 0 1.6-3.7 1.6 1.6 0 0 1 1.2-2.7h1.6A4.4 4.4 0 0 0 22 10.2C22 6.1 17.5 3 12 3z" fill="#F5E6D3"/>
    <path d="M12 3c5.5 0 10 3.1 10 7.2a4.4 4.4 0 0 1-4.4 4.4H16a1.6 1.6 0 0 0-1.2 2.7A2.2 2.2 0 0 1 13.2 21H12V3z" fill="#D7CCC8" opacity=".45"/>
    <circle cx="7.2" cy="11.2" r="1.6" fill="#EA4335"/>
    <circle cx="9.8" cy="7.2" r="1.6" fill="#FBBC04"/>
    <circle cx="14.6" cy="7.2" r="1.6" fill="#34A853"/>
    <circle cx="17.5" cy="10.6" r="1.6" fill="#4285F4"/>
  </symbol>

  <!-- Phone QR (Layered smartphone card with diagonal glass glint) -->
  <symbol id="ic-phone" viewBox="0 0 24 24">
    <rect x="5.5" y="2.2" width="13" height="19.6" rx="2.6" fill="#37474F"/>
    <rect x="7" y="4.6" width="10" height="14.2" rx="1" fill="#4FC3F7"/>
    <polygon points="7,4.6 17,4.6 17,12.5 7,8.5" fill="#81D4FA" opacity=".65"/>
    <rect x="10.5" y="19.8" width="3" height="1" rx=".5" fill="#B0BEC5"/>
  </symbol>

  <!-- Origami 2-Tone Gold Star -->
  <symbol id="ic-star" viewBox="0 0 24 24">
    <polygon points="12,2.4 14.9,8.4 21.5,9.3 16.7,13.9 17.9,20.5 12,17.3 6.1,20.5 7.3,13.9 2.5,9.3 9.1,8.4" fill="#FBBC04"/>
    <polygon points="12,2.4 14.9,8.4 21.5,9.3 16.7,13.9 17.9,20.5 12,17.3" fill="#F29900"/>
    <polygon points="12,2.4 9.1,8.4 2.5,9.3 12,12.2" fill="#FFE082" opacity=".55"/>
  </symbol>

  <!-- Rotate 90deg -->
  <symbol id="ic-rotate" viewBox="0 0 24 24">
    <path d="M12 4a8 8 0 1 1-7.4 11h2.7A5.5 5.5 0 1 0 12 6.5V9.5L7.2 5.3 12 1v3z" fill="#64B5F6"/>
    <path d="M12 1v8.5L7.2 5.3 12 1z" fill="#E3F2FD"/>
  </symbol>

  <!-- Gravity Sensor / Auto-Rotate -->
  <symbol id="ic-gyro" viewBox="0 0 24 24">
    <rect x="7.5" y="4" width="9" height="16" rx="2" transform="rotate(-18 12 12)" fill="#80CBC4"/>
    <rect x="9" y="6.2" width="6" height="11.2" rx=".8" transform="rotate(-18 12 12)" fill="#00695C"/>
    <path d="M18.5 7.5a7.5 7.5 0 0 1 1.5 6.8" fill="none" stroke="#FBBC04" stroke-width="2" stroke-linecap="round"/>
    <path d="M5.5 16.5A7.5 7.5 0 0 1 4 9.7" fill="none" stroke="#FBBC04" stroke-width="2" stroke-linecap="round"/>
  </symbol>

  <!-- Slideshow Play -->
  <symbol id="ic-play" viewBox="0 0 24 24">
    <circle cx="12" cy="12" r="9.5" fill="#34A853"/>
    <path d="M12 2.5a9.5 9.5 0 0 1 0 19V2.5z" fill="#1E8E3E" opacity=".35"/>
    <polygon points="9.8,7.6 17.4,12 9.8,16.4" fill="#FFFFFF"/>
  </symbol>

  <!-- Slideshow Pause -->
  <symbol id="ic-pause" viewBox="0 0 24 24">
    <circle cx="12" cy="12" r="9.5" fill="#FBBC04"/>
    <path d="M12 2.5a9.5 9.5 0 0 1 0 19V2.5z" fill="#F29900" opacity=".4"/>
    <rect x="8.4" y="7.6" width="2.6" height="8.8" rx="1" fill="#FFFFFF"/>
    <rect x="13" y="7.6" width="2.6" height="8.8" rx="1" fill="#FFFFFF"/>
  </symbol>

  <!-- Slideshow Settings Sliders -->
  <symbol id="ic-sliders" viewBox="0 0 24 24">
    <rect x="3" y="6" width="18" height="2.4" rx="1.2" fill="#90CAF9"/>
    <rect x="3" y="15.6" width="18" height="2.4" rx="1.2" fill="#90CAF9"/>
    <circle cx="9" cy="7.2" r="3" fill="#FFFFFF"/>
    <circle cx="9" cy="7.2" r="1.4" fill="#1A73E8"/>
    <circle cx="15.5" cy="16.8" r="3" fill="#FFFFFF"/>
    <circle cx="15.5" cy="16.8" r="1.4" fill="#FBBC04"/>
  </symbol>

  <!-- Info / XMP -->
  <symbol id="ic-info" viewBox="0 0 24 24">
    <circle cx="12" cy="12" r="9.5" fill="#4285F4"/>
    <path d="M12 2.5a9.5 9.5 0 0 1 0 19V2.5z" fill="#1967D2" opacity=".35"/>
    <circle cx="12" cy="7.8" r="1.3" fill="#FFFFFF"/>
    <rect x="10.8" y="10.8" width="2.4" height="6.2" rx="1.1" fill="#FFFFFF"/>
  </symbol>

  <!-- Download Original -->
  <symbol id="ic-download" viewBox="0 0 24 24">
    <path d="M4 17.5h16v2.6H4z" fill="#81C784"/>
    <path d="M10.4 4h3.2v7.8h3.4L12 17l-5-5.2h3.4V4z" fill="#4CAF50"/>
    <path d="M12 4h1.6v7.8H17L12 17V4z" fill="#2E7D32" opacity=".3"/>
  </symbol>

  <!-- Close -->
  <symbol id="ic-close" viewBox="0 0 24 24">
    <path d="M6.4 5L12 10.6 17.6 5 19 6.4 13.4 12 19 17.6 17.6 19 12 13.4 6.4 19 5 17.6 10.6 12 5 6.4z" fill="#FFFFFF"/>
  </symbol>

  <!-- Compare Split (Origami side-by-side cards) -->
  <symbol id="ic-compare" viewBox="0 0 24 24">
    <rect x="2.5" y="4" width="8.5" height="16" rx="2" fill="#4285F4"/>
    <rect x="13" y="4" width="8.5" height="16" rx="2" fill="#34A853"/>
    <path d="M2.5 6a2 2 0 0 1 2-2h6.5v3H2.5V6z" fill="#90CAF9" opacity=".6"/>
    <path d="M13 4h6.5a2 2 0 0 1 2 2v1H13V4z" fill="#A5D6A7" opacity=".6"/>
    <rect x="11.2" y="2.5" width="1.6" height="19" rx=".8" fill="#FFFFFF"/>
  </symbol>

  <!-- Organize / Cull to NAS (Origami folder + arrow) -->
  <symbol id="ic-organize" viewBox="0 0 24 24">
    <path d="M2.5 6.5A2 2 0 0 1 4.5 4.5h5l2 2h8a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2h-15a2 2 0 0 1-2-2v-11z" fill="#F29900"/>
    <path d="M2.5 9.5h19v8a2 2 0 0 1-2 2h-15a2 2 0 0 1-2-2v-8z" fill="#FBBC04"/>
    <path d="M12 11l4 4h-2.5v3h-3v-3H8l4-4z" fill="#FFFFFF"/>
  </symbol>

  <!-- SMB / Network Storage (Origami server drive) -->
  <symbol id="ic-smb" viewBox="0 0 24 24">
    <rect x="3" y="4" width="18" height="7" rx="2" fill="#4285F4"/>
    <rect x="3" y="13" width="18" height="7" rx="2" fill="#34A853"/>
    <circle cx="7" cy="7.5" r="1.3" fill="#FFFFFF"/>
    <circle cx="7" cy="16.5" r="1.3" fill="#FFFFFF"/>
    <rect x="11" y="6.7" width="7" height="1.6" rx=".8" fill="#E8F0FE"/>
    <rect x="11" y="15.7" width="7" height="1.6" rx=".8" fill="#E6F4EA"/>
  </symbol>

  <!-- Original 1:1 Badge ("R" Origami Seal) -->
  <symbol id="ic-orig" viewBox="0 0 24 24">
    <rect x="2.5" y="3.5" width="19" height="17" rx="4.5" fill="#EA4335"/>
    <path d="M12 3.5h5a4.5 4.5 0 0 1 4.5 4.5v8a4.5 4.5 0 0 1-4.5 4.5h-5v-17z" fill="#B31412" opacity=".32"/>
    <path d="M7 3.5h10a4.5 4.5 0 0 1 4.2 3H2.8A4.5 4.5 0 0 1 7 3.5z" fill="#FFFFFF" opacity=".24"/>
    <text x="12" y="16.4" text-anchor="middle" font-size="13.5" font-weight="800" fill="#FFFFFF" font-family="MiSans,sans-serif">R</text>
  </symbol>

  <!-- v1.1 Google Material Origami CRUD Icons (100% Unified Flat-Layered Style) -->
  <!-- New Folder (Warm Amber Origami Folder + Material Green Plus Badge) -->
  <symbol id="ic-folder-plus" viewBox="0 0 24 24">
    <path d="M2.5 6.2A2.2 2.2 0 0 1 4.7 4h4.5l2.1 2.2h7.9a2.2 2.2 0 0 1 2.2 2.2v9.2a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V6.2z" fill="#F29900"/>
    <path d="M2.5 9.4A1.8 1.8 0 0 1 4.3 7.6h15.2a1.8 1.8 0 0 1 1.8 1.8v8.2a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V9.4z" fill="#FBBC04"/>
    <path d="M4.3 7.6h15.2a1.8 1.8 0 0 1 1.8 1.1H2.5a1.8 1.8 0 0 1 1.8-1.1z" fill="#FFF8E1" opacity=".55"/>
    <circle cx="17.4" cy="16.8" r="4.6" fill="#34A853"/>
    <path d="M17.4 14.5v4.6M15.1 16.8h4.6" stroke="#FFFFFF" stroke-width="2" stroke-linecap="round"/>
  </symbol>

  <!-- Upload File (Material Google Blue Origami Arrow + Tray) -->
  <symbol id="ic-upload" viewBox="0 0 24 24">
    <rect x="3.5" y="17.2" width="17" height="2.8" rx="1.4" fill="#90CAF9"/>
    <path d="M12 3.4l5.6 5.8h-3.6v6.2h-4V9.2H6.4L12 3.4z" fill="#4285F4"/>
    <path d="M12 3.4l5.6 5.8h-3.6v6.2H12V3.4z" fill="#1967D2" opacity=".32"/>
  </symbol>

  <!-- New Text / Note (Material Folded Document Sheet + Dog-Ear) -->
  <symbol id="ic-note" viewBox="0 0 24 24">
    <path d="M5.5 3h9.2L19.5 7.8V19a2 2 0 0 1-2 2h-12a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2z" fill="#4285F4"/>
    <path d="M14.7 3v3.3A1.5 1.5 0 0 0 16.2 7.8h3.3L14.7 3z" fill="#A8C7FA"/>
    <rect x="8" y="10.8" width="8" height="1.7" rx=".85" fill="#FFFFFF"/>
    <rect x="8" y="14.2" width="6.2" height="1.7" rx=".85" fill="#E8F0FE"/>
  </symbol>

  <!-- Select All (Material Teal/Blue Layered Check Box) -->
  <symbol id="ic-select-all" viewBox="0 0 24 24">
    <rect x="3.5" y="3.5" width="17" height="17" rx="4" fill="#26A69A"/>
    <path d="M12 3.5h4.5a4 4 0 0 1 4 4v9a4 4 0 0 1-4 4H12v-17z" fill="#00796B" opacity=".26"/>
    <path d="M7.8 12.2l2.8 2.8 5.8-6.1" fill="none" stroke="#FFFFFF" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round"/>
  </symbol>

  <!-- Refresh (Material Two-Tone Sync Arrows) -->
  <symbol id="ic-refresh" viewBox="0 0 24 24">
    <path d="M12 4.5a7.5 7.5 0 0 1 6.7 4.2l1.6-1.1-.6 4.7-4.4-1.7 1.5-1A5.2 5.2 0 0 0 7.1 10H4.7A7.5 7.5 0 0 1 12 4.5z" fill="#4285F4"/>
    <path d="M12 19.5a7.5 7.5 0 0 1-6.7-4.2l-1.6 1.1.6-4.7 4.4 1.7-1.5 1a5.2 5.2 0 0 0 9.7-.4h2.4a7.5 7.5 0 0 1-7.3 5.5z" fill="#34A853"/>
  </symbol>

  <!-- Rename / Edit (Material Origami Pencil) -->
  <symbol id="ic-edit" viewBox="0 0 24 24">
    <path d="M4 16.5L15.6 4.9a1.8 1.8 0 0 1 2.5 0l1 1a1.8 1.8 0 0 1 0 2.5L7.5 20H4v-3.5z" fill="#FBBC04"/>
    <path d="M14.2 6.3l3.5 3.5 1.4-1.4a1.8 1.8 0 0 0 0-2.5l-1-1a1.8 1.8 0 0 0-2.5 0l-1.4 1.4z" fill="#EA4335"/>
    <path d="M4 16.5L7.5 20H4v-3.5z" fill="#F29900"/>
    <path d="M7.5 20l10.2-10.2-1.8-1.8L5.7 18.2 7.5 20z" fill="#E37400" opacity=".25"/>
  </symbol>

  <!-- Cut (Material Origami Scissors) -->
  <symbol id="ic-cut" viewBox="0 0 24 24">
    <circle cx="7.2" cy="7.2" r="2.8" fill="none" stroke="#7E57C2" stroke-width="2.2"/>
    <circle cx="7.2" cy="16.8" r="2.8" fill="none" stroke="#AB47BC" stroke-width="2.2"/>
    <path d="M9.6 8.8L19.5 17.5" stroke="#5E35B1" stroke-width="2.2" stroke-linecap="round"/>
    <path d="M9.6 15.2L19.5 6.5" stroke="#9C27B0" stroke-width="2.2" stroke-linecap="round"/>
  </symbol>

  <!-- Copy (Material Dual Layered Origami Sheets) -->
  <symbol id="ic-copy" viewBox="0 0 24 24">
    <rect x="4" y="6.5" width="11.5" height="14" rx="2" fill="#90CAF9"/>
    <rect x="8.5" y="3.5" width="11.5" height="14" rx="2" fill="#4285F4"/>
    <path d="M14.2 3.5h3.8a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2h-3.8v-14z" fill="#1967D2" opacity=".28"/>
    <rect x="11" y="7.8" width="6.5" height="1.5" rx=".75" fill="#FFFFFF"/>
    <rect x="11" y="11" width="4.8" height="1.5" rx=".75" fill="#E8F0FE"/>
  </symbol>

  <!-- Paste (Material Clipboard + Folded Sheet) -->
  <symbol id="ic-paste" viewBox="0 0 24 24">
    <rect x="4.5" y="5" width="15" height="16.5" rx="2.4" fill="#34A853"/>
    <rect x="7" y="8" width="10" height="11" rx="1.2" fill="#FFFFFF"/>
    <rect x="8.5" y="2.8" width="7" height="3.8" rx="1.6" fill="#FBBC04"/>
    <rect x="9.2" y="11" width="5.6" height="1.6" rx=".8" fill="#81C784"/>
    <rect x="9.2" y="14.2" width="4.2" height="1.6" rx=".8" fill="#A5D6A7"/>
  </symbol>

  <!-- Move To Folder (Amber Folder + Blue Right Arrow) -->
  <symbol id="ic-move" viewBox="0 0 24 24">
    <path d="M2.5 6.4A2.2 2.2 0 0 1 4.7 4.2h4.4l2 2.1h8.2a2.2 2.2 0 0 1 2.2 2.2v9a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V6.4z" fill="#F29900"/>
    <path d="M2.5 9.4h19v8.1a2.2 2.2 0 0 1-2.2 2.2H4.7a2.2 2.2 0 0 1-2.2-2.2V9.4z" fill="#FBBC04"/>
    <path d="M12.2 11l4 3.4-4 3.4v-2.1H8.2v-2.6h4V11z" fill="#1A73E8"/>
  </symbol>

  <!-- Trash / Delete (Material Coral-Red Origami Bin) -->
  <symbol id="ic-trash" viewBox="0 0 24 24">
    <path d="M5 7h14l-1.1 12.2a2 2 0 0 1-2 1.8H8.1a2 2 0 0 1-2-1.8L5 7z" fill="#EA4335"/>
    <path d="M12 7h7l-1.1 12.2a2 2 0 0 1-2 1.8H12V7z" fill="#B31412" opacity=".28"/>
    <rect x="3.5" y="4.8" width="17" height="2.4" rx="1.2" fill="#F28B82"/>
    <rect x="9" y="2.8" width="6" height="2.2" rx="1" fill="#EA4335"/>
    <rect x="9.2" y="10.2" width="1.6" height="7.2" rx=".8" fill="#FFFFFF" opacity=".85"/>
    <rect x="13.2" y="10.2" width="1.6" height="7.2" rx=".8" fill="#FFFFFF" opacity=".85"/>
  </symbol>

  <!-- Open / Preview (Material Blue Eye / Window) -->
  <symbol id="ic-open" viewBox="0 0 24 24">
    <path d="M2.2 12C4.2 7.8 7.8 5.5 12 5.5s7.8 2.3 9.8 6.5c-2 4.2-5.6 6.5-9.8 6.5S4.2 16.2 2.2 12z" fill="#4285F4"/>
    <circle cx="12" cy="12" r="4" fill="#FFFFFF"/>
    <circle cx="12" cy="12" r="2.2" fill="#1967D2"/>
  </symbol>

  <!-- Pixel-Accurate Official Pastel*Palettes 6-Petal Mint Flower Emblem -->
  <symbol id="ic-hina" viewBox="-6 -6 112 112">
    <g fill="none" stroke="#75DAC3" stroke-width="11.5" stroke-linejoin="round">
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(60 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(120 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(180 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(240 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(300 50 50)"/>
    </g>
    <g fill="none" stroke="#FFFFFF" stroke-width="8.5" stroke-linejoin="round">
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(60 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(120 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(180 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(240 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(300 50 50)"/>
    </g>
    <g fill="#3CD9B1" stroke="#FFFFFF" stroke-width="1.6" stroke-linejoin="round">
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(60 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(120 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(180 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(240 50 50)"/>
      <path d="M50 47C43.5 34 37.2 21.5 38.5 13.8C39.7 6.8 44.6 3.5 50 3.5C55.4 3.5 60.3 6.8 61.5 13.8C62.8 21.5 56.5 34 50 47Z" transform="rotate(300 50 50)"/>
    </g>
    <circle cx="50" cy="50" r="3.1" fill="#FFFFFF"/>
  </symbol>

  <!-- Pixel-Accurate Traced Pastel*Palettes Official Script Logo -->
  <symbol id="ic-pp-logo" viewBox="-10 -10 282 137">
    <path d="M68.0 2.0Q76.2 2.0 83.8 2.2Q91.4 2.4 95.2 3.2Q99.1 4.1 101.0 5.2Q102.9 6.2 103.9 7.2Q104.9 8.1 105.2 9.6Q105.5 11.1 105.4 13.2Q105.3 15.4 104.3 17.2Q103.2 19.1 100.2 21.6Q97.1 24.1 93.1 25.4Q89.1 26.6 81.6 27.6Q74.1 28.7 69.6 36.1Q65.0 43.6 62.0 46.1Q59.0 48.6 57.2 49.2Q55.4 49.7 52.2 49.9Q48.9 50.0 46.2 49.1Q43.4 48.1 41.7 46.8Q40.0 45.5 38.7 43.8Q37.5 42.0 36.9 40.2Q36.4 38.4 36.5 37.2Q36.6 36.1 37.7 34.8Q38.8 33.5 40.2 33.1Q41.6 32.8 43.3 33.9Q45.0 35.0 45.7 36.8Q46.4 38.6 45.9 40.5Q45.3 42.4 45.7 43.2Q46.2 44.1 47.4 44.4Q48.6 44.7 50.4 44.3Q52.1 43.8 54.0 42.4Q56.0 40.9 57.6 38.7Q59.1 36.6 61.5 32.0Q63.8 27.4 64.6 24.8Q65.4 22.1 64.9 22.0Q64.5 21.9 62.4 23.6Q60.4 25.3 58.4 26.4Q56.3 27.5 53.7 27.6Q51.1 27.7 49.0 27.1Q47.0 26.6 44.6 24.1Q42.2 21.6 41.7 20.5Q41.3 19.4 41.4 16.7Q41.5 14.0 42.5 12.0Q43.5 10.0 46.2 7.5Q48.8 5.0 51.7 4.0Q54.6 2.9 57.2 2.5Q59.9 2.0 68.0 2.0Z M234.6 11.3Q236.3 9.0 238.4 9.1Q240.4 9.2 241.1 10.4Q241.8 11.6 240.3 15.9Q238.7 20.1 235.4 26.7Q232.0 33.3 231.1 35.8Q230.2 38.4 230.3 38.7Q230.5 39.0 233.8 39.3Q237.1 39.5 237.8 40.2Q238.6 40.9 238.7 42.3Q238.8 43.6 237.2 45.5Q235.5 47.5 231.6 48.8Q227.6 50.2 225.6 50.3Q223.6 50.5 222.2 49.8Q220.9 49.2 220.2 48.3Q219.5 47.5 219.4 45.2Q219.4 42.9 226.2 28.3Q233.0 13.7 234.6 11.3Z M175.1 18.0Q179.0 15.5 180.8 15.5Q182.7 15.5 182.9 16.9Q183.1 18.3 185.1 18.3Q187.1 18.2 188.1 18.6Q189.0 19.0 189.7 19.8Q190.4 20.6 190.5 22.1Q190.6 23.5 189.3 25.0Q188.0 26.5 185.7 27.0Q183.5 27.5 181.9 27.0Q180.4 26.5 179.2 27.0Q178.0 27.5 176.4 30.2Q174.7 32.9 173.9 35.8Q173.2 38.6 173.6 39.0Q174.1 39.3 176.1 39.2Q178.1 39.1 179.0 39.6Q180.0 40.1 180.5 41.5Q181.0 42.9 180.5 44.2Q179.9 45.5 178.2 46.8Q176.6 48.2 174.7 48.8Q172.9 49.4 170.3 49.9Q167.6 50.5 166.3 50.2Q165.0 50.0 163.5 49.0Q162.0 48.0 161.8 46.4Q161.6 44.9 165.0 36.5Q168.4 28.1 166.3 27.1Q164.2 26.1 163.9 25.3Q163.6 24.6 164.3 23.9Q165.1 23.1 168.2 21.8Q171.3 20.6 175.1 18.0Z M113.7 20.6Q117.9 20.0 121.2 20.1Q124.4 20.2 125.2 20.6Q126.0 21.0 126.4 21.7Q126.9 22.4 123.9 28.7Q121.0 35.0 120.7 36.5Q120.5 38.1 124.2 38.8Q127.9 39.4 129.4 38.2Q131.0 37.0 132.5 37.0Q134.0 37.0 135.3 38.5Q136.5 40.0 136.7 42.3Q136.9 44.6 138.0 45.2Q139.1 45.8 141.4 45.8Q143.6 45.7 145.0 45.2Q146.4 44.7 147.1 44.0Q147.8 43.4 148.0 42.2Q148.3 41.1 147.7 40.3Q147.1 39.5 143.7 37.6Q140.4 35.8 138.5 34.0Q136.6 32.2 136.1 30.6Q135.7 29.1 136.3 26.8Q137.0 24.5 139.6 22.9Q142.1 21.4 145.3 20.7Q148.5 20.0 150.2 20.1Q151.9 20.3 155.2 21.6Q158.5 22.9 159.6 24.0Q160.7 25.1 161.1 26.6Q161.6 28.1 161.1 29.6Q160.7 31.1 159.6 31.8Q158.6 32.6 157.5 32.6Q156.4 32.7 155.0 31.8Q153.5 31.0 153.0 28.7Q152.5 26.5 151.8 25.8Q151.1 25.1 148.6 25.6Q146.0 26.0 145.2 27.1Q144.4 28.1 144.8 29.6Q145.2 31.1 148.4 32.7Q151.6 34.3 154.0 36.4Q156.3 38.6 156.8 40.5Q157.3 42.4 156.4 44.6Q155.4 46.8 152.5 48.3Q149.6 49.9 145.6 50.6Q141.6 51.3 137.8 50.5Q133.9 49.7 131.0 47.1Q128.1 44.5 126.2 46.0Q124.4 47.5 119.9 48.9Q115.4 50.4 114.4 50.3Q113.4 50.3 110.9 49.1Q108.5 48.0 105.9 48.9Q103.4 49.7 101.5 49.9Q99.6 50.1 98.4 49.9Q97.1 49.8 95.4 48.9Q93.6 48.0 92.5 45.8Q91.4 43.6 91.4 41.6Q91.4 39.6 91.9 38.0Q92.4 36.4 93.9 33.7Q95.5 31.0 98.5 28.0Q101.5 25.0 103.2 24.0Q105.0 22.9 107.2 22.1Q109.4 21.3 113.7 20.6Z M202.5 21.6Q205.2 21.0 209.1 20.8Q213.1 20.6 215.2 21.3Q217.3 22.0 218.2 23.0Q219.1 23.9 219.4 25.4Q219.7 26.9 219.1 28.9Q218.4 30.9 216.1 32.7Q213.8 34.4 215.2 35.9Q216.6 37.4 216.5 39.4Q216.3 41.4 214.9 43.2Q213.5 45.0 208.7 47.4Q203.9 49.8 201.5 50.3Q199.1 50.7 195.6 50.0Q192.1 49.3 190.1 47.7Q188.0 46.1 187.1 44.3Q186.2 42.6 186.1 41.3Q185.9 39.9 186.7 37.3Q187.4 34.6 188.9 32.3Q190.3 29.9 192.6 27.6Q194.9 25.3 197.4 23.8Q199.9 22.2 202.5 21.6Z M19.9 67.1Q22.7 66.5 34.6 66.3Q46.4 66.0 53.9 66.7Q61.4 67.4 65.2 69.2Q68.9 71.0 70.0 74.0Q71.0 77.0 70.3 79.0Q69.5 81.0 67.8 83.4Q66.1 85.7 60.6 88.1Q55.1 90.6 47.1 91.8Q39.1 92.9 38.3 93.7Q37.4 94.5 34.8 99.8Q32.1 105.1 29.8 107.6Q27.5 110.1 25.5 111.4Q23.4 112.7 20.4 113.5Q17.4 114.3 15.9 114.2Q14.4 114.2 12.0 113.5Q9.6 112.9 7.3 111.5Q5.0 110.1 3.6 107.9Q2.3 105.6 2.0 102.8Q1.8 99.9 3.0 98.5Q4.3 97.0 5.9 97.2Q7.6 97.3 8.9 98.4Q10.3 99.4 10.8 100.8Q11.3 102.1 10.7 104.2Q10.2 106.4 10.4 106.9Q10.5 107.4 12.0 108.0Q13.4 108.6 15.5 108.1Q17.6 107.5 20.9 104.2Q24.2 100.9 26.9 95.2Q29.5 89.5 30.1 87.3Q30.6 85.1 32.0 83.5Q33.5 81.8 35.3 77.8Q37.1 73.9 37.2 72.6Q37.2 71.4 35.9 71.0Q34.6 70.6 29.2 71.2Q23.9 71.7 21.0 73.4Q18.0 75.0 16.3 77.8Q14.5 80.5 14.9 83.1Q15.2 85.6 16.3 86.2Q17.4 86.9 18.4 86.7Q19.5 86.5 19.9 85.8Q20.4 85.1 20.1 83.8Q19.8 82.4 20.5 80.7Q21.1 79.1 22.1 78.3Q23.1 77.6 24.5 77.2Q25.9 76.9 27.0 77.2Q28.2 77.5 29.0 78.3Q29.8 79.1 30.1 81.7Q30.4 84.4 29.2 85.9Q27.9 87.3 24.8 89.3Q21.6 91.2 17.3 91.4Q13.0 91.5 10.8 89.6Q8.7 87.6 7.8 86.3Q7.0 85.0 6.5 83.3Q6.0 81.5 6.3 79.4Q6.6 77.4 7.8 75.2Q9.0 73.0 10.7 71.5Q12.4 70.0 14.7 68.9Q17.1 67.8 19.9 67.1Z M110.4 72.2Q111.9 71.0 113.7 71.3Q115.5 71.6 115.8 73.2Q116.2 74.9 114.5 79.2Q112.8 83.6 109.4 90.2Q106.0 96.9 105.8 98.4Q105.6 99.9 106.0 100.4Q106.5 101.0 108.4 101.2Q110.4 101.4 112.1 102.3Q113.9 103.2 115.3 99.7Q116.7 96.1 118.8 93.3Q121.0 90.4 125.1 87.4Q129.1 84.4 134.6 83.4Q140.1 82.5 142.7 83.1Q145.4 83.7 147.9 85.5Q150.4 87.4 151.8 86.4Q153.1 85.4 156.3 84.2Q159.5 83.0 163.7 80.2Q167.9 77.5 168.8 78.1Q169.6 78.6 169.5 81.3Q169.3 84.1 170.7 84.8Q172.1 85.5 176.1 84.6Q180.1 83.6 184.8 80.5Q189.4 77.4 190.2 77.3Q190.9 77.2 191.6 77.6Q192.4 78.1 192.9 79.1Q193.4 80.2 195.6 80.4Q197.9 80.6 199.0 81.3Q200.1 82.0 200.6 85.2Q201.0 88.5 206.7 85.9Q212.4 83.4 216.1 83.0Q219.9 82.7 222.3 83.1Q224.7 83.5 226.4 84.7Q228.1 86.0 228.6 87.7Q229.0 89.4 228.0 91.2Q227.1 93.0 225.5 94.5Q224.0 96.0 224.0 96.8Q223.9 97.5 225.3 98.8Q226.6 100.1 229.0 99.0Q231.4 97.9 232.9 98.4Q234.5 99.0 235.3 100.0Q236.1 100.9 236.1 103.5Q236.2 106.1 237.1 106.8Q238.1 107.5 241.1 107.0Q244.1 106.5 245.2 105.7Q246.3 104.9 246.7 103.9Q247.1 102.9 241.0 98.4Q235.0 94.0 234.3 91.7Q233.6 89.4 235.0 87.2Q236.4 85.0 239.7 83.5Q243.0 82.0 247.2 82.0Q251.3 82.0 254.6 83.5Q257.9 85.1 258.4 86.0Q259.0 87.0 259.2 88.8Q259.3 90.6 258.7 92.1Q258.1 93.5 256.7 94.0Q255.4 94.4 254.2 93.9Q253.1 93.3 252.3 92.4Q251.6 91.5 250.8 89.0Q250.0 86.5 247.6 86.8Q245.1 87.1 244.2 87.7Q243.2 88.4 242.9 89.3Q242.6 90.1 242.9 91.0Q243.2 91.9 247.8 94.7Q252.3 97.4 253.9 99.7Q255.6 102.0 255.8 102.8Q256.0 103.6 255.2 105.3Q254.5 107.1 253.3 108.3Q252.0 109.6 248.0 110.8Q243.9 112.0 238.6 111.8Q233.4 111.5 230.9 109.8Q228.4 108.0 227.2 105.8Q226.1 103.6 223.6 106.3Q221.0 109.0 217.2 110.4Q213.4 111.8 209.4 112.1Q205.4 112.4 202.7 111.7Q200.0 111.0 198.8 110.3Q197.5 109.5 196.6 108.5Q195.7 107.4 195.3 105.4Q194.9 103.4 195.6 100.1Q196.4 96.9 198.0 94.6Q199.7 92.4 200.1 91.1Q200.5 89.8 199.9 89.5Q199.4 89.1 194.6 88.9Q189.9 88.7 188.7 89.5Q187.5 90.3 185.3 95.3Q183.1 100.4 183.5 100.8Q183.9 101.2 185.9 101.2Q187.9 101.2 188.9 101.7Q190.0 102.1 190.6 103.4Q191.2 104.6 191.1 105.8Q191.0 107.0 189.7 108.2Q188.5 109.5 183.8 110.8Q179.1 112.2 177.1 112.1Q175.0 112.0 172.9 110.2Q170.8 108.4 174.3 100.2Q177.8 92.1 178.0 90.9Q178.3 89.6 177.3 89.2Q176.4 88.8 174.4 89.2Q172.4 89.6 170.0 89.5Q167.6 89.4 166.6 90.0Q165.5 90.6 163.9 93.3Q162.2 96.1 161.6 98.3Q161.0 100.5 161.4 100.9Q161.9 101.3 163.5 101.3Q165.1 101.2 166.8 101.8Q168.5 102.5 168.9 103.4Q169.3 104.4 169.2 106.2Q169.0 108.0 168.3 108.6Q167.6 109.2 163.6 110.4Q159.6 111.7 156.4 111.9Q153.1 112.2 151.8 111.6Q150.6 111.0 150.0 110.0Q149.5 109.0 150.2 106.2Q150.9 103.4 153.9 96.9Q157.0 90.5 156.3 89.8Q155.6 89.1 152.3 89.5Q149.0 89.9 148.0 91.6Q147.0 93.4 145.3 95.0Q143.7 96.6 144.8 98.6Q145.9 100.6 145.8 102.1Q145.7 103.6 143.4 106.2Q141.1 108.7 139.2 109.2Q137.4 109.7 135.9 110.6Q134.3 111.5 131.2 112.0Q128.1 112.4 125.8 112.2Q123.6 112.0 120.5 110.8Q117.4 109.6 115.8 107.8Q114.1 106.0 112.4 107.6Q110.6 109.2 106.1 110.8Q101.6 112.4 98.9 112.1Q96.1 111.8 94.1 110.4Q92.1 109.1 90.0 110.0Q87.9 111.0 84.5 111.5Q81.1 112.1 79.2 112.0Q77.4 111.9 75.2 111.0Q73.1 110.1 70.2 111.1Q67.4 112.1 65.1 112.2Q62.9 112.3 61.5 111.8Q60.1 111.4 58.7 110.0Q57.4 108.6 56.9 107.1Q56.5 105.6 56.6 104.0Q56.7 102.4 58.2 98.6Q59.8 94.9 63.2 90.7Q66.5 86.5 73.1 84.6Q79.6 82.8 83.4 82.5Q87.1 82.2 89.3 82.6Q91.5 83.0 92.0 83.8Q92.5 84.6 92.2 85.7Q92.0 86.9 91.0 88.2Q90.0 89.5 87.7 94.7Q85.5 99.9 85.9 100.4Q86.3 101.0 88.7 101.2Q91.1 101.4 92.8 102.3Q94.5 103.1 95.5 102.0Q96.5 100.9 102.7 87.2Q108.9 73.4 110.4 72.2Z M139.3 63.9C136.6 59.6 135.9 55.7 139.3 54.1C142.7 55.7 142.0 59.6 139.3 63.9ZM140.7 64.7C143.1 60.2 146.1 57.6 149.2 59.8C149.5 63.6 145.8 64.9 140.7 64.7ZM140.7 66.3C145.8 66.1 149.5 67.4 149.2 71.2C146.1 73.4 143.1 70.8 140.7 66.3ZM139.3 67.1C142.0 71.4 142.7 75.3 139.3 76.9C135.9 75.3 136.6 71.4 139.3 67.1ZM137.9 66.3C135.5 70.8 132.5 73.4 129.4 71.2C129.1 67.4 132.8 66.1 137.9 66.3ZM137.9 64.7C132.8 64.9 129.1 63.6 129.4 59.8C132.5 57.6 135.5 60.2 137.9 64.7Z" fill="#F8CAE0" stroke="#F8CAE0" stroke-width="14" stroke-linejoin="round" stroke-linecap="round"/>
    <path d="M68.0 2.0Q76.2 2.0 83.8 2.2Q91.4 2.4 95.2 3.2Q99.1 4.1 101.0 5.2Q102.9 6.2 103.9 7.2Q104.9 8.1 105.2 9.6Q105.5 11.1 105.4 13.2Q105.3 15.4 104.3 17.2Q103.2 19.1 100.2 21.6Q97.1 24.1 93.1 25.4Q89.1 26.6 81.6 27.6Q74.1 28.7 69.6 36.1Q65.0 43.6 62.0 46.1Q59.0 48.6 57.2 49.2Q55.4 49.7 52.2 49.9Q48.9 50.0 46.2 49.1Q43.4 48.1 41.7 46.8Q40.0 45.5 38.7 43.8Q37.5 42.0 36.9 40.2Q36.4 38.4 36.5 37.2Q36.6 36.1 37.7 34.8Q38.8 33.5 40.2 33.1Q41.6 32.8 43.3 33.9Q45.0 35.0 45.7 36.8Q46.4 38.6 45.9 40.5Q45.3 42.4 45.7 43.2Q46.2 44.1 47.4 44.4Q48.6 44.7 50.4 44.3Q52.1 43.8 54.0 42.4Q56.0 40.9 57.6 38.7Q59.1 36.6 61.5 32.0Q63.8 27.4 64.6 24.8Q65.4 22.1 64.9 22.0Q64.5 21.9 62.4 23.6Q60.4 25.3 58.4 26.4Q56.3 27.5 53.7 27.6Q51.1 27.7 49.0 27.1Q47.0 26.6 44.6 24.1Q42.2 21.6 41.7 20.5Q41.3 19.4 41.4 16.7Q41.5 14.0 42.5 12.0Q43.5 10.0 46.2 7.5Q48.8 5.0 51.7 4.0Q54.6 2.9 57.2 2.5Q59.9 2.0 68.0 2.0Z M234.6 11.3Q236.3 9.0 238.4 9.1Q240.4 9.2 241.1 10.4Q241.8 11.6 240.3 15.9Q238.7 20.1 235.4 26.7Q232.0 33.3 231.1 35.8Q230.2 38.4 230.3 38.7Q230.5 39.0 233.8 39.3Q237.1 39.5 237.8 40.2Q238.6 40.9 238.7 42.3Q238.8 43.6 237.2 45.5Q235.5 47.5 231.6 48.8Q227.6 50.2 225.6 50.3Q223.6 50.5 222.2 49.8Q220.9 49.2 220.2 48.3Q219.5 47.5 219.4 45.2Q219.4 42.9 226.2 28.3Q233.0 13.7 234.6 11.3Z M175.1 18.0Q179.0 15.5 180.8 15.5Q182.7 15.5 182.9 16.9Q183.1 18.3 185.1 18.3Q187.1 18.2 188.1 18.6Q189.0 19.0 189.7 19.8Q190.4 20.6 190.5 22.1Q190.6 23.5 189.3 25.0Q188.0 26.5 185.7 27.0Q183.5 27.5 181.9 27.0Q180.4 26.5 179.2 27.0Q178.0 27.5 176.4 30.2Q174.7 32.9 173.9 35.8Q173.2 38.6 173.6 39.0Q174.1 39.3 176.1 39.2Q178.1 39.1 179.0 39.6Q180.0 40.1 180.5 41.5Q181.0 42.9 180.5 44.2Q179.9 45.5 178.2 46.8Q176.6 48.2 174.7 48.8Q172.9 49.4 170.3 49.9Q167.6 50.5 166.3 50.2Q165.0 50.0 163.5 49.0Q162.0 48.0 161.8 46.4Q161.6 44.9 165.0 36.5Q168.4 28.1 166.3 27.1Q164.2 26.1 163.9 25.3Q163.6 24.6 164.3 23.9Q165.1 23.1 168.2 21.8Q171.3 20.6 175.1 18.0Z M113.7 20.6Q117.9 20.0 121.2 20.1Q124.4 20.2 125.2 20.6Q126.0 21.0 126.4 21.7Q126.9 22.4 123.9 28.7Q121.0 35.0 120.7 36.5Q120.5 38.1 124.2 38.8Q127.9 39.4 129.4 38.2Q131.0 37.0 132.5 37.0Q134.0 37.0 135.3 38.5Q136.5 40.0 136.7 42.3Q136.9 44.6 138.0 45.2Q139.1 45.8 141.4 45.8Q143.6 45.7 145.0 45.2Q146.4 44.7 147.1 44.0Q147.8 43.4 148.0 42.2Q148.3 41.1 147.7 40.3Q147.1 39.5 143.7 37.6Q140.4 35.8 138.5 34.0Q136.6 32.2 136.1 30.6Q135.7 29.1 136.3 26.8Q137.0 24.5 139.6 22.9Q142.1 21.4 145.3 20.7Q148.5 20.0 150.2 20.1Q151.9 20.3 155.2 21.6Q158.5 22.9 159.6 24.0Q160.7 25.1 161.1 26.6Q161.6 28.1 161.1 29.6Q160.7 31.1 159.6 31.8Q158.6 32.6 157.5 32.6Q156.4 32.7 155.0 31.8Q153.5 31.0 153.0 28.7Q152.5 26.5 151.8 25.8Q151.1 25.1 148.6 25.6Q146.0 26.0 145.2 27.1Q144.4 28.1 144.8 29.6Q145.2 31.1 148.4 32.7Q151.6 34.3 154.0 36.4Q156.3 38.6 156.8 40.5Q157.3 42.4 156.4 44.6Q155.4 46.8 152.5 48.3Q149.6 49.9 145.6 50.6Q141.6 51.3 137.8 50.5Q133.9 49.7 131.0 47.1Q128.1 44.5 126.2 46.0Q124.4 47.5 119.9 48.9Q115.4 50.4 114.4 50.3Q113.4 50.3 110.9 49.1Q108.5 48.0 105.9 48.9Q103.4 49.7 101.5 49.9Q99.6 50.1 98.4 49.9Q97.1 49.8 95.4 48.9Q93.6 48.0 92.5 45.8Q91.4 43.6 91.4 41.6Q91.4 39.6 91.9 38.0Q92.4 36.4 93.9 33.7Q95.5 31.0 98.5 28.0Q101.5 25.0 103.2 24.0Q105.0 22.9 107.2 22.1Q109.4 21.3 113.7 20.6Z M202.5 21.6Q205.2 21.0 209.1 20.8Q213.1 20.6 215.2 21.3Q217.3 22.0 218.2 23.0Q219.1 23.9 219.4 25.4Q219.7 26.9 219.1 28.9Q218.4 30.9 216.1 32.7Q213.8 34.4 215.2 35.9Q216.6 37.4 216.5 39.4Q216.3 41.4 214.9 43.2Q213.5 45.0 208.7 47.4Q203.9 49.8 201.5 50.3Q199.1 50.7 195.6 50.0Q192.1 49.3 190.1 47.7Q188.0 46.1 187.1 44.3Q186.2 42.6 186.1 41.3Q185.9 39.9 186.7 37.3Q187.4 34.6 188.9 32.3Q190.3 29.9 192.6 27.6Q194.9 25.3 197.4 23.8Q199.9 22.2 202.5 21.6Z M19.9 67.1Q22.7 66.5 34.6 66.3Q46.4 66.0 53.9 66.7Q61.4 67.4 65.2 69.2Q68.9 71.0 70.0 74.0Q71.0 77.0 70.3 79.0Q69.5 81.0 67.8 83.4Q66.1 85.7 60.6 88.1Q55.1 90.6 47.1 91.8Q39.1 92.9 38.3 93.7Q37.4 94.5 34.8 99.8Q32.1 105.1 29.8 107.6Q27.5 110.1 25.5 111.4Q23.4 112.7 20.4 113.5Q17.4 114.3 15.9 114.2Q14.4 114.2 12.0 113.5Q9.6 112.9 7.3 111.5Q5.0 110.1 3.6 107.9Q2.3 105.6 2.0 102.8Q1.8 99.9 3.0 98.5Q4.3 97.0 5.9 97.2Q7.6 97.3 8.9 98.4Q10.3 99.4 10.8 100.8Q11.3 102.1 10.7 104.2Q10.2 106.4 10.4 106.9Q10.5 107.4 12.0 108.0Q13.4 108.6 15.5 108.1Q17.6 107.5 20.9 104.2Q24.2 100.9 26.9 95.2Q29.5 89.5 30.1 87.3Q30.6 85.1 32.0 83.5Q33.5 81.8 35.3 77.8Q37.1 73.9 37.2 72.6Q37.2 71.4 35.9 71.0Q34.6 70.6 29.2 71.2Q23.9 71.7 21.0 73.4Q18.0 75.0 16.3 77.8Q14.5 80.5 14.9 83.1Q15.2 85.6 16.3 86.2Q17.4 86.9 18.4 86.7Q19.5 86.5 19.9 85.8Q20.4 85.1 20.1 83.8Q19.8 82.4 20.5 80.7Q21.1 79.1 22.1 78.3Q23.1 77.6 24.5 77.2Q25.9 76.9 27.0 77.2Q28.2 77.5 29.0 78.3Q29.8 79.1 30.1 81.7Q30.4 84.4 29.2 85.9Q27.9 87.3 24.8 89.3Q21.6 91.2 17.3 91.4Q13.0 91.5 10.8 89.6Q8.7 87.6 7.8 86.3Q7.0 85.0 6.5 83.3Q6.0 81.5 6.3 79.4Q6.6 77.4 7.8 75.2Q9.0 73.0 10.7 71.5Q12.4 70.0 14.7 68.9Q17.1 67.8 19.9 67.1Z M110.4 72.2Q111.9 71.0 113.7 71.3Q115.5 71.6 115.8 73.2Q116.2 74.9 114.5 79.2Q112.8 83.6 109.4 90.2Q106.0 96.9 105.8 98.4Q105.6 99.9 106.0 100.4Q106.5 101.0 108.4 101.2Q110.4 101.4 112.1 102.3Q113.9 103.2 115.3 99.7Q116.7 96.1 118.8 93.3Q121.0 90.4 125.1 87.4Q129.1 84.4 134.6 83.4Q140.1 82.5 142.7 83.1Q145.4 83.7 147.9 85.5Q150.4 87.4 151.8 86.4Q153.1 85.4 156.3 84.2Q159.5 83.0 163.7 80.2Q167.9 77.5 168.8 78.1Q169.6 78.6 169.5 81.3Q169.3 84.1 170.7 84.8Q172.1 85.5 176.1 84.6Q180.1 83.6 184.8 80.5Q189.4 77.4 190.2 77.3Q190.9 77.2 191.6 77.6Q192.4 78.1 192.9 79.1Q193.4 80.2 195.6 80.4Q197.9 80.6 199.0 81.3Q200.1 82.0 200.6 85.2Q201.0 88.5 206.7 85.9Q212.4 83.4 216.1 83.0Q219.9 82.7 222.3 83.1Q224.7 83.5 226.4 84.7Q228.1 86.0 228.6 87.7Q229.0 89.4 228.0 91.2Q227.1 93.0 225.5 94.5Q224.0 96.0 224.0 96.8Q223.9 97.5 225.3 98.8Q226.6 100.1 229.0 99.0Q231.4 97.9 232.9 98.4Q234.5 99.0 235.3 100.0Q236.1 100.9 236.1 103.5Q236.2 106.1 237.1 106.8Q238.1 107.5 241.1 107.0Q244.1 106.5 245.2 105.7Q246.3 104.9 246.7 103.9Q247.1 102.9 241.0 98.4Q235.0 94.0 234.3 91.7Q233.6 89.4 235.0 87.2Q236.4 85.0 239.7 83.5Q243.0 82.0 247.2 82.0Q251.3 82.0 254.6 83.5Q257.9 85.1 258.4 86.0Q259.0 87.0 259.2 88.8Q259.3 90.6 258.7 92.1Q258.1 93.5 256.7 94.0Q255.4 94.4 254.2 93.9Q253.1 93.3 252.3 92.4Q251.6 91.5 250.8 89.0Q250.0 86.5 247.6 86.8Q245.1 87.1 244.2 87.7Q243.2 88.4 242.9 89.3Q242.6 90.1 242.9 91.0Q243.2 91.9 247.8 94.7Q252.3 97.4 253.9 99.7Q255.6 102.0 255.8 102.8Q256.0 103.6 255.2 105.3Q254.5 107.1 253.3 108.3Q252.0 109.6 248.0 110.8Q243.9 112.0 238.6 111.8Q233.4 111.5 230.9 109.8Q228.4 108.0 227.2 105.8Q226.1 103.6 223.6 106.3Q221.0 109.0 217.2 110.4Q213.4 111.8 209.4 112.1Q205.4 112.4 202.7 111.7Q200.0 111.0 198.8 110.3Q197.5 109.5 196.6 108.5Q195.7 107.4 195.3 105.4Q194.9 103.4 195.6 100.1Q196.4 96.9 198.0 94.6Q199.7 92.4 200.1 91.1Q200.5 89.8 199.9 89.5Q199.4 89.1 194.6 88.9Q189.9 88.7 188.7 89.5Q187.5 90.3 185.3 95.3Q183.1 100.4 183.5 100.8Q183.9 101.2 185.9 101.2Q187.9 101.2 188.9 101.7Q190.0 102.1 190.6 103.4Q191.2 104.6 191.1 105.8Q191.0 107.0 189.7 108.2Q188.5 109.5 183.8 110.8Q179.1 112.2 177.1 112.1Q175.0 112.0 172.9 110.2Q170.8 108.4 174.3 100.2Q177.8 92.1 178.0 90.9Q178.3 89.6 177.3 89.2Q176.4 88.8 174.4 89.2Q172.4 89.6 170.0 89.5Q167.6 89.4 166.6 90.0Q165.5 90.6 163.9 93.3Q162.2 96.1 161.6 98.3Q161.0 100.5 161.4 100.9Q161.9 101.3 163.5 101.3Q165.1 101.2 166.8 101.8Q168.5 102.5 168.9 103.4Q169.3 104.4 169.2 106.2Q169.0 108.0 168.3 108.6Q167.6 109.2 163.6 110.4Q159.6 111.7 156.4 111.9Q153.1 112.2 151.8 111.6Q150.6 111.0 150.0 110.0Q149.5 109.0 150.2 106.2Q150.9 103.4 153.9 96.9Q157.0 90.5 156.3 89.8Q155.6 89.1 152.3 89.5Q149.0 89.9 148.0 91.6Q147.0 93.4 145.3 95.0Q143.7 96.6 144.8 98.6Q145.9 100.6 145.8 102.1Q145.7 103.6 143.4 106.2Q141.1 108.7 139.2 109.2Q137.4 109.7 135.9 110.6Q134.3 111.5 131.2 112.0Q128.1 112.4 125.8 112.2Q123.6 112.0 120.5 110.8Q117.4 109.6 115.8 107.8Q114.1 106.0 112.4 107.6Q110.6 109.2 106.1 110.8Q101.6 112.4 98.9 112.1Q96.1 111.8 94.1 110.4Q92.1 109.1 90.0 110.0Q87.9 111.0 84.5 111.5Q81.1 112.1 79.2 112.0Q77.4 111.9 75.2 111.0Q73.1 110.1 70.2 111.1Q67.4 112.1 65.1 112.2Q62.9 112.3 61.5 111.8Q60.1 111.4 58.7 110.0Q57.4 108.6 56.9 107.1Q56.5 105.6 56.6 104.0Q56.7 102.4 58.2 98.6Q59.8 94.9 63.2 90.7Q66.5 86.5 73.1 84.6Q79.6 82.8 83.4 82.5Q87.1 82.2 89.3 82.6Q91.5 83.0 92.0 83.8Q92.5 84.6 92.2 85.7Q92.0 86.9 91.0 88.2Q90.0 89.5 87.7 94.7Q85.5 99.9 85.9 100.4Q86.3 101.0 88.7 101.2Q91.1 101.4 92.8 102.3Q94.5 103.1 95.5 102.0Q96.5 100.9 102.7 87.2Q108.9 73.4 110.4 72.2Z M139.3 63.9C136.6 59.6 135.9 55.7 139.3 54.1C142.7 55.7 142.0 59.6 139.3 63.9ZM140.7 64.7C143.1 60.2 146.1 57.6 149.2 59.8C149.5 63.6 145.8 64.9 140.7 64.7ZM140.7 66.3C145.8 66.1 149.5 67.4 149.2 71.2C146.1 73.4 143.1 70.8 140.7 66.3ZM139.3 67.1C142.0 71.4 142.7 75.3 139.3 76.9C135.9 75.3 136.6 71.4 139.3 67.1ZM137.9 66.3C135.5 70.8 132.5 73.4 129.4 71.2C129.1 67.4 132.8 66.1 137.9 66.3ZM137.9 64.7C132.8 64.9 129.1 63.6 129.4 59.8C132.5 57.6 135.5 60.2 137.9 64.7Z" fill="#FFFFFF" stroke="#FFFFFF" stroke-width="8.5" stroke-linejoin="round" stroke-linecap="round"/>
    <path d="M68.0 2.0Q76.2 2.0 83.8 2.2Q91.4 2.4 95.2 3.2Q99.1 4.1 101.0 5.2Q102.9 6.2 103.9 7.2Q104.9 8.1 105.2 9.6Q105.5 11.1 105.4 13.2Q105.3 15.4 104.3 17.2Q103.2 19.1 100.2 21.6Q97.1 24.1 93.1 25.4Q89.1 26.6 81.6 27.6Q74.1 28.7 69.6 36.1Q65.0 43.6 62.0 46.1Q59.0 48.6 57.2 49.2Q55.4 49.7 52.2 49.9Q48.9 50.0 46.2 49.1Q43.4 48.1 41.7 46.8Q40.0 45.5 38.7 43.8Q37.5 42.0 36.9 40.2Q36.4 38.4 36.5 37.2Q36.6 36.1 37.7 34.8Q38.8 33.5 40.2 33.1Q41.6 32.8 43.3 33.9Q45.0 35.0 45.7 36.8Q46.4 38.6 45.9 40.5Q45.3 42.4 45.7 43.2Q46.2 44.1 47.4 44.4Q48.6 44.7 50.4 44.3Q52.1 43.8 54.0 42.4Q56.0 40.9 57.6 38.7Q59.1 36.6 61.5 32.0Q63.8 27.4 64.6 24.8Q65.4 22.1 64.9 22.0Q64.5 21.9 62.4 23.6Q60.4 25.3 58.4 26.4Q56.3 27.5 53.7 27.6Q51.1 27.7 49.0 27.1Q47.0 26.6 44.6 24.1Q42.2 21.6 41.7 20.5Q41.3 19.4 41.4 16.7Q41.5 14.0 42.5 12.0Q43.5 10.0 46.2 7.5Q48.8 5.0 51.7 4.0Q54.6 2.9 57.2 2.5Q59.9 2.0 68.0 2.0Z M70.4 6.6Q68.9 6.4 65.9 6.6Q62.9 6.8 59.2 8.1Q55.4 9.5 52.6 12.6Q49.7 15.6 49.5 17.4Q49.4 19.1 49.8 20.3Q50.2 21.4 51.2 22.1Q52.1 22.8 53.2 22.6Q54.3 22.4 54.8 21.7Q55.3 20.9 55.5 18.6Q55.8 16.4 56.6 15.2Q57.5 14.0 58.8 13.4Q60.1 12.9 62.1 13.4Q64.0 14.0 64.7 15.2Q65.3 16.4 65.4 18.3Q65.5 20.2 66.3 19.9Q67.0 19.6 69.2 16.0Q71.3 12.4 71.9 10.4Q72.5 8.5 72.2 7.6Q71.9 6.7 70.4 6.6Z M88.0 7.0Q85.9 6.9 84.7 7.7Q83.5 8.5 81.4 12.7Q79.2 16.9 78.7 18.6Q78.2 20.4 78.7 21.3Q79.1 22.3 80.4 22.4Q81.6 22.4 85.1 21.6Q88.6 20.8 90.7 19.7Q92.7 18.6 94.4 16.8Q96.0 15.0 96.0 13.2Q96.1 11.4 95.1 10.2Q94.2 9.0 92.1 8.0Q90.1 7.1 88.0 7.0Z M234.6 11.3Q236.3 9.0 238.4 9.1Q240.4 9.2 241.1 10.4Q241.8 11.6 240.3 15.9Q238.7 20.1 235.4 26.7Q232.0 33.3 231.1 35.8Q230.2 38.4 230.3 38.7Q230.5 39.0 233.8 39.3Q237.1 39.5 237.8 40.2Q238.6 40.9 238.7 42.3Q238.8 43.6 237.2 45.5Q235.5 47.5 231.6 48.8Q227.6 50.2 225.6 50.3Q223.6 50.5 222.2 49.8Q220.9 49.2 220.2 48.3Q219.5 47.5 219.4 45.2Q219.4 42.9 226.2 28.3Q233.0 13.7 234.6 11.3Z M175.1 18.0Q179.0 15.5 180.8 15.5Q182.7 15.5 182.9 16.9Q183.1 18.3 185.1 18.3Q187.1 18.2 188.1 18.6Q189.0 19.0 189.7 19.8Q190.4 20.6 190.5 22.1Q190.6 23.5 189.3 25.0Q188.0 26.5 185.7 27.0Q183.5 27.5 181.9 27.0Q180.4 26.5 179.2 27.0Q178.0 27.5 176.4 30.2Q174.7 32.9 173.9 35.8Q173.2 38.6 173.6 39.0Q174.1 39.3 176.1 39.2Q178.1 39.1 179.0 39.6Q180.0 40.1 180.5 41.5Q181.0 42.9 180.5 44.2Q179.9 45.5 178.2 46.8Q176.6 48.2 174.7 48.8Q172.9 49.4 170.3 49.9Q167.6 50.5 166.3 50.2Q165.0 50.0 163.5 49.0Q162.0 48.0 161.8 46.4Q161.6 44.9 165.0 36.5Q168.4 28.1 166.3 27.1Q164.2 26.1 163.9 25.3Q163.6 24.6 164.3 23.9Q165.1 23.1 168.2 21.8Q171.3 20.6 175.1 18.0Z M113.7 20.6Q117.9 20.0 121.2 20.1Q124.4 20.2 125.2 20.6Q126.0 21.0 126.4 21.7Q126.9 22.4 123.9 28.7Q121.0 35.0 120.7 36.5Q120.5 38.1 124.2 38.8Q127.9 39.4 129.4 38.2Q131.0 37.0 132.5 37.0Q134.0 37.0 135.3 38.5Q136.5 40.0 136.7 42.3Q136.9 44.6 138.0 45.2Q139.1 45.8 141.4 45.8Q143.6 45.7 145.0 45.2Q146.4 44.7 147.1 44.0Q147.8 43.4 148.0 42.2Q148.3 41.1 147.7 40.3Q147.1 39.5 143.7 37.6Q140.4 35.8 138.5 34.0Q136.6 32.2 136.1 30.6Q135.7 29.1 136.3 26.8Q137.0 24.5 139.6 22.9Q142.1 21.4 145.3 20.7Q148.5 20.0 150.2 20.1Q151.9 20.3 155.2 21.6Q158.5 22.9 159.6 24.0Q160.7 25.1 161.1 26.6Q161.6 28.1 161.1 29.6Q160.7 31.1 159.6 31.8Q158.6 32.6 157.5 32.6Q156.4 32.7 155.0 31.8Q153.5 31.0 153.0 28.7Q152.5 26.5 151.8 25.8Q151.1 25.1 148.6 25.6Q146.0 26.0 145.2 27.1Q144.4 28.1 144.8 29.6Q145.2 31.1 148.4 32.7Q151.6 34.3 154.0 36.4Q156.3 38.6 156.8 40.5Q157.3 42.4 156.4 44.6Q155.4 46.8 152.5 48.3Q149.6 49.9 145.6 50.6Q141.6 51.3 137.8 50.5Q133.9 49.7 131.0 47.1Q128.1 44.5 126.2 46.0Q124.4 47.5 119.9 48.9Q115.4 50.4 114.4 50.3Q113.4 50.3 110.9 49.1Q108.5 48.0 105.9 48.9Q103.4 49.7 101.5 49.9Q99.6 50.1 98.4 49.9Q97.1 49.8 95.4 48.9Q93.6 48.0 92.5 45.8Q91.4 43.6 91.4 41.6Q91.4 39.6 91.9 38.0Q92.4 36.4 93.9 33.7Q95.5 31.0 98.5 28.0Q101.5 25.0 103.2 24.0Q105.0 22.9 107.2 22.1Q109.4 21.3 113.7 20.6Z M202.5 21.6Q205.2 21.0 209.1 20.8Q213.1 20.6 215.2 21.3Q217.3 22.0 218.2 23.0Q219.1 23.9 219.4 25.4Q219.7 26.9 219.1 28.9Q218.4 30.9 216.1 32.7Q213.8 34.4 215.2 35.9Q216.6 37.4 216.5 39.4Q216.3 41.4 214.9 43.2Q213.5 45.0 208.7 47.4Q203.9 49.8 201.5 50.3Q199.1 50.7 195.6 50.0Q192.1 49.3 190.1 47.7Q188.0 46.1 187.1 44.3Q186.2 42.6 186.1 41.3Q185.9 39.9 186.7 37.3Q187.4 34.6 188.9 32.3Q190.3 29.9 192.6 27.6Q194.9 25.3 197.4 23.8Q199.9 22.2 202.5 21.6Z M209.5 23.9Q208.4 23.9 205.5 25.2Q202.5 26.5 200.2 29.2Q197.9 32.0 197.9 32.7Q197.9 33.5 199.1 33.9Q200.4 34.2 202.0 34.0Q203.6 33.9 206.4 32.4Q209.1 31.0 210.3 29.6Q211.4 28.3 211.7 27.4Q212.0 26.4 211.3 25.1Q210.6 23.9 209.5 23.9Z M115.7 26.1Q115.0 25.9 112.5 26.9Q109.9 27.9 108.2 29.2Q106.5 30.5 104.2 33.0Q102.0 35.5 101.0 38.0Q99.9 40.4 100.5 42.2Q101.0 44.0 101.7 44.3Q102.5 44.5 103.5 44.3Q104.5 44.0 107.3 42.3Q110.2 40.6 113.1 34.8Q116.1 29.1 116.3 27.7Q116.5 26.3 115.7 26.1Z M207.4 36.8Q206.9 36.5 205.2 37.2Q203.4 37.9 200.0 38.2Q196.5 38.6 196.1 39.1Q195.7 39.6 195.8 41.1Q195.8 42.6 197.1 43.5Q198.4 44.5 199.9 44.8Q201.4 45.2 203.9 44.8Q206.4 44.4 207.2 43.5Q208.0 42.6 207.9 39.8Q207.8 37.1 207.4 36.8Z M19.9 67.1Q22.7 66.5 34.6 66.3Q46.4 66.0 53.9 66.7Q61.4 67.4 65.2 69.2Q68.9 71.0 70.0 74.0Q71.0 77.0 70.3 79.0Q69.5 81.0 67.8 83.4Q66.1 85.7 60.6 88.1Q55.1 90.6 47.1 91.8Q39.1 92.9 38.3 93.7Q37.4 94.5 34.8 99.8Q32.1 105.1 29.8 107.6Q27.5 110.1 25.5 111.4Q23.4 112.7 20.4 113.5Q17.4 114.3 15.9 114.2Q14.4 114.2 12.0 113.5Q9.6 112.9 7.3 111.5Q5.0 110.1 3.6 107.9Q2.3 105.6 2.0 102.8Q1.8 99.9 3.0 98.5Q4.3 97.0 5.9 97.2Q7.6 97.3 8.9 98.4Q10.3 99.4 10.8 100.8Q11.3 102.1 10.7 104.2Q10.2 106.4 10.4 106.9Q10.5 107.4 12.0 108.0Q13.4 108.6 15.5 108.1Q17.6 107.5 20.9 104.2Q24.2 100.9 26.9 95.2Q29.5 89.5 30.1 87.3Q30.6 85.1 32.0 83.5Q33.5 81.8 35.3 77.8Q37.1 73.9 37.2 72.6Q37.2 71.4 35.9 71.0Q34.6 70.6 29.2 71.2Q23.9 71.7 21.0 73.4Q18.0 75.0 16.3 77.8Q14.5 80.5 14.9 83.1Q15.2 85.6 16.3 86.2Q17.4 86.9 18.4 86.7Q19.5 86.5 19.9 85.8Q20.4 85.1 20.1 83.8Q19.8 82.4 20.5 80.7Q21.1 79.1 22.1 78.3Q23.1 77.6 24.5 77.2Q25.9 76.9 27.0 77.2Q28.2 77.5 29.0 78.3Q29.8 79.1 30.1 81.7Q30.4 84.4 29.2 85.9Q27.9 87.3 24.8 89.3Q21.6 91.2 17.3 91.4Q13.0 91.5 10.8 89.6Q8.7 87.6 7.8 86.3Q7.0 85.0 6.5 83.3Q6.0 81.5 6.3 79.4Q6.6 77.4 7.8 75.2Q9.0 73.0 10.7 71.5Q12.4 70.0 14.7 68.9Q17.1 67.8 19.9 67.1Z M53.0 71.1Q51.4 70.9 50.7 71.3Q49.9 71.7 48.1 74.3Q46.3 76.9 44.6 80.4Q43.0 84.0 42.9 84.7Q42.8 85.4 43.2 85.8Q43.6 86.2 44.8 86.4Q46.0 86.5 49.8 85.6Q53.6 84.8 55.7 83.6Q57.9 82.5 59.2 81.0Q60.5 79.5 60.8 77.9Q61.1 76.4 60.5 75.3Q59.9 74.2 57.3 72.7Q54.6 71.3 53.0 71.1Z M110.4 72.2Q111.9 71.0 113.7 71.3Q115.5 71.6 115.8 73.2Q116.2 74.9 114.5 79.2Q112.8 83.6 109.4 90.2Q106.0 96.9 105.8 98.4Q105.6 99.9 106.0 100.4Q106.5 101.0 108.4 101.2Q110.4 101.4 112.1 102.3Q113.9 103.2 115.3 99.7Q116.7 96.1 118.8 93.3Q121.0 90.4 125.1 87.4Q129.1 84.4 134.6 83.4Q140.1 82.5 142.7 83.1Q145.4 83.7 147.9 85.5Q150.4 87.4 151.8 86.4Q153.1 85.4 156.3 84.2Q159.5 83.0 163.7 80.2Q167.9 77.5 168.8 78.1Q169.6 78.6 169.5 81.3Q169.3 84.1 170.7 84.8Q172.1 85.5 176.1 84.6Q180.1 83.6 184.8 80.5Q189.4 77.4 190.2 77.3Q190.9 77.2 191.6 77.6Q192.4 78.1 192.9 79.1Q193.4 80.2 195.6 80.4Q197.9 80.6 199.0 81.3Q200.1 82.0 200.6 85.2Q201.0 88.5 206.7 85.9Q212.4 83.4 216.1 83.0Q219.9 82.7 222.3 83.1Q224.7 83.5 226.4 84.7Q228.1 86.0 228.6 87.7Q229.0 89.4 228.0 91.2Q227.1 93.0 225.5 94.5Q224.0 96.0 224.0 96.8Q223.9 97.5 225.3 98.8Q226.6 100.1 229.0 99.0Q231.4 97.9 232.9 98.4Q234.5 99.0 235.3 100.0Q236.1 100.9 236.1 103.5Q236.2 106.1 237.1 106.8Q238.1 107.5 241.1 107.0Q244.1 106.5 245.2 105.7Q246.3 104.9 246.7 103.9Q247.1 102.9 241.0 98.4Q235.0 94.0 234.3 91.7Q233.6 89.4 235.0 87.2Q236.4 85.0 239.7 83.5Q243.0 82.0 247.2 82.0Q251.3 82.0 254.6 83.5Q257.9 85.1 258.4 86.0Q259.0 87.0 259.2 88.8Q259.3 90.6 258.7 92.1Q258.1 93.5 256.7 94.0Q255.4 94.4 254.2 93.9Q253.1 93.3 252.3 92.4Q251.6 91.5 250.8 89.0Q250.0 86.5 247.6 86.8Q245.1 87.1 244.2 87.7Q243.2 88.4 242.9 89.3Q242.6 90.1 242.9 91.0Q243.2 91.9 247.8 94.7Q252.3 97.4 253.9 99.7Q255.6 102.0 255.8 102.8Q256.0 103.6 255.2 105.3Q254.5 107.1 253.3 108.3Q252.0 109.6 248.0 110.8Q243.9 112.0 238.6 111.8Q233.4 111.5 230.9 109.8Q228.4 108.0 227.2 105.8Q226.1 103.6 223.6 106.3Q221.0 109.0 217.2 110.4Q213.4 111.8 209.4 112.1Q205.4 112.4 202.7 111.7Q200.0 111.0 198.8 110.3Q197.5 109.5 196.6 108.5Q195.7 107.4 195.3 105.4Q194.9 103.4 195.6 100.1Q196.4 96.9 198.0 94.6Q199.7 92.4 200.1 91.1Q200.5 89.8 199.9 89.5Q199.4 89.1 194.6 88.9Q189.9 88.7 188.7 89.5Q187.5 90.3 185.3 95.3Q183.1 100.4 183.5 100.8Q183.9 101.2 185.9 101.2Q187.9 101.2 188.9 101.7Q190.0 102.1 190.6 103.4Q191.2 104.6 191.1 105.8Q191.0 107.0 189.7 108.2Q188.5 109.5 183.8 110.8Q179.1 112.2 177.1 112.1Q175.0 112.0 172.9 110.2Q170.8 108.4 174.3 100.2Q177.8 92.1 178.0 90.9Q178.3 89.6 177.3 89.2Q176.4 88.8 174.4 89.2Q172.4 89.6 170.0 89.5Q167.6 89.4 166.6 90.0Q165.5 90.6 163.9 93.3Q162.2 96.1 161.6 98.3Q161.0 100.5 161.4 100.9Q161.9 101.3 163.5 101.3Q165.1 101.2 166.8 101.8Q168.5 102.5 168.9 103.4Q169.3 104.4 169.2 106.2Q169.0 108.0 168.3 108.6Q167.6 109.2 163.6 110.4Q159.6 111.7 156.4 111.9Q153.1 112.2 151.8 111.6Q150.6 111.0 150.0 110.0Q149.5 109.0 150.2 106.2Q150.9 103.4 153.9 96.9Q157.0 90.5 156.3 89.8Q155.6 89.1 152.3 89.5Q149.0 89.9 148.0 91.6Q147.0 93.4 145.3 95.0Q143.7 96.6 144.8 98.6Q145.9 100.6 145.8 102.1Q145.7 103.6 143.4 106.2Q141.1 108.7 139.2 109.2Q137.4 109.7 135.9 110.6Q134.3 111.5 131.2 112.0Q128.1 112.4 125.8 112.2Q123.6 112.0 120.5 110.8Q117.4 109.6 115.8 107.8Q114.1 106.0 112.4 107.6Q110.6 109.2 106.1 110.8Q101.6 112.4 98.9 112.1Q96.1 111.8 94.1 110.4Q92.1 109.1 90.0 110.0Q87.9 111.0 84.5 111.5Q81.1 112.1 79.2 112.0Q77.4 111.9 75.2 111.0Q73.1 110.1 70.2 111.1Q67.4 112.1 65.1 112.2Q62.9 112.3 61.5 111.8Q60.1 111.4 58.7 110.0Q57.4 108.6 56.9 107.1Q56.5 105.6 56.6 104.0Q56.7 102.4 58.2 98.6Q59.8 94.9 63.2 90.7Q66.5 86.5 73.1 84.6Q79.6 82.8 83.4 82.5Q87.1 82.2 89.3 82.6Q91.5 83.0 92.0 83.8Q92.5 84.6 92.2 85.7Q92.0 86.9 91.0 88.2Q90.0 89.5 87.7 94.7Q85.5 99.9 85.9 100.4Q86.3 101.0 88.7 101.2Q91.1 101.4 92.8 102.3Q94.5 103.1 95.5 102.0Q96.5 100.9 102.7 87.2Q108.9 73.4 110.4 72.2Z M138.3 85.3Q137.4 85.3 134.2 87.2Q131.1 89.2 129.0 91.8Q126.9 94.5 127.1 95.2Q127.2 95.9 128.0 96.4Q128.9 96.8 130.4 96.6Q131.9 96.5 135.5 94.5Q139.0 92.5 139.8 91.5Q140.5 90.5 140.8 89.0Q141.0 87.5 140.1 86.4Q139.1 85.3 138.3 85.3Z M216.9 85.8Q215.5 86.0 212.5 88.3Q209.5 90.6 208.4 92.7Q207.2 94.9 207.3 95.5Q207.5 96.0 208.4 96.4Q209.4 96.8 211.6 96.3Q213.9 95.8 216.8 93.7Q219.7 91.6 220.3 90.3Q221.0 88.9 220.7 87.8Q220.5 86.6 219.4 86.1Q218.4 85.6 216.9 85.8Z M80.9 88.0Q80.0 88.0 76.7 89.7Q73.5 91.4 71.0 94.0Q68.6 96.5 67.0 99.3Q65.4 102.1 65.4 103.2Q65.3 104.4 65.9 105.3Q66.4 106.2 67.4 106.4Q68.4 106.7 70.0 106.3Q71.6 105.9 73.7 104.2Q75.7 102.6 77.9 98.7Q80.1 94.8 81.1 92.1Q82.1 89.4 82.0 88.7Q81.8 88.0 80.9 88.0Z M133.4 100.0Q131.9 100.0 128.5 100.4Q125.2 100.9 124.8 102.1Q124.5 103.4 124.9 104.4Q125.2 105.4 126.9 106.2Q128.6 106.9 132.1 106.7Q135.5 106.4 136.0 105.6Q136.5 104.8 136.5 102.9Q136.5 101.0 135.7 100.5Q135.0 100.0 133.4 100.0Z M213.2 99.8Q212.0 100.0 208.5 100.5Q205.0 101.0 204.7 101.8Q204.4 102.6 204.9 104.1Q205.5 105.6 206.3 106.2Q207.1 106.7 208.8 106.9Q210.4 107.2 213.2 106.6Q216.0 106.0 216.4 105.5Q216.7 104.9 216.6 102.6Q216.4 100.3 215.4 99.9Q214.4 99.6 213.2 99.8Z M139.3 63.9C136.6 59.6 135.9 55.7 139.3 54.1C142.7 55.7 142.0 59.6 139.3 63.9ZM140.7 64.7C143.1 60.2 146.1 57.6 149.2 59.8C149.5 63.6 145.8 64.9 140.7 64.7ZM140.7 66.3C145.8 66.1 149.5 67.4 149.2 71.2C146.1 73.4 143.1 70.8 140.7 66.3ZM139.3 67.1C142.0 71.4 142.7 75.3 139.3 76.9C135.9 75.3 136.6 71.4 139.3 67.1ZM137.9 66.3C135.5 70.8 132.5 73.4 129.4 71.2C129.1 67.4 132.8 66.1 137.9 66.3ZM137.9 64.7C132.8 64.9 129.1 63.6 129.4 59.8C132.5 57.6 135.5 60.2 137.9 64.7Z" fill-rule="evenodd" fill="#EA5F9E"/>
  </symbol>
</svg>

<header>
  <div class="header-row" style="justify-content:space-between;">
    <div class="space-seg">
      <button class="seg-btn active-shoot" id="tabShoot" onclick="switchSpace('shoot')"><svg class="ico"><use href="#ic-camera"/></svg>拍摄库</button>
      <button class="seg-btn" id="tabPrivate" onclick="switchSpace('private')"><svg class="ico"><use href="#ic-vault"/></svg>私人库</button>
    </div>
    <div style="display:flex;gap:5px;flex-shrink:0;">
      <button class="btn" id="btnSelect" onclick="toggleSelectMode()"><svg class="ico"><use href="#ic-batch"/></svg>批量</button>
      <button class="btn icon-only" onclick="openSmbModal()" title="SMB 网络存储与图库配置"><svg class="ico"><use href="#ic-smb"/></svg></button>
      <button class="btn icon-only" onclick="openThemeModal()" title="外观与配色"><svg class="ico ico-theme-default"><use href="#ic-palette"/></svg><svg class="ico ico-theme-hina"><use href="#ic-hina"/></svg></button>
      <button class="btn icon-only" onclick="openQrModal()" title="手机扫码连接"><svg class="ico"><use href="#ic-phone"/></svg></button>
    </div>
  </div>
  <div class="header-row grow">
    <button class="btn" id="btnFolder" onclick="openFolderModal()"><svg class="ico"><use href="#ic-folder"/></svg><span>文件夹</span></button>
    <button class="btn" id="btnMobileTags" onclick="toggleMobileSidebar()"><svg class="ico"><use href="#ic-tag"/></svg>标签</button>
    <div class="search-wrap">
      <input class="search-input" id="q" placeholder="搜索文件名 / 目录 / 标签..." oninput="debouncedLoad()" />
    </div>
  </div>
</header>

<!-- Mobile-first Quick Bookmarks Strip (wraps cleanly, zero horizontal overflow) -->
<div class="bm-strip" id="mobileBmStrip">
  <span class="bm-strip-label"><svg class="ico ico-sm"><use href="#ic-star"/></svg> 收藏</span>
  <div id="mobileBmList" style="display:contents;"></div>
  <button class="bm-add-chip" id="mobileBmAdd" onclick="saveCurrentBookmark()">+ 收藏当前</button>
</div>

<div class="workspace">
  <aside class="sidebar" id="sidebar">
    <div class="hina-brand-banner" onclick="quickToggleLightDark(event)" title="点击一键切换日间晴空 / 星夜冰川模式">
      <div style="display:flex;align-items:center;gap:8px;min-width:0;">
        <svg class="ico" style="width:28px;height:28px;"><use href="#ic-hina"/></svg>
        <svg style="width:112px;height:44px;display:block;flex-shrink:0;"><use href="#ic-pp-logo"/></svg>
      </div>
      <span class="hina-five-dots" title="点击切换深浅模式">
        <i style="background:#ff88b8;"></i><i style="background:#4ddcc8;"></i><i style="background:#f7d266;"></i><i style="background:#8ad97b;"></i><i style="background:#b8a8f8;"></i>
      </span>
    </div>
    <div class="bm-box-desktop">
      <div class="sidebar-head">
        <h4>⭐ 收藏路径</h4>
        <button class="btn gold" style="padding:3px 8px;font-size:11px;" onclick="saveCurrentBookmark()">+ 收藏当前</button>
      </div>
      <div id="bmListDesktop" style="font-size:11.5px;color:var(--text-faint);">暂无收藏</div>
    </div>

    <div class="sidebar-head">
      <h4>多维标签（蓝=AND · 红=NOT）</h4>
      <button class="btn" style="padding:3px 9px;font-size:11px;" onclick="clearFilters()">重置</button>
    </div>
    <div id="nsPanel" style="font-size:12px;color:var(--text-sub);">加载标签树...</div>
  </aside>

  <main class="main-stage" id="mainStage">
    <div class="active-folders-bar" id="activeFoldersBar"></div>
    <div class="crumb-bar" id="folderBreadcrumbBar"></div>
    <div class="fs-toolbar" id="folderActionBar">
      <div class="fs-toolbar-desktop-acts" id="fsDesktopWriteBtns">
        <button class="btn primary" style="min-height:30px;padding:4px 11px;font-size:12px;" onclick="openCreateFolderModal()"><svg class="ico ico-sm"><use href="#ic-folder-plus"/></svg>新建文件夹</button>
        <button class="btn" style="min-height:30px;padding:4px 11px;font-size:12px;" onclick="triggerFileUpload()"><svg class="ico ico-sm"><use href="#ic-upload"/></svg>上传文件</button>
        <button class="btn" style="min-height:30px;padding:4px 11px;font-size:12px;" onclick="openCreateFileModal()"><svg class="ico ico-sm"><use href="#ic-note"/></svg>新建笔记</button>
      </div>
      <div class="fs-kind-pills" title="按文件类型快速筛选">
        <button class="fs-kind-btn on" id="fkAll" onclick="setFolderKindFilter('')">全部</button>
        <button class="fs-kind-btn" id="fkPhoto" onclick="setFolderKindFilter('photo')">照片</button>
        <button class="fs-kind-btn" id="fkVideo" onclick="setFolderKindFilter('video')">视频</button>
        <button class="fs-kind-btn" id="fkDoc" onclick="setFolderKindFilter('document')">文档</button>
      </div>
      <button class="btn" id="btnFsRecursive" style="min-height:28px;padding:3px 9px;font-size:11.5px;" onclick="toggleFolderRecursive()" title="搜索时包含所有子目录">含子目录</button>
      <button class="btn fs-refresh-btn" id="btnFsRefresh" onclick="refreshCurrentFolder()" title="刷新当前目录磁盘状态"><svg class="ico ico-sm"><use href="#ic-refresh"/></svg><span class="fs-refresh-label">刷新</span></button>
    </div>
    <input type="file" id="fsUploadInput" multiple style="display:none;" onchange="handleFileInputUpload(this)" />
    <div class="status-bar">
      <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
        <div class="mode-switch" title="切换标签聚合视图 / 物理文件夹层级视图">
          <button class="mode-btn on" id="btnModeTag" onclick="setBrowseMode('tag')"><svg class="ico ico-sm"><use href="#ic-tag"/></svg>标签视图</button>
          <button class="mode-btn" id="btnModeFolder" onclick="setBrowseMode('folder')"><svg class="ico ico-sm"><use href="#ic-folder"/></svg>文件夹视图</button>
        </div>
        <span id="statText">共 0 项</span>
      </div>
      <div class="view-toolbar">
        <select id="sortSelect" class="ctrl-select" onchange="onSortChange()">
          <option value="time_desc">时间: 新→旧</option>
          <option value="time_asc">时间: 旧→新</option>
          <option value="size_desc">大小: 大→小</option>
          <option value="size_asc">大小: 小→大</option>
          <option value="name_asc">名称: A→Z</option>
          <option value="name_desc">名称: Z→A</option>
          <option value="rating_desc">评分: 高→低</option>
        </select>
        <div class="view-btns">
          <button class="vbtn on" id="vSmall" onclick="setViewMode('grid', 132, 'vSmall')">小</button>
          <button class="vbtn" id="vMed" onclick="setViewMode('grid', 188, 'vMed')">中</button>
          <button class="vbtn" id="vLarge" onclick="setViewMode('grid', 260, 'vLarge')">大</button>
          <button class="vbtn" id="vList" onclick="setViewMode('list', 0, 'vList')">列表</button>
        </div>
        <button class="btn gold" style="min-height:32px;padding:4px 11px;font-size:12px;" onclick="openCullModal('organize')"><svg class="ico ico-sm"><use href="#ic-organize"/></svg>选片/下载</button>
      </div>
    </div>
    <div id="contentContainer"></div>
    <div class="load-more-wrap" id="loadMoreWrap" style="display:none;">
      <button class="btn" onclick="loadMore()">加载更多...</button>
    </div>
    <div class="hina-gallery-footer" aria-hidden="true">
      <div style="display:flex;align-items:center;gap:10px;">
        <svg style="width:26px;height:26px;display:block;"><use href="#ic-hina"/></svg>
        <svg style="width:116px;height:48px;display:block;"><use href="#ic-pp-logo"/></svg>
      </div>
      <div style="display:flex;align-items:center;gap:8px;font-size:11px;color:var(--text-faint);font-weight:600;">
        <span>HIKAWA HINA · るんっ♪</span>
        <span class="hina-five-dots">
          <i style="background:#ff88b8;"></i><i style="background:#4ddcc8;"></i><i style="background:#f7d266;"></i><i style="background:#8ad97b;"></i><i style="background:#b8a8f8;"></i>
        </span>
      </div>
    </div>
  </main>
</div>

<div class="batch-bar" id="batchBar">
  <span id="selCount" style="font-size:13px;font-weight:600;">已选 0 项</span>
  <div id="batchFsBtns" style="display:none;align-items:center;gap:6px;flex-wrap:wrap;">
    <button class="btn" id="btnBatchRename" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="batchRenameSelected()">重命名</button>
    <button class="btn" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="setClipboardFromSelection('cut')">剪切</button>
    <button class="btn" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="setClipboardFromSelection('copy')">复制</button>
    <button class="btn" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="openMoveModalFromSelection('move')">移动到...</button>
    <button class="btn danger" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="openDeleteModalFromSelection()">删除</button>
  </div>
  <div class="batch-rate-group" id="batchRateGroup" title="批量设置星级（同步写入 Rating/N星 标签）">
    <button class="batch-rate-btn" onclick="applyBatchRating(0)">0★</button>
    <button class="batch-rate-btn" onclick="applyBatchRating(1)">1★</button>
    <button class="batch-rate-btn" onclick="applyBatchRating(2)">2★</button>
    <button class="batch-rate-btn" onclick="applyBatchRating(3)">3★</button>
    <button class="batch-rate-btn" onclick="applyBatchRating(4)">4★</button>
    <button class="batch-rate-btn" onclick="applyBatchRating(5)">5★</button>
  </div>
  <button class="btn" id="btnCompare" onclick="openCompareFromSelection()"><svg class="ico ico-sm"><use href="#ic-compare"/></svg>对比</button>
  <button class="btn gold" onclick="openCullModal('organize')"><svg class="ico ico-sm"><use href="#ic-organize"/></svg>整理NAS</button>
  <button class="btn" onclick="openCullModal('zip')"><svg class="ico ico-sm"><use href="#ic-download"/></svg>打包下载</button>
  <input id="batchTagInput" class="search-input" style="min-height:34px;padding:5px 12px;font-size:12.5px;" placeholder="自定义标签如 Stage/成片" />
  <button class="btn primary" style="min-height:34px;padding:5px 12px;font-size:12.5px;" onclick="applyBatchTag()">写入XMP</button>
</div>

<!-- Functional Smart Scroll-to-Top Button (Appears ONLY when deeply scrolled, 0 wasted space at top!) -->
<button class="hina-top-btn" id="btnBackToTop" onclick="scrollBackToTop(this)" title="返回顶部">
  <svg style="width:28px;height:28px;display:block;"><use href="#ic-hina"/></svg>
</button>

<!-- Folder View v1.1 Overlays: Desktop Context Menu, Mobile Bottom Sheet, FAB, Clipboard, Drop Zone, Modals, Toast -->
<div class="fs-ctx-menu" id="fsCtxMenu"></div>

<div class="fs-sheet-backdrop" id="fsActionSheetBackdrop" onclick="if(event.target===this)closeMobileActionSheet()">
  <div class="fs-action-sheet" id="fsActionSheet"></div>
</div>

<button class="fs-mobile-fab" id="fsMobileFab" onclick="openMobileCreateSheet()" title="新建或上传">+</button>

<div class="fs-clip-banner" id="fsClipBanner">
  <span id="fsClipText">已选 0 项</span>
  <button class="btn primary" style="min-height:30px;padding:3px 12px;font-size:12px;" onclick="pasteClipboardHere()">粘贴到此目录</button>
  <button class="btn" style="min-height:30px;padding:3px 9px;font-size:12px;" onclick="clearClipboard()">取消</button>
</div>

<div class="fs-drop-overlay" id="fsDropOverlay">
  <div class="fs-drop-box">
    <div style="margin-bottom:10px;"><svg class="ico" style="width:44px;height:44px;"><use href="#ic-upload"/></svg></div>
    <div style="font-size:17px;font-weight:700;color:var(--text);">松手即可上传到当前文件夹</div>
    <div id="fsDropTargetLabel" style="font-size:12.5px;color:var(--text-sub);margin-top:6px;word-break:break-all;"></div>
  </div>
</div>

<div class="fs-upload-banner" id="fsUploadBanner">
  <div style="display:flex;justify-content:space-between;align-items:center;font-size:12.5px;">
    <strong id="fsUploadTitle">正在上传...</strong>
    <span id="fsUploadPct" style="color:var(--accent-text);font-weight:600;">0%</span>
  </div>
  <div id="fsUploadSub" style="font-size:11.5px;color:var(--text-sub);margin-top:3px;"></div>
  <div class="fs-upload-bar-bg"><div class="fs-upload-bar-fill" id="fsUploadFill"></div></div>
</div>

<div class="global-toast" id="globalToast">
  <span id="globalToastText"></span>
  <button class="global-toast-undo" id="globalToastUndo" style="display:none;" onclick="triggerToastUndo()">撤销</button>
</div>

<!-- Create Folder / Create Note / Rename Modal -->
<div class="modal" id="fsPromptModal" style="z-index:165;" onclick="if(event.target===this)closeFsPromptModal()">
  <div class="modal-box" style="max-width:460px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
      <h3 id="fsPromptTitle" style="font-size:16px;">新建文件夹</h3>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="closeFsPromptModal()">✕</button>
    </div>
    <div id="fsPromptHint" style="font-size:12px;color:var(--text-sub);margin-bottom:8px;word-break:break-all;"></div>
    <input id="fsPromptInput" class="search-input" style="margin-bottom:10px;" placeholder="请输入名称..." onkeydown="if(event.key==='Enter')submitFsPromptModal()" />
    <textarea id="fsPromptContent" class="search-input" style="display:none;min-height:130px;border-radius:14px;padding:10px 12px;resize:vertical;margin-bottom:10px;font-family:inherit;" placeholder="输入文档/笔记内容（支持 Markdown）..."></textarea>
    <div id="fsPromptErr" style="font-size:12px;color:var(--danger);margin-bottom:8px;min-height:16px;"></div>
    <div style="display:flex;gap:8px;justify-content:flex-end;">
      <button class="btn" onclick="closeFsPromptModal()">取消</button>
      <button class="btn primary" id="fsPromptSubmitBtn" onclick="submitFsPromptModal()">确定</button>
    </div>
  </div>
</div>

<!-- Move / Copy Destination Folder Picker Modal -->
<div class="modal" id="fsMoveModal" style="z-index:165;" onclick="if(event.target===this)closeFsMoveModal()">
  <div class="modal-box" style="max-width:620px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
      <div class="space-seg">
        <button class="seg-btn active-shoot" id="fsMoveTabMove" onclick="setFsMoveMode('move')"><svg class="ico ico-sm"><use href="#ic-move"/></svg>移动到</button>
        <button class="seg-btn" id="fsMoveTabCopy" onclick="setFsMoveMode('copy')"><svg class="ico ico-sm"><use href="#ic-copy"/></svg>复制到</button>
      </div>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="closeFsMoveModal()">✕</button>
    </div>
    <div id="fsMoveSummary" style="font-size:12.5px;color:var(--text-sub);margin-bottom:8px;"></div>
    <div style="display:flex;gap:8px;margin-bottom:8px;">
      <input id="fsMoveSearch" class="search-input" placeholder="筛选目标文件夹..." oninput="renderFsMoveTree()" />
      <button class="btn" onclick="createSubfolderInMoveModal()">+ 新建子目录</button>
    </div>
    <div class="folder-list" id="fsMoveTreeBox" style="max-height:42vh;">加载目录中...</div>
    <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-top:8px;">
      <div style="display:flex;align-items:center;gap:6px;font-size:12px;color:var(--text-sub);">
        <span>重名处理：</span>
        <select id="fsMoveConflict" class="ctrl-select" style="min-height:30px;padding:2px 8px;">
          <option value="rename">自动重命名</option>
          <option value="skip">跳过同名</option>
          <option value="overwrite">覆盖同名</option>
        </select>
      </div>
      <div style="display:flex;gap:8px;">
        <button class="btn" onclick="closeFsMoveModal()">取消</button>
        <button class="btn primary" id="fsMoveConfirmBtn" onclick="confirmFsMoveModal()">确认执行</button>
      </div>
    </div>
  </div>
</div>

<!-- Safe Delete Confirmation Modal -->
<div class="modal" id="fsDeleteModal" style="z-index:165;" onclick="if(event.target===this)closeFsDeleteModal()">
  <div class="modal-box" style="max-width:440px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
      <h3 style="font-size:16px;color:var(--danger);">删除确认</h3>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="closeFsDeleteModal()">✕</button>
    </div>
    <div id="fsDeleteSummary" style="font-size:13.5px;color:var(--text);margin-bottom:10px;line-height:1.5;"></div>
    <label style="display:flex;align-items:center;gap:8px;font-size:12.5px;color:var(--text-sub);padding:9px 11px;border-radius:10px;background:var(--surface);border:1px solid var(--border);margin-bottom:12px;cursor:pointer;">
      <input type="checkbox" id="fsDeletePermChk" style="width:16px;height:16px;accent-color:var(--danger);" onchange="syncDeleteConfirmMode()" />
      <span>永久彻底删除（跳过 .mediahub_trash 回收站，<b>不可撤销</b>）</span>
    </label>
    <div id="fsDeleteHoldHint" class="hold-hint">永久删除不可撤销，请按住下方按钮 1.4 秒确认</div>
    <div style="display:flex;gap:8px;justify-content:flex-end;">
      <button class="btn" onclick="closeFsDeleteModal()">取消</button>
      <button class="btn danger hold-confirm-btn" id="fsDeleteConfirmBtn" type="button">
        <span class="hold-label" id="fsDeleteBtnLabel">移入回收站</span>
        <span class="hold-fill" aria-hidden="true">松手取消 · 按住确认永久删除</span>
      </button>
    </div>
  </div>
</div>

<!-- Folder / File Properties Modal -->
<div class="modal" id="fsStatModal" style="z-index:165;" onclick="if(event.target===this)document.getElementById('fsStatModal').classList.remove('show')">
  <div class="modal-box" style="max-width:480px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
      <h3 id="fsStatTitle" style="font-size:16px;">属性详情</h3>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="document.getElementById('fsStatModal').classList.remove('show')">✕</button>
    </div>
    <div id="fsStatBody" style="font-size:13px;line-height:1.65;color:var(--text-sub);"></div>
    <div style="display:flex;justify-content:flex-end;margin-top:14px;">
      <button class="btn primary" onclick="document.getElementById('fsStatModal').classList.remove('show')">关闭</button>
    </div>
  </div>
</div>

<!-- Fullscreen Swipeable Lightbox Pro (3-Slot Carousel + Pinch + Rotate + Gravity + Slideshow) -->
<div class="lb-root" id="lightbox">
  <div class="lb-topbar">
    <div class="lb-title-wrap">
      <div class="lb-title" id="lbTitle"></div>
      <div class="lb-sub" id="lbSub"></div>
    </div>
    <button class="lb-btn icon-only" onclick="closeLightbox()" title="关闭"><svg class="ico"><use href="#ic-close"/></svg></button>
  </div>

  <div class="lb-toast" id="lbToast"></div>
  <div class="lb-seek-hud" id="lbSeekHud"></div>

  <div class="lb-stage" id="lbStage">
    <button class="lb-nav lb-prev" onclick="event.stopPropagation();stepLightbox(-1)">‹</button>
    <div class="lb-track" id="lbTrack">
      <div class="lb-slide prev" id="lbSlidePrev"></div>
      <div class="lb-slide curr" id="lbSlideCurr"></div>
      <div class="lb-slide next" id="lbSlideNext"></div>
    </div>
    <button class="lb-nav lb-next" onclick="event.stopPropagation();stepLightbox(1)">›</button>
  </div>

  <div class="lb-ss-progress" id="lbSsProgress"><div class="lb-ss-bar" id="lbSsBar"></div></div>

  <div class="lb-bottombar" style="flex-direction:column;gap:6px;">
    <div class="lb-rate-strip" id="lbRateStrip"></div>
    <div style="display:flex;align-items:center;justify-content:center;gap:6px;flex-wrap:wrap;">
      <button class="lb-btn icon-only" id="lbBtnPlay" onclick="toggleSlideshow()" title="幻灯片播放/暂停"><svg class="ico"><use href="#ic-play"/></svg></button>
      <button class="lb-btn icon-only" onclick="openSsModal()" title="幻灯片设置"><svg class="ico"><use href="#ic-sliders"/></svg></button>
      <button class="lb-btn icon-only" id="lbBtnOrig" onclick="toggleLbOriginal()" title="切换查看原图 1:1"><svg class="ico"><use href="#ic-orig"/></svg></button>
      <button class="lb-btn icon-only" onclick="rotateLightboxManual()" title="旋转90°"><svg class="ico"><use href="#ic-rotate"/></svg></button>
      <button class="lb-btn icon-only" id="lbBtnGyro" onclick="toggleGyroRotate()" title="切换横屏/竖屏浏览模式"><svg class="ico"><use href="#ic-gyro"/></svg></button>
      <button class="lb-btn" onclick="toggleLbSheet()"><svg class="ico"><use href="#ic-info"/></svg>信息</button>
      <a class="lb-btn icon-only" id="lbOrigLink" href="#" target="_blank" title="打开/下载原文件"><svg class="ico"><use href="#ic-download"/></svg></a>
    </div>
  </div>

  <div class="lb-sheet" id="lbSheet"></div>
</div>

<!-- Compare View (Mobile: Top/Bottom, Desktop: Left/Right, Synced Zoom/Pan + Original Mode + Rating) -->
<div class="cmp-root" id="compareView">
  <div class="cmp-topbar">
    <div style="display:flex;align-items:center;gap:6px;">
      <svg class="ico"><use href="#ic-compare"/></svg>
      <span style="font-size:14px;font-weight:600;">对比视图</span>
      <span id="cmpZoomBadge" style="font-size:11.5px;color:#93c5fd;background:rgba(59,130,246,.22);padding:2px 8px;border-radius:99px;">1.0×</span>
    </div>
    <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
      <button class="lb-btn active" id="cmpBtnSync" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="toggleCmpSync()">🔗 同步缩放</button>
      <button class="lb-btn" id="cmpBtnOrig" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="toggleCmpOriginal()"><svg class="ico ico-sm"><use href="#ic-orig"/></svg><span>原图模式</span></button>
      <button class="lb-btn" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="swapCmpItems()">⇄ 互换</button>
      <button class="lb-btn" style="min-height:32px;padding:4px 10px;font-size:12px;" onclick="resetCmpTransform()">1:1</button>
      <button class="lb-btn icon-only" style="width:34px;height:34px;min-height:34px;" onclick="closeCompareView()"><svg class="ico"><use href="#ic-close"/></svg></button>
    </div>
  </div>
  <div class="cmp-grid" id="cmpGrid">
    <div class="cmp-pane" id="cmpPane0">
      <div class="cmp-label"><span class="cmp-pill" id="cmpName0"></span><span class="cmp-pill" id="cmpMeta0"></span></div>
      <img id="cmpImg0" alt="" />
      <div class="cmp-pane-rate" id="cmpRate0"></div>
    </div>
    <div class="cmp-pane" id="cmpPane1">
      <div class="cmp-label"><span class="cmp-pill" id="cmpName1"></span><span class="cmp-pill" id="cmpMeta1"></span></div>
      <img id="cmpImg1" alt="" />
      <div class="cmp-pane-rate" id="cmpRate1"></div>
    </div>
  </div>
</div>

<!-- NAS Organize & Cross-Device ZIP Download Modal -->
<div class="modal" id="cullModal" style="z-index:110;" onclick="if(event.target===this)closeCullModal()">
  <div class="modal-box" style="max-width:540px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
      <div class="space-seg">
        <button class="seg-btn active-shoot" id="cullTabOrg" onclick="switchCullTab('organize')"><svg class="ico ico-sm"><use href="#ic-organize"/></svg>NAS 选片整理</button>
        <button class="seg-btn" id="cullTabZip" onclick="switchCullTab('zip')"><svg class="ico ico-sm"><use href="#ic-download"/></svg>打包下载到设备</button>
      </div>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="closeCullModal()">✕</button>
    </div>

    <div style="font-size:12.5px;color:var(--text-sub);margin-bottom:10px;padding:8px 12px;background:var(--surface);border:1px solid var(--border);border-radius:12px;">
      <div>作用范围：<strong id="cullScopeText" style="color:var(--text);"></strong></div>
      <div style="display:flex;align-items:center;gap:8px;margin-top:7px;flex-wrap:wrap;">
        <label style="font-size:12px;">最低星级筛选：</label>
        <select id="cullMinRating" class="ctrl-select" style="min-height:30px;padding:3px 10px;" onchange="if(cullActiveTab==='organize')previewOrganize()">
          <option value="0">不限星级（全部）</option>
          <option value="1">≥ 1★</option>
          <option value="2">≥ 2★</option>
          <option value="3">≥ 3★</option>
          <option value="4">≥ 4★</option>
          <option value="5">仅 5★</option>
        </select>
      </div>
    </div>

    <!-- Tab 1: NAS Direct Organize -->
    <div id="cullPaneOrg">
      <div style="display:flex;gap:8px;align-items:center;margin-bottom:10px;">
        <label style="font-size:12.5px;white-space:nowrap;color:var(--text-sub);">选片目录名：</label>
        <input id="orgSubfolder" class="search-input" style="min-height:36px;" value="选片" />
      </div>
      <div style="display:flex;gap:14px;flex-wrap:wrap;margin-bottom:10px;font-size:13px;">
        <label style="display:flex;align-items:center;gap:6px;cursor:pointer;">
          <input type="checkbox" id="orgByType" checked style="width:16px;height:16px;accent-color:var(--accent);" />
          <span>按 <b>JPG / RAW / VIDEO</b> 分别建子文件夹</span>
        </label>
        <label style="display:flex;align-items:center;gap:6px;cursor:pointer;">
          <input type="radio" name="orgMode" value="move" checked /> 移动（含 .xmp）
        </label>
        <label style="display:flex;align-items:center;gap:6px;cursor:pointer;">
          <input type="radio" name="orgMode" value="copy" /> 复制副本
        </label>
      </div>
      <div id="orgPreviewBox" style="font-size:12px;color:var(--text-sub);background:var(--input);border:1px solid var(--border);border-radius:12px;padding:10px 12px;margin-bottom:12px;max-height:170px;overflow-y:auto;">
        点击下方「预览方案」查看将在 NAS 日期目录内创建的结构...
      </div>
      <div style="display:flex;gap:8px;justify-content:flex-end;">
        <button class="btn" onclick="previewOrganize()">预览整理方案</button>
        <button class="btn primary" id="btnExecOrg" onclick="executeOrganize()">确认执行整理</button>
      </div>
    </div>

    <!-- Tab 2: Cross-Device ZIP Download -->
    <div id="cullPaneZip" style="display:none;">
      <div style="font-size:12.5px;color:var(--text-sub);margin-bottom:6px;font-weight:600;">压缩包内目录结构</div>
      <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:12px;font-size:13px;">
        <label style="display:flex;align-items:center;gap:5px;cursor:pointer;"><input type="radio" name="zipLayout" value="by_type" checked /> 按 JPG/RAW/VIDEO 分类</label>
        <label style="display:flex;align-items:center;gap:5px;cursor:pointer;"><input type="radio" name="zipLayout" value="keep_folders" /> 保留原目录层级</label>
        <label style="display:flex;align-items:center;gap:5px;cursor:pointer;"><input type="radio" name="zipLayout" value="flat" /> 扁平放一起</label>
      </div>
      <div style="font-size:12.5px;color:var(--text-sub);margin-bottom:6px;font-weight:600;">画质与流量模式</div>
      <div style="display:flex;gap:10px;flex-wrap:wrap;margin-bottom:12px;font-size:13px;">
        <label style="display:flex;align-items:center;gap:5px;cursor:pointer;"><input type="radio" name="zipQuality" value="original" checked /> 原始文件（原图/RAW/视频）</label>
        <label style="display:flex;align-items:center;gap:5px;cursor:pointer;"><input type="radio" name="zipQuality" value="preview" /> 高清省流版（适合手机 4G/5G）</label>
      </div>
      <div style="display:flex;gap:8px;align-items:center;margin-bottom:12px;">
        <label style="font-size:12.5px;white-space:nowrap;color:var(--text-sub);">文件名：</label>
        <input id="zipFileName" class="search-input" style="min-height:36px;" value="HikawaMediaHub_导出.zip" />
      </div>
      <div id="zipStatusMsg" style="font-size:12px;color:var(--text-sub);margin-bottom:10px;">支持手机与电脑按标签、星级、文件夹一键打包下载（单次最多 500 个文件）。</div>
      <div style="display:flex;gap:8px;justify-content:flex-end;">
        <button class="btn primary" id="btnExecZip" onclick="executeZipDownload()"><svg class="ico ico-sm"><use href="#ic-download"/></svg>立即打包下载 ZIP</button>
      </div>
    </div>
  </div>
</div>

<!-- Slideshow Settings Modal -->
<div class="modal" id="ssModal" style="z-index:120;" onclick="if(event.target===this)closeSsModal()">
  <div class="modal-box" style="max-width:420px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
      <h3 style="font-size:16px;display:flex;align-items:center;gap:7px;"><svg class="ico"><use href="#ic-sliders"/></svg>幻灯片播放设置</h3>
      <button class="btn" style="padding:4px 10px;" onclick="closeSsModal()">✕</button>
    </div>
    <div style="font-size:12.5px;color:var(--text-sub);margin-bottom:6px;font-weight:600;">切换间隔：<span id="ssIntervalLabel" style="color:var(--accent-text);">4 秒</span></div>
    <input type="range" id="ssIntervalRange" min="1" max="30" step="1" value="4" style="width:100%;accent-color:var(--accent);margin-bottom:8px;" oninput="onSsRangeInput(this.value)" />
    <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:14px;">
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="setSsInterval(2)">2秒</button>
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="setSsInterval(4)">4秒</button>
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="setSsInterval(6)">6秒</button>
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="setSsInterval(10)">10秒</button>
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="setSsInterval(15)">15秒</button>
    </div>

    <div style="font-size:12.5px;color:var(--text-sub);margin-bottom:6px;font-weight:600;">切换过渡动画</div>
    <div class="theme-grid" style="margin-top:4px;">
      <button class="palette-card" id="ssAnim-slide" onclick="setSsAnim('slide')">
        <div style="font-size:13px;font-weight:600;color:var(--text);">顺滑滑动</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">原生相册横向推进</div>
      </button>
      <button class="palette-card" id="ssAnim-fade" onclick="setSsAnim('fade')">
        <div style="font-size:13px;font-weight:600;color:var(--text);">交叉淡入</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">画廊柔和溶解</div>
      </button>
      <button class="palette-card" id="ssAnim-kenburns" onclick="setSsAnim('kenburns')">
        <div style="font-size:13px;font-weight:600;color:var(--text);">电影缩放漫游</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">缓推景深 + 淡入</div>
      </button>
      <button class="palette-card" id="ssAnim-flip" onclick="setSsAnim('flip')">
        <div style="font-size:13px;font-weight:600;color:var(--text);">3D 翻转卡片</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">轻盈立体翻页</div>
      </button>
    </div>

    <label style="display:flex;align-items:center;gap:8px;font-size:13px;margin:10px 0 14px;cursor:pointer;">
      <input type="checkbox" id="ssLoopChk" checked style="width:17px;height:17px;accent-color:var(--accent);" onchange="ssLoop=this.checked;saveSsPrefs();" />
      <span>循环播放（播到最后一张后回到第一张）</span>
    </label>

    <div style="display:flex;gap:8px;justify-content:flex-end;">
      <button class="btn" onclick="closeSsModal()">关闭</button>
      <button class="btn primary" onclick="closeSsModal();if(!ssRunning)startSlideshow();else restartSlideshowTimer();">保存并开始播放</button>
    </div>
  </div>
</div>

<!-- Folder Picker Modal (with Bookmarks section at top!) -->
<div class="modal" id="folderModal" onclick="if(event.target===this)closeFolderModal()">
  <div class="modal-box" style="max-width:680px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
      <h3 style="font-size:16px;">📁 指定文件夹（支持多选）</h3>
      <button class="btn" style="padding:4px 9px;" onclick="closeFolderModal()">✕</button>
    </div>
    <div id="modalBmWrap" style="margin-bottom:10px;display:none;">
      <div style="font-size:11.5px;color:var(--text-sub);margin-bottom:5px;font-weight:600;">⭐ 我的收藏路径（点击直达）</div>
      <div id="modalBmList" style="display:flex;flex-wrap:wrap;gap:6px;"></div>
    </div>
    <div style="display:flex;gap:8px;margin-bottom:8px;">
      <input id="folderSearch" class="search-input" placeholder="搜索目录名（如 2026、旅行、相机型号...）" oninput="renderFolderList()" />
      <button class="btn" onclick="addCustomFolder()">+ 手动路径</button>
    </div>
    <div class="folder-list" id="folderList">加载目录列表...</div>
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
      <button class="btn" onclick="clearFoldersInModal()">恢复全部目录</button>
      <div style="display:flex;gap:8px;">
        <button class="btn" onclick="closeFolderModal()">取消</button>
        <button class="btn primary" onclick="applyFolders()">应用所选</button>
      </div>
    </div>
  </div>
</div>

<!-- Theme & Palette Modal -->
<div class="modal" id="themeModal" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="modal-box" style="max-width:460px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
      <h3 style="font-size:16px;">🎨 外观与配色方案</h3>
      <button class="btn" style="padding:4px 9px;" onclick="document.getElementById('themeModal').classList.remove('show')">✕</button>
    </div>
    <div style="font-size:12px;color:var(--text-sub);margin-bottom:6px;font-weight:600;">明暗模式</div>
    <div class="mode-seg">
      <button class="btn" id="modeAuto" style="justify-content:center;" onclick="setThemeMode('auto', event)">🌓 跟随系统</button>
      <button class="btn" id="modeDark" style="justify-content:center;" onclick="setThemeMode('dark', event)">🌙 深色</button>
      <button class="btn" id="modeLight" style="justify-content:center;" onclick="setThemeMode('light', event)">☀️ 浅色</button>
    </div>
    <div style="font-size:12px;color:var(--text-sub);margin-bottom:4px;font-weight:600;">精选配色风格</div>
    <div class="theme-grid">
      <button class="palette-card featured" id="pal-hina" onclick="setPalette('hina', event)">
        <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:6px;">
          <div style="display:flex;align-items:center;gap:8px;min-width:0;">
            <svg class="ico" style="width:28px;height:28px;flex-shrink:0;"><use href="#ic-hina"/></svg>
            <svg style="width:118px;height:46px;display:block;flex-shrink:0;"><use href="#ic-pp-logo"/></svg>
          </div>
          <span style="font-size:10.5px;font-weight:700;padding:3px 9px;border-radius:99px;white-space:nowrap;flex-shrink:0;background:rgba(77,220,200,.22);color:var(--accent-text);border:1px solid rgba(77,220,200,.4);">默认</span>
        </div>
        <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;">
          <div style="font-size:13.5px;font-weight:700;color:var(--text);white-space:nowrap;">冰川日菜 · るんっ♪</div>
          <span class="hina-five-dots" style="flex-shrink:0;">
            <i style="background:#ff88b8;width:8px;height:8px;"></i>
            <i style="background:#4ddcc8;width:8px;height:8px;"></i>
            <i style="background:#f7d266;width:8px;height:8px;"></i>
            <i style="background:#8ad97b;width:8px;height:8px;"></i>
            <i style="background:#b8a8f8;width:8px;height:8px;"></i>
          </span>
        </div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:3px;">波点顶栏 · 45° 糖果斜纹 · 官方花体徽标</div>
      </button>
      <button class="palette-card" id="pal-obsidian" onclick="setPalette('obsidian', event)">
        <div class="swatch-row"><span class="swatch" style="background:#0d0f12;"></span><span class="swatch" style="background:#f4f5f7;"></span><span class="swatch" style="background:#3b82f6;"></span></div>
        <div style="font-size:13px;font-weight:600;color:var(--text);">石墨影棚</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">中性灰 · Apple Photos 质感</div>
      </button>
      <button class="palette-card" id="pal-nordic" onclick="setPalette('nordic', event)">
        <div class="swatch-row"><span class="swatch" style="background:#0b101b;"></span><span class="swatch" style="background:#f1f5f9;"></span><span class="swatch" style="background:#6366f1;"></span></div>
        <div style="font-size:13px;font-weight:600;color:var(--text);">北欧极简</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">冷蓝灰 · Linear 现代风</div>
      </button>
      <button class="palette-card" id="pal-gallery" onclick="setPalette('gallery', event)">
        <div class="swatch-row"><span class="swatch" style="background:#121110;"></span><span class="swatch" style="background:#f6f3ee;"></span><span class="swatch" style="background:#d99b38;"></span></div>
        <div style="font-size:13px;font-weight:600;color:var(--text);">美术馆暖调</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">暖炭 / 宣纸白 · 摄影画廊</div>
      </button>
      <button class="palette-card" id="pal-emerald" onclick="setPalette('emerald', event)">
        <div class="swatch-row"><span class="swatch" style="background:#0a110f;"></span><span class="swatch" style="background:#f0f6f4;"></span><span class="swatch" style="background:#10b981;"></span></div>
        <div style="font-size:13px;font-weight:600;color:var(--text);">暗房翠玉</div>
        <div style="font-size:11px;color:var(--text-sub);margin-top:2px;">深墨绿 / 薄荷雾 · 护眼质感</div>
      </button>
    </div>
  </div>
</div>

<!-- SMB Discovery & Storage Configuration Modal -->
<div class="modal" id="smbModal" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="modal-box" style="max-width:640px;">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
      <h3 style="font-size:16px;display:flex;align-items:center;gap:7px;"><svg class="ico"><use href="#ic-smb"/></svg>SMB 存储识别与图库配置</h3>
      <button class="btn" style="padding:4px 10px;min-height:32px;" onclick="document.getElementById('smbModal').classList.remove('show')">✕</button>
    </div>

    <div style="background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:10px 12px;margin-bottom:12px;">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;">
        <span style="font-size:12.5px;font-weight:600;">1. 自动识别本机已映射 SMB / 扫描局域网 NAS</span>
        <button class="btn primary" style="min-height:30px;padding:4px 11px;font-size:12px;" id="btnScanSmb" onclick="scanLanSmb()">🔍 扫描局域网 SMB</button>
      </div>
      <div id="smbDetectedBox" style="font-size:12px;color:var(--text-sub);max-height:150px;overflow-y:auto;">正在检测已映射的网络驱动器...</div>
    </div>

    <div style="background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:10px 12px;margin-bottom:12px;">
      <div style="font-size:12.5px;font-weight:600;margin-bottom:8px;">2. 手动连接 SMB 共享（支持 \\IP\共享名 或 smb://IP/共享名）</div>
      <div style="display:grid;grid-template-columns:1fr 90px;gap:6px;margin-bottom:6px;">
        <input id="smbUncIn" class="search-input" style="min-height:36px;" placeholder="\\192.168.1.10\Photos" />
        <input id="smbDriveIn" class="search-input" style="min-height:36px;" placeholder="盘符 W:" />
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr auto;gap:6px;">
        <input id="smbUserIn" class="search-input" style="min-height:36px;" placeholder="用户名（访客可留空）" />
        <input id="smbPassIn" type="password" class="search-input" style="min-height:36px;" placeholder="密码（可留空）" />
        <button class="btn primary" style="min-height:36px;" id="btnMountSmb" onclick="mountManualSmb()">连接并挂载</button>
      </div>
      <div id="smbMountMsg" style="font-size:11.5px;color:var(--text-sub);margin-top:6px;"></div>
    </div>

    <div style="background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:10px 12px;margin-bottom:12px;">
      <div style="font-size:12.5px;font-weight:600;margin-bottom:8px;">3. 图库路径与远程 P2P 配置</div>
      <div style="display:flex;flex-direction:column;gap:7px;">
        <input id="cfgShootRoot" class="search-input" style="min-height:36px;" placeholder="拍摄库根目录（例如 W:\Photos 或本地路径）" />
        <input id="cfgDefaultShoot" class="search-input" style="min-height:36px;" placeholder="拍摄库默认打开子目录（可留空）" />
        <input id="cfgPrivateRoots" class="search-input" style="min-height:36px;" placeholder="私人库根目录（多个用英文逗号隔开，可留空）" />
        <input id="cfgP2pIp" class="search-input" style="min-height:36px;" placeholder="远程 P2P 虚拟 IP（如 EasyTier IP，可选）" />
      </div>
      <label style="display:flex;align-items:center;gap:7px;font-size:12.5px;margin-top:9px;cursor:pointer;">
        <input type="checkbox" id="cfgTriggerScan" checked style="width:16px;height:16px;accent-color:var(--accent);" />
        <span>保存后立即在后台增量扫描并建立缩略图与 XMP 标签索引</span>
      </label>
    </div>

    <div style="display:flex;justify-content:flex-end;gap:8px;">
      <button class="btn" onclick="document.getElementById('smbModal').classList.remove('show')">关闭</button>
      <button class="btn primary" onclick="saveStorageCfg()">保存配置</button>
    </div>
  </div>
</div>

<!-- QR Modal -->
<div class="modal" id="qrModal" onclick="if(event.target===this)this.classList.remove('show')">
  <div class="modal-box" style="max-width:560px;text-align:center;">
    <h3 style="margin-bottom:12px;font-size:16px;">📱 手机直连（局域网 / 外网 EasyTier P2P）</h3>
    <div style="display:flex;gap:14px;justify-content:center;flex-wrap:wrap;">
      <div style="flex:1;min-width:205px;background:var(--surface);padding:12px;border-radius:12px;border:1px solid var(--border);">
        <div style="font-size:13px;font-weight:600;margin-bottom:4px;color:var(--accent-text);">🏠 在家局域网直连</div>
        <p id="qrUrl" style="font-size:12px;color:var(--text-sub);margin-bottom:8px;"></p>
        <img src="/api/qr?mode=lan" style="width:176px;height:176px;border-radius:10px;background:#fff;padding:6px;" />
      </div>
      <div style="flex:1;min-width:205px;background:var(--surface);padding:12px;border-radius:12px;border:1px solid var(--border);">
        <div style="font-size:13px;font-weight:600;margin-bottom:4px;color:var(--ok-text);">🌐 外网 5G EasyTier P2P</div>
        <p id="qrP2pUrl" style="font-size:12px;color:var(--text-sub);margin-bottom:8px;"></p>
        <img src="/api/qr?mode=p2p" style="width:176px;height:176px;border-radius:10px;background:#fff;padding:6px;" />
      </div>
    </div>
    <p style="font-size:12px;color:var(--text-sub);margin-top:12px;">防火墙仅放行家庭局域网与 EasyTier 加密虚拟网段访问。</p>
  </div>
</div>

<script>
/* ================= STATE ================= */
let currentSpace = 'shoot';
let shootPrefix = '';
let defaultShootFolder = '';
let selectedFolders = new Set();
let draftFolders = new Set();
let cachedFolders = [];
let expandedFolders = new Set();
let folderTreeRoots = [];
let cachedBookmarks = [];
let lastTagData = {namespaces: {}};
let includeTags = new Set();
let excludeTags = new Set();
let expandedYears = new Set();
let viewMode = 'grid';
let browseMode = 'tag'; /* 'tag' (flat multi-tag aggregation) | 'folder' (physical directory tree) */
let browseFolderPath = '';
let browseParentDir = '';
let browseCanWrite = false;
let browseRecursive = false;
let browseKindFilter = '';
let browseSubfolders = [];
let browseBreadcrumbs = [];
let currentSort = 'time_desc';
let selectMode = false;
let selectedIds = new Set();
let selectedFolderPaths = new Set();
let fsClipboard = null; /* {mode: 'cut'|'copy', asset_ids: number[], folder_paths: string[]} */
let timer = null;
let assetsAbort = null;
let tagsAbort = null;
let lastItems = [];
let currentOffset = 0;
let currentCursor = '';
let currentTotal = 0;
let isLoadingMore = false;
const PAGE_SIZE = 150;

/* Client-side LRU cache for 0ms back/forward Folder View navigation */
const browseClientCache = new Map();
const BROWSE_CACHE_MAX = 40;
function _browseCacheSet(key, val){
  if(browseClientCache.has(key)) browseClientCache.delete(key);
  browseClientCache.set(key, val);
  if(browseClientCache.size > BROWSE_CACHE_MAX){
    browseClientCache.delete(browseClientCache.keys().next().value);
  }
}
function clearBrowseClientCache(){ browseClientCache.clear(); }

function _escHtml(s){
  return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}
function _escJs(s){
  return String(s ?? '').replace(/\\/g,'\\\\').replace(/'/g,"\\'").replace(/"/g,'&quot;');
}
function _isMobileViewport(){ return window.innerWidth < 960 || window.matchMedia('(pointer: coarse)').matches; }

/* Lightbox state */
let lbIdx = -1;
let lbZoom = 1;
let lbPanX = 0, lbPanY = 0;
let lbSheetOpen = false;
let lbLastTap = 0;

/* ================= THEME & PALETTE ENGINE ================= */
const mediaDark = window.matchMedia('(prefers-color-scheme: dark)');
if(!localStorage.getItem('mh_v11_hina_init')){
  localStorage.setItem('mh_palette', 'hina');
  localStorage.setItem('mh_v11_hina_init', '1');
}
let themeMode = localStorage.getItem('mh_mode') || 'auto';
let themePalette = localStorage.getItem('mh_palette') || 'hina';

let _lastStatusColor = '';
function syncStatusBarColor(forceRepaint=false){
  const cmpOpen = document.getElementById('compareView')?.classList.contains('show');
  let target = '#000000';
  if(lbIdx < 0 && !cmpOpen){
    const cs = getComputedStyle(document.documentElement);
    target = cs.getPropertyValue('--bg-elev').trim() || cs.getPropertyValue('--bg').trim() || '#14171c';
  }
  if(!forceRepaint && target === _lastStatusColor) return;
  _lastStatusColor = target;
  /* Remove & re-insert <meta name="theme-color"> so Android WebAPK always repaints status bar on resume */
  const oldMeta = document.getElementById('metaThemeColor');
  if(oldMeta) oldMeta.remove();
  const freshMeta = document.createElement('meta');
  freshMeta.id = 'metaThemeColor';
  freshMeta.name = 'theme-color';
  freshMeta.content = target;
  document.head.appendChild(freshMeta);
}

function applyTheme(forceStatusRepaint=false){
  const resolved = themeMode === 'auto' ? (mediaDark.matches ? 'dark' : 'light') : themeMode;
  document.documentElement.setAttribute('data-theme', resolved);
  document.documentElement.setAttribute('data-palette', themePalette);
  document.documentElement.style.colorScheme = resolved;
  const cs = getComputedStyle(document.documentElement);
  const bg = cs.getPropertyValue('--bg').trim();
  if(bg){
    document.documentElement.style.backgroundColor = bg;
    if(document.body) document.body.style.backgroundColor = bg;
  }
  syncStatusBarColor(forceStatusRepaint || true);

  ['Auto','Dark','Light'].forEach(m => {
    const el = document.getElementById('mode' + m);
    if(el) el.classList.toggle('primary', themeMode === m.toLowerCase());
  });
  ['hina','obsidian','nordic','gallery','emerald'].forEach(p => {
    const el = document.getElementById('pal-' + p);
    if(el) el.classList.toggle('active', themePalette === p);
  });
}
function runCircularThemeTransition(ev, mutateFn){
  const x = (ev && typeof ev.clientX === 'number' && ev.clientX > 0) ? ev.clientX : (window.innerWidth / 2);
  const y = (ev && typeof ev.clientY === 'number' && ev.clientY > 0) ? ev.clientY : (window.innerHeight / 2);
  const endR = Math.hypot(Math.max(x, window.innerWidth - x), Math.max(y, window.innerHeight - y));
  if(!document.startViewTransition || window.matchMedia('(prefers-reduced-motion: reduce)').matches){
    mutateFn();
    return;
  }
  const transition = document.startViewTransition(() => { mutateFn(); });
  transition.ready.then(() => {
    document.documentElement.animate(
      { clipPath: [`circle(0px at ${x}px ${y}px)`, `circle(${endR}px at ${x}px ${y}px)`] },
      { duration: 520, easing: 'cubic-bezier(0.22, 1, 0.36, 1)', pseudoElement: '::view-transition-new(root)' }
    );
  }).catch(()=>{});
}
function setThemeMode(m, ev){ runCircularThemeTransition(ev, ()=>{ themeMode = m; localStorage.setItem('mh_mode', m); applyTheme(true); }); }
function setPalette(p, ev){ runCircularThemeTransition(ev, ()=>{ themePalette = p; localStorage.setItem('mh_palette', p); applyTheme(true); }); }
function quickToggleLightDark(ev){
  const cur = document.documentElement.getAttribute('data-theme') || 'light';
  setThemeMode(cur === 'dark' ? 'light' : 'dark', ev);
}
function scrollBackToTop(btn){
  if(btn){
    btn.classList.remove('spinning');
    void btn.offsetWidth;
    btn.classList.add('spinning');
  }
  if(window.innerWidth < 960) window.scrollTo({top: 0, behavior: 'smooth'});
  else { const ms = document.getElementById('mainStage'); if(ms) ms.scrollTo({top: 0, behavior: 'smooth'}); }
}
(function initBackToTopWatcher(){
  const syncBtn = () => {
    const btn = document.getElementById('btnBackToTop');
    if(!btn) return;
    const ms = document.getElementById('mainStage');
    const y = window.innerWidth < 960 ? (window.scrollY || document.documentElement.scrollTop || 0) : (ms ? ms.scrollTop : 0);
    btn.classList.toggle('show', y > 360);
  };
  window.addEventListener('scroll', syncBtn, {passive:true});
  const ms = document.getElementById('mainStage');
  if(ms) ms.addEventListener('scroll', syncBtn, {passive:true});
})();
function openThemeModal(){ applyTheme(false); document.getElementById('themeModal').classList.add('show'); }
mediaDark.addEventListener('change', ()=>{ if(themeMode === 'auto') applyTheme(true); });
/* Bulletproof PWA resume status-bar color sync (immediate + 140ms post-activity-transition) */
function _onAppResume(){
  applyTheme(true);
  setTimeout(()=> syncStatusBarColor(true), 140);
}
document.addEventListener('visibilitychange', ()=>{ if(!document.hidden) _onAppResume(); });
window.addEventListener('pageshow', _onAppResume);
window.addEventListener('focus', _onAppResume);
applyTheme(true);

/* ================= GENERAL CONTROLS ================= */
function debouncedLoad(){
  clearTimeout(timer);
  timer = setTimeout(()=>{
    if(browseMode === 'folder') loadFolderBrowse(false);
    else loadAssets(false);
  }, 150);
}
function toggleMobileSidebar(){ document.getElementById('sidebar').classList.toggle('mobile-collapsed'); }

function setViewMode(mode, cardPx, btnId){
  viewMode = mode;
  if(cardPx > 0) document.documentElement.style.setProperty('--card-min', cardPx + 'px');
  ['vSmall','vMed','vLarge','vList'].forEach(id => document.getElementById(id).classList.toggle('on', id === btnId));
  renderContent(-1);
}

function onSortChange(){
  currentSort = document.getElementById('sortSelect').value;
  if(browseMode === 'folder') loadFolderBrowse(false);
  else loadAssets(false);
}

async function refreshInfo(){
  const res = await fetch('/api/info');
  const data = await res.json();
  shootPrefix = data.shoot_prefix || "";
  defaultShootFolder = data.default_shoot_folder || "";
  if(!data.configured){ openSmbModal(); }
}

async function switchSpace(space, keepFolders=false){
  currentSpace = space;
  if(!keepFolders){
    selectedFolders.clear();
    if(space === 'shoot' && defaultShootFolder) selectedFolders.add(defaultShootFolder);
  }
  includeTags.clear(); excludeTags.clear(); selectedIds.clear(); selectedFolderPaths.clear();
  updateSelCount();
  document.getElementById('tabShoot').className = space==='shoot' ? 'seg-btn active-shoot' : 'seg-btn';
  document.getElementById('tabPrivate').className = space==='private' ? 'seg-btn active-priv' : 'seg-btn';
  if(browseMode === 'folder'){
    browseFolderPath = (selectedFolders.size === 1) ? [...selectedFolders][0] : (space === 'shoot' ? shootPrefix : '');
    renderActiveFolders();
    await Promise.all([loadBookmarks(), loadTags(), loadFolderBrowse(false)]);
    return;
  }
  renderActiveFolders();
  await Promise.all([loadBookmarks(), loadTags(), loadAssets(false)]);
}

/* ================= PARALLEL VIEW SWITCHER: TAG VIEW <-> FOLDER VIEW ================= */
function syncFolderCrudChrome(){
  const isF = browseMode === 'folder';
  const bar = document.getElementById('folderActionBar');
  const fab = document.getElementById('fsMobileFab');
  const deskBtns = document.getElementById('fsDesktopWriteBtns');
  const batchFs = document.getElementById('batchFsBtns');
  const qEl = document.getElementById('q');
  if(bar) bar.classList.toggle('show', isF);
  if(deskBtns) deskBtns.style.opacity = browseCanWrite ? '1' : '.45';
  if(fab) fab.classList.toggle('show', isF && browseCanWrite && !selectMode);
  if(batchFs) batchFs.style.display = isF ? 'inline-flex' : 'none';
  if(qEl) qEl.placeholder = isF ? (browseRecursive ? '在当前目录及子目录中极速搜索...' : '筛选当前文件夹内的文件与子文件夹...') : '搜索文件名 / 目录 / 标签...';
  syncClipboardBanner();
}

async function setBrowseMode(mode){
  if(browseMode === mode) return;
  browseMode = mode;
  document.getElementById('btnModeTag').classList.toggle('on', mode === 'tag');
  document.getElementById('btnModeFolder').classList.toggle('on', mode === 'folder');
  selectedIds.clear(); selectedFolderPaths.clear(); updateSelCount();
  closeContextMenu(); closeMobileActionSheet();

  if(mode === 'folder'){
    if(selectedFolders.size === 1){
      browseFolderPath = [...selectedFolders][0];
    } else {
      browseFolderPath = currentSpace === 'shoot' ? shootPrefix : '';
    }
    document.getElementById('activeFoldersBar').classList.remove('show');
    syncFolderCrudChrome();
    await loadFolderBrowse(false);
  } else {
    document.getElementById('folderBreadcrumbBar').classList.remove('show');
    syncFolderCrudChrome();
    if(browseFolderPath && browseFolderPath.toLowerCase() !== shootPrefix.toLowerCase()){
      selectedFolders = new Set([browseFolderPath]);
    }
    renderActiveFolders();
    renderBookmarksUI();
    await Promise.all([loadTags(), loadAssets(false)]);
  }
}

function setFolderKindFilter(kind){
  browseKindFilter = kind;
  const map = {'': 'fkAll', 'photo': 'fkPhoto', 'video': 'fkVideo', 'document': 'fkDoc'};
  Object.entries(map).forEach(([k, id]) => {
    const el = document.getElementById(id);
    if(el) el.classList.toggle('on', k === kind);
  });
  if(browseMode === 'folder') loadFolderBrowse(false);
}

function toggleFolderRecursive(){
  browseRecursive = !browseRecursive;
  const btn = document.getElementById('btnFsRecursive');
  if(btn) btn.classList.toggle('active', browseRecursive);
  syncFolderCrudChrome();
  if(browseMode === 'folder' && document.getElementById('q').value.trim()){
    loadFolderBrowse(false);
  }
}

function renderBreadcrumbs(){
  const bar = document.getElementById('folderBreadcrumbBar');
  if(browseMode !== 'folder'){ bar.classList.remove('show'); return; }
  const backBtn = browseBreadcrumbs.length > 1
    ? `<button class="btn" style="min-height:28px;padding:3px 10px;font-size:12px;" onclick="navigateFolder('${_escJs(browseParentDir)}')">‹ 上一级</button>`
    : '';
  const parts = browseBreadcrumbs.map((b, i) => {
    const isLast = i === browseBreadcrumbs.length - 1;
    const esc = _escJs(b.path);
    const dropAttrs = (!isLast && b.path)
      ? `ondragover="onFolderDragOver(event,this)" ondragleave="onFolderDragLeave(this)" ondrop="onFolderDrop(event,this,'${esc}')"`
      : '';
    return (i > 0 ? '<span class="crumb-sep">›</span>' : '') +
      `<span class="crumb-item ${isLast ? 'curr' : ''}" title="${_escHtml(b.path || b.name)}" ${dropAttrs} onclick="navigateFolder('${esc}')">${_escHtml(b.name)}</span>`;
  }).join('');
  const canBookmark = browseFolderPath && browseFolderPath.toLowerCase() !== shootPrefix.toLowerCase();
  const bmBtn = canBookmark
    ? `<button class="btn gold" style="margin-left:auto;min-height:28px;padding:3px 10px;font-size:11.5px;" onclick="bookmarkBrowseFolder()"><svg class="ico ico-sm"><use href="#ic-star"/></svg>收藏</button>`
    : '<span style="margin-left:auto;"></span>';
  const curMenuBtn = browseCanWrite
    ? `<button class="btn" style="min-height:28px;padding:3px 10px;font-size:12px;" onclick="openCurrentDirActions(event)" title="当前目录操作">⋯</button>`
    : '';
  bar.innerHTML = backBtn + parts + bmBtn + curMenuBtn;
  bar.classList.add('show');
}

async function bookmarkBrowseFolder(){
  if(!browseFolderPath) return;
  const suggested = browseFolderPath.split('\\').slice(-1)[0];
  const name = prompt('给这个收藏路径起个名字：', suggested);
  if(!name || !name.trim()) return;
  await fetch('/api/bookmarks', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({space: currentSpace, name: name.trim(), folders: [browseFolderPath]})
  });
  await loadBookmarks();
  showGlobalToast('已收藏路径：' + name.trim());
}

async function navigateFolder(pathStr, pushHist=true){
  closeContextMenu(); closeMobileActionSheet();
  if(browseMode !== 'folder'){
    browseMode = 'folder';
    document.getElementById('btnModeTag').classList.toggle('on', false);
    document.getElementById('btnModeFolder').classList.toggle('on', true);
    document.getElementById('activeFoldersBar').classList.remove('show');
  }
  if(pushHist && browseFolderPath !== pathStr){
    pushOverlayHistory('folder_nav');
  }
  browseFolderPath = pathStr;
  selectedIds.clear(); selectedFolderPaths.clear(); updateSelCount();
  await loadFolderBrowse(false);
  if(window.innerWidth < 960) window.scrollTo(0, 0);
  else { const ms = document.getElementById('mainStage'); if(ms) ms.scrollTop = 0; }
}

function _buildBrowseParams(dirPath, offsetVal, cursorVal){
  const params = new URLSearchParams();
  params.set('space', currentSpace);
  params.set('dir', dirPath);
  params.set('sort', currentSort);
  params.set('limit', String(PAGE_SIZE));
  if(cursorVal) params.set('cursor', cursorVal);
  else params.set('offset', String(offsetVal));
  const q = document.getElementById('q').value.trim();
  if(q) params.set('q', q);
  if(browseRecursive && q) params.set('recursive', 'true');
  if(browseKindFilter) params.set('kind', browseKindFilter);
  return params;
}

function _applyBrowsePayload(data, append){
  const prevLen = lastItems.length;
  browseFolderPath = data.current_dir || '';
  browseParentDir = data.parent_dir || '';
  browseCanWrite = !!data.can_write;
  browseBreadcrumbs = data.breadcrumbs || [];
  browseSubfolders = data.subfolders || [];
  currentTotal = data.total || 0;
  currentCursor = data.next_cursor || '';
  lastItems = append ? lastItems.concat(data.items || []) : (data.items || []);

  renderBreadcrumbs();
  syncFolderCrudChrome();
  const subCnt = browseSubfolders.length;
  const ftsTag = data.fts_used ? ' · ⚡FTS5' : '';
  document.getElementById('statText').textContent = `${subCnt} 个文件夹 · ${currentTotal.toLocaleString()} 个文件${ftsTag}`;
  renderContent(append ? prevLen : -1);
  document.getElementById('loadMoreWrap').style.display = lastItems.length < currentTotal ? 'block' : 'none';
}

async function loadFolderBrowse(append=false, bypassClientCache=false){
  if(!append){
    if(assetsAbort) assetsAbort.abort();
    assetsAbort = new AbortController();
    currentOffset = 0;
    currentCursor = '';
    lastItems = [];
  } else {
    if(isLoadingMore) return;
    isLoadingMore = true;
  }
  const params = _buildBrowseParams(browseFolderPath, currentOffset, append ? currentCursor : '');
  const qs = params.toString();

  /* 0ms instant paint from client LRU cache on non-append navigation */
  if(!append && !bypassClientCache && browseClientCache.has(qs)){
    _applyBrowsePayload(browseClientCache.get(qs), false);
    isLoadingMore = false;
    return;
  }

  try {
    const res = await fetch('/api/browse?' + qs, {signal: assetsAbort ? assetsAbort.signal : undefined});
    const data = await res.json();
    if(!append) _browseCacheSet(qs, data);
    _applyBrowsePayload(data, append);
  } catch(e){
    if(e.name !== 'AbortError') console.error(e);
  } finally {
    isLoadingMore = false;
  }
}

/* PC Hover Intent Prefetch: warm folder browse payload on 140ms hover for 0ms click */
let _hoverPrefetchTimer = null;
function prefetchFolderOnHover(pathStr){
  if(_isMobileViewport() || !pathStr) return;
  clearTimeout(_hoverPrefetchTimer);
  _hoverPrefetchTimer = setTimeout(()=>{
    const qs = _buildBrowseParams(pathStr, 0, '').toString();
    if(browseClientCache.has(qs)) return;
    fetch('/api/browse?' + qs).then(r => r.ok ? r.json() : null).then(d => {
      if(d) _browseCacheSet(qs, d);
    }).catch(()=>{});
  }, 140);
}
function cancelFolderPrefetch(){ clearTimeout(_hoverPrefetchTimer); }

/* ================= BOOKMARKS (SYNCED TO MOBILE STRIP + DESKTOP SIDEBAR + MODAL) ================= */
function renderBookmarksUI(){
  const desk = document.getElementById('bmListDesktop');
  const mob = document.getElementById('mobileBmList');
  const modWrap = document.getElementById('modalBmWrap');
  const modList = document.getElementById('modalBmList');

  if(!cachedBookmarks.length){
    desk.innerHTML = '<div style="font-size:11.5px;color:var(--text-faint);padding-top:3px;">选定文件夹后点「+ 收藏当前」</div>';
    mob.innerHTML = '<span style="font-size:11.5px;color:var(--text-faint);white-space:nowrap;">暂无收藏</span>';
    modWrap.style.display = 'none';
    return;
  }

  desk.innerHTML = cachedBookmarks.map(b => {
    const enc = encodeURIComponent(JSON.stringify(b.folders));
    return `<div class="bm-item" title="${b.folders.join('\n')}" onclick="openBookmark('${enc}')">
      <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">⭐ ${b.name} <span style="color:var(--text-faint);">(${b.folders.length})</span></span>
      <span class="bm-del" onclick="event.stopPropagation();deleteBookmark(${b.id})" title="删除">×</span>
    </div>`;
  }).join('');

  const chipsHtml = cachedBookmarks.map(b => {
    const enc = encodeURIComponent(JSON.stringify(b.folders));
    const isAct = b.folders.length === selectedFolders.size && b.folders.every(f => selectedFolders.has(f));
    return `<span class="bm-chip ${isAct?'active':''}" title="${b.name}" onclick="openBookmark('${enc}')">
      <span class="bm-chip-text">${b.name}</span>
      <span class="bm-x" onclick="event.stopPropagation();deleteBookmark(${b.id})">×</span>
    </span>`;
  }).join('');
  mob.innerHTML = chipsHtml;
  modList.innerHTML = chipsHtml;
  modWrap.style.display = 'block';
}

async function loadBookmarks(){
  const res = await fetch('/api/bookmarks?space=' + currentSpace);
  if(!res.ok) return;
  const data = await res.json();
  cachedBookmarks = data.bookmarks || [];
  renderBookmarksUI();
}

async function saveCurrentBookmark(){
  if(selectedFolders.size === 0){
    alert('当前为全库视图，请先点击「📁 文件夹」选择 1 个或多个目录后再收藏！');
    return;
  }
  const folders = [...selectedFolders];
  const suggested = folders.length === 1 ? folders[0].split('\\').slice(-1)[0] : (folders[0].split('\\').slice(-1)[0] + ' 等' + folders.length + '个');
  const name = prompt('给这个收藏路径起个名字：', suggested);
  if(!name || !name.trim()) return;
  await fetch('/api/bookmarks', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({space: currentSpace, name: name.trim(), folders})
  });
  await loadBookmarks();
}

async function openBookmark(encodedJson){
  const folders = JSON.parse(decodeURIComponent(encodedJson));
  selectedFolders = new Set(folders);
  closeFolderModal();
  if(browseMode === 'folder' && folders.length === 1){
    renderBookmarksUI();
    await navigateFolder(folders[0], true);
    return;
  }
  renderActiveFolders();
  renderBookmarksUI();
  await Promise.all([loadTags(), loadAssets(false)]);
}

async function deleteBookmark(id){
  await fetch('/api/bookmarks/' + id, {method:'DELETE'});
  await loadBookmarks();
}

/* ================= COLLAPSIBLE HIERARCHICAL FOLDER TREE ================= */
function buildFolderTree(folders){
  const nodeMap = new Map();
  folders.forEach(f => {
    const norm = f.path.replace(/\//g, '\\').replace(/\\+$/, '');
    const key = norm.toLowerCase();
    const parts = norm.split('\\');
    const name = parts[parts.length - 1] || norm;
    nodeMap.set(key, {path: norm, key, name, count: f.count, children: []});
  });
  const roots = [];
  nodeMap.forEach(node => {
    const lastSep = node.path.lastIndexOf('\\');
    const parentKey = lastSep > 0 ? node.path.slice(0, lastSep).toLowerCase() : '';
    const parent = nodeMap.get(parentKey);
    if(parent && parent !== node){
      parent.children.push(node);
    } else {
      roots.push(node);
    }
  });
  const sortNodes = arr => {
    arr.sort((a,b) => a.name.localeCompare(b.name, 'zh-CN', {numeric:true}));
    arr.forEach(n => sortNodes(n.children));
  };
  sortNodes(roots);
  return roots;
}

function expandAncestorsOf(pathStr){
  const norm = pathStr.replace(/\//g, '\\').replace(/\\+$/, '');
  const parts = norm.split('\\');
  for(let i = 2; i < parts.length; i++){
    expandedFolders.add(parts.slice(0, i).join('\\').toLowerCase());
  }
}

async function openFolderModal(){
  draftFolders = new Set(selectedFolders);
  expandedFolders.clear();
  draftFolders.forEach(f => expandAncestorsOf(f));
  document.getElementById('folderSearch').value = '';
  document.getElementById('folderList').innerHTML = '<div style="padding:14px;color:var(--text-sub);font-size:12px;">正在加载目录树...</div>';
  renderBookmarksUI();
  document.getElementById('folderModal').classList.add('show');
  const res = await fetch('/api/folders?space=' + currentSpace);
  const data = await res.json();
  cachedFolders = data.folders || [];
  folderTreeRoots = buildFolderTree(cachedFolders);
  /* If there is only 1 root, auto-expand first level for convenience */
  if(folderTreeRoots.length === 1){
    expandedFolders.add(folderTreeRoots[0].key);
  }
  renderFolderList();
}
function closeFolderModal(){ document.getElementById('folderModal').classList.remove('show'); }

function toggleFolderExpand(key){
  if(expandedFolders.has(key)) expandedFolders.delete(key);
  else expandedFolders.add(key);
  renderFolderList();
}

function renderFolderTreeNodes(nodes, depth){
  let html = '';
  for(const n of nodes){
    const hasKids = n.children.length > 0;
    const isOpen = expandedFolders.has(n.key);
    const chk = draftFolders.has(n.path) ? 'checked' : '';
    const escPath = n.path.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
    const escKey = n.key.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
    const pad = 8 + depth * 18;
    const toggleCls = hasKids ? 'ft-toggle' : 'ft-toggle leaf';
    const subBadge = hasKids && !isOpen ? `<span class="folder-subcnt">+${n.children.length}</span>` : '';
    const labelText = depth === 0 ? n.path : n.name;
    html += `<div class="folder-row" style="padding-left:${pad}px;">
      <span class="${toggleCls}" onclick="event.stopPropagation();toggleFolderExpand('${escKey}')">${isOpen ? '▾' : '▸'}</span>
      <input type="checkbox" ${chk} onchange="toggleDraftFolder('${escPath}', this.checked)" />
      <span class="folder-path" title="${n.path}" onclick="${hasKids ? `toggleFolderExpand('${escKey}')` : `toggleDraftFolderClick('${escPath}')`}">📁 ${labelText}</span>
      ${subBadge}
      <span class="folder-cnt">${typeof n.count === 'number' ? n.count.toLocaleString() + ' 项' : n.count}</span>
    </div>`;
    if(hasKids && isOpen){
      html += renderFolderTreeNodes(n.children, depth + 1);
    }
  }
  return html;
}

function toggleDraftFolderClick(p){
  if(draftFolders.has(p)) draftFolders.delete(p); else draftFolders.add(p);
  renderFolderList();
}

function renderFolderList(){
  const kw = document.getElementById('folderSearch').value.trim().toLowerCase();
  const el = document.getElementById('folderList');
  if(!kw){
    if(!folderTreeRoots.length){
      el.innerHTML = '<div style="padding:14px;color:var(--text-sub);font-size:12px;">暂无已索引目录</div>';
      return;
    }
    el.innerHTML = renderFolderTreeNodes(folderTreeRoots, 0);
    return;
  }
  const filtered = cachedFolders.filter(f => f.path.toLowerCase().includes(kw)).slice(0, 200);
  if(!filtered.length){
    el.innerHTML = '<div style="padding:14px;color:var(--text-sub);font-size:12px;">无匹配目录（可点「+ 手动路径」输入）</div>';
    return;
  }
  el.innerHTML = filtered.map(f => {
    const chk = draftFolders.has(f.path) ? 'checked' : '';
    const esc = f.path.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
    return `<label class="folder-row">
      <input type="checkbox" ${chk} onchange="toggleDraftFolder('${esc}', this.checked)" />
      <span class="folder-path" title="${f.path}">${f.path}</span>
      <span class="folder-cnt">${typeof f.count === 'number' ? f.count.toLocaleString() + ' 项' : f.count}</span>
    </label>`;
  }).join('');
}

function toggleDraftFolder(p, checked){ if(checked) draftFolders.add(p); else draftFolders.delete(p); }
function addCustomFolder(){
  const p = prompt('请输入完整目录路径（如 W:\\Photos\\2026 或 \\\\192.168.1.10\\Photos）：');
  if(p && p.trim()){
    const clean = p.trim().replace(/\//g, '\\').replace(/\\+$/, '');
    draftFolders.add(clean);
    if(!cachedFolders.some(x => x.path.toLowerCase() === clean.toLowerCase())){
      cachedFolders.unshift({path: clean, count: '自定义'});
      folderTreeRoots = buildFolderTree(cachedFolders);
    }
    expandAncestorsOf(clean);
    renderFolderList();
  }
}
function clearFoldersInModal(){ draftFolders.clear(); applyFolders(); }
async function applyFolders(){
  selectedFolders = new Set(draftFolders);
  closeFolderModal();
  if(browseMode === 'folder' && selectedFolders.size === 1){
    renderBookmarksUI();
    await navigateFolder([...selectedFolders][0], true);
    return;
  }
  if(browseMode === 'folder' && selectedFolders.size === 0){
    renderBookmarksUI();
    await navigateFolder(currentSpace === 'shoot' ? shootPrefix : '', true);
    return;
  }
  renderActiveFolders();
  renderBookmarksUI();
  await Promise.all([loadTags(), loadAssets(false)]);
}
async function removeActiveFolder(p){
  selectedFolders.delete(p);
  renderActiveFolders();
  renderBookmarksUI();
  await Promise.all([loadTags(), loadAssets(false)]);
}
function renderActiveFolders(){
  const bar = document.getElementById('activeFoldersBar');
  const btn = document.getElementById('btnFolder');
  if(selectedFolders.size === 0){
    bar.classList.remove('show');
    bar.innerHTML = '';
    btn.className = 'btn';
    btn.innerHTML = '<svg class="ico"><use href="#ic-folder"/></svg><span>文件夹</span>';
    return;
  }
  btn.className = 'btn folder-active';
  btn.innerHTML = `<svg class="ico"><use href="#ic-folder"/></svg><span>已选 ${selectedFolders.size}</span>`;
  const chips = [...selectedFolders].map(p => {
    const esc = p.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
    const shortName = p.split('\\').slice(-2).join('\\');
    return `<span class="f-chip" title="${p}" onclick="removeActiveFolder('${esc}')">${shortName} ×</span>`;
  }).join('');
  bar.innerHTML = `<span style="color:var(--ok-text);font-weight:600;">限定目录：</span>${chips}
    <div style="margin-left:auto;display:flex;gap:6px;">
      <button class="btn gold" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="saveCurrentBookmark()"><svg class="ico ico-sm"><use href="#ic-star"/></svg>收藏</button>
      <button class="btn" style="min-height:30px;padding:4px 10px;font-size:12px;" onclick="selectedFolders.clear();renderActiveFolders();renderBookmarksUI();loadTags();loadAssets(false);">全部目录</button>
    </div>`;
  bar.classList.add('show');
}

/* ================= ZERO-LATENCY CLIENT-SIDE TAG TREE RENDERING ================= */
function renderTimeTree(items){
  const years = {};
  items.forEach(x => {
    const parts = x.tag.split('/');
    if(parts.length === 2){
      const y = parts[1];
      years[y] = years[y] || {tag: x.tag, count: x.count, months: []};
      years[y].count = x.count;
    } else if(parts.length === 3){
      const y = parts[1];
      years[y] = years[y] || {tag: 'Time/' + y, count: 0, months: []};
      years[y].months.push(x);
    }
  });
  const sortedYears = Object.keys(years).sort((a,b) => b.localeCompare(a));
  if(!sortedYears.length) return '';
  return `<div class="time-tree">` + sortedYears.map(y => {
    const node = years[y];
    const isOpen = expandedYears.has(y);
    const yCls = includeTags.has(node.tag) ? 'pill inc' : (excludeTags.has(node.tag) ? 'pill exc' : 'pill');
    const monthsHtml = node.months.sort((a,b)=>b.tag.localeCompare(a.tag)).map(m => {
      const mCls = includeTags.has(m.tag) ? 'pill inc' : (excludeTags.has(m.tag) ? 'pill exc' : 'pill');
      const mLabel = m.tag.split('/')[2];
      return `<span class="${mCls}" onclick="toggleTag('${m.tag}')">${mLabel} (${m.count})</span>`;
    }).join('');
    return `<div class="time-year-node" data-year-node="${y}">
      <div class="time-year-row">
        <span class="tree-arrow ${isOpen ? 'open' : ''}" onclick="toggleYearNode('${y}')">▸</span>
        <span class="${yCls}" onclick="toggleTag('${node.tag}')">${y}年 (${node.count})</span>
        <span style="font-size:11px;color:var(--text-faint);margin-left:auto;cursor:pointer;" onclick="toggleYearNode('${y}')">${node.months.length}个月</span>
      </div>
      <div class="time-months-wrap ${isOpen ? 'open' : ''}"><div class="time-months-inner"><div class="time-months">${monthsHtml}</div></div></div>
    </div>`;
  }).join('') + `</div>`;
}

function renderTagPanel(){
  const panel = document.getElementById('nsPanel');
  const nsMap = (lastTagData && lastTagData.namespaces) || {};
  const order = ['Rating','Stage','Time','Device','Source','Content','Location','Subject','Meta'];
  const keys = Object.keys(nsMap).sort((a,b)=> (order.indexOf(a)===-1?99:order.indexOf(a)) - (order.indexOf(b)===-1?99:order.indexOf(b)));
  panel.innerHTML = keys.map(ns => {
    if(ns === 'Time'){
      return `<div class="ns-group"><div class="ns-title">Time (按年份折叠)</div>${renderTimeTree(nsMap[ns])}</div>`;
    }
    const pills = nsMap[ns].map(x => {
      const cls = includeTags.has(x.tag) ? 'pill inc' : (excludeTags.has(x.tag) ? 'pill exc' : 'pill');
      const label = x.tag === ns ? ns : x.tag.slice(ns.length + 1);
      return `<span class="${cls}" onclick="toggleTag('${x.tag.replace(/'/g,"\\'")}')">${label} (${x.count})</span>`;
    }).join('');
    return `<div class="ns-group"><div class="ns-title">${ns}</div><div class="pills">${pills}</div></div>`;
  }).join('') || '<div style="font-size:12px;color:var(--text-sub);">当前范围暂无已索引标签</div>';
}

/* Instant 0ms local surgical DOM toggle for smooth CSS grid-row accordion (zero panel rebuild) */
function toggleYearNode(y){
  const willOpen = !expandedYears.has(y);
  if(willOpen) expandedYears.add(y); else expandedYears.delete(y);
  const nodeEl = document.querySelector(`.time-year-node[data-year-node="${y}"]`);
  if(nodeEl){
    const arrow = nodeEl.querySelector('.tree-arrow');
    const wrap = nodeEl.querySelector('.time-months-wrap');
    if(arrow) arrow.classList.toggle('open', willOpen);
    if(wrap) wrap.classList.toggle('open', willOpen);
    return;
  }
  renderTagPanel();
}

function toggleTag(tag){
  if(includeTags.has(tag)){ includeTags.delete(tag); excludeTags.add(tag); }
  else if(excludeTags.has(tag)){ excludeTags.delete(tag); }
  else { includeTags.add(tag); }
  renderTagPanel();
  loadAssets(false);
}

function clearFilters(){
  includeTags.clear(); excludeTags.clear();
  document.getElementById('q').value = '';
  renderTagPanel();
  loadAssets(false);
}

async function loadTags(){
  if(tagsAbort) tagsAbort.abort();
  tagsAbort = new AbortController();
  const params = new URLSearchParams();
  params.set('space', currentSpace);
  selectedFolders.forEach(f => params.append('folders', f));
  try {
    const res = await fetch('/api/tags?' + params.toString(), {signal: tagsAbort.signal});
    lastTagData = await res.json();
    renderTagPanel();
  } catch(e){ if(e.name !== 'AbortError') console.error(e); }
}

/* ================= ASSETS LOADER (120Hz CURSOR PAGINATION + INCREMENTAL DOM APPEND) ================= */
async function loadAssets(append=false){
  if(!append){
    if(assetsAbort) assetsAbort.abort();
    assetsAbort = new AbortController();
    currentOffset = 0;
    currentCursor = '';
    lastItems = [];
  } else {
    if(isLoadingMore) return;
    isLoadingMore = true;
  }
  const prevLen = lastItems.length;
  const params = new URLSearchParams();
  params.set('space', currentSpace);
  params.set('sort', currentSort);
  params.set('limit', String(PAGE_SIZE));
  if(append && currentCursor) params.set('cursor', currentCursor);
  else params.set('offset', String(currentOffset));
  selectedFolders.forEach(f => params.append('folders', f));
  includeTags.forEach(t => params.append('include', t));
  excludeTags.forEach(t => params.append('exclude', t));
  const q = document.getElementById('q').value.trim();
  if(q) params.set('q', q);

  try {
    const res = await fetch('/api/assets?' + params.toString(), {signal: assetsAbort ? assetsAbort.signal : undefined});
    const data = await res.json();
    currentTotal = data.total;
    currentCursor = data.next_cursor || '';
    lastItems = append ? lastItems.concat(data.items) : data.items;

    const spLabel = currentSpace === 'shoot' ? '拍摄库' : '私人库';
    const scopeLabel = selectedFolders.size > 0 ? ` · ${selectedFolders.size}目录` : ' · 全库';
    const ftsTag = data.fts_used ? ' · ⚡FTS5' : '';
    document.getElementById('statText').textContent = `${spLabel}${scopeLabel} · ${currentTotal.toLocaleString()} 项（已载入 ${lastItems.length}）${ftsTag}`;
    renderContent(append ? prevLen : -1);
    document.getElementById('loadMoreWrap').style.display = lastItems.length < currentTotal ? 'block' : 'none';
  } catch(e){
    if(e.name !== 'AbortError') console.error(e);
  } finally {
    isLoadingMore = false;
  }
}

async function loadMore(){
  if(lastItems.length >= currentTotal || isLoadingMore) return;
  currentOffset += PAGE_SIZE;
  if(browseMode === 'folder') await loadFolderBrowse(true);
  else await loadAssets(true);
}

function _isCutFolder(p){
  return fsClipboard && fsClipboard.mode === 'cut' && fsClipboard.folder_paths.includes(p);
}
function _isCutFile(id){
  return fsClipboard && fsClipboard.mode === 'cut' && fsClipboard.asset_ids.includes(id);
}

function renderSubfoldersHtml(){
  if(browseMode !== 'folder' || !browseSubfolders.length) return '';
  if(viewMode === 'list'){
    const rows = browseSubfolders.map((sf, sidx) => {
      const esc = _escJs(sf.path);
      const sel = selectedFolderPaths.has(sf.path) ? 'selected' : '';
      const cut = _isCutFolder(sf.path) ? 'cut-dim' : '';
      const thumb = sf.cover_url
        ? `<img class="list-thumb" loading="lazy" decoding="async" src="${sf.cover_url}" />`
        : `<div class="list-thumb" style="display:flex;align-items:center;justify-content:center;"><svg class="ico"><use href="#ic-folder"/></svg></div>`;
      const dragAttrs = browseCanWrite
        ? `draggable="true" ondragstart="onEntryDragStart(event,'folder','${esc}')" ondragover="onFolderDragOver(event,this)" ondragleave="onFolderDragLeave(this)" ondrop="onFolderDrop(event,this,'${esc}')"`
        : '';
      return `<tr class="${sel} ${cut}" data-folder-idx="${sidx}" data-folder-path="${_escHtml(sf.path)}" ${dragAttrs}
        onclick="onFolderCardClick(event, ${sidx})"
        onmouseenter="prefetchFolderOnHover('${esc}')" onmouseleave="cancelFolderPrefetch()"
        oncontextmenu="openEntryContextMenu(event,'folder',${sidx})"
        ontouchstart="startLongPress(event,'folder',${sidx})" ontouchmove="cancelLongPress(event)" ontouchend="cancelLongPress()">
        <td style="width:58px;">${thumb}</td>
        <td style="font-weight:600;color:var(--text);">📁 ${_escHtml(sf.name)}${sf.is_empty ? ' <span style="font-size:10.5px;color:var(--text-faint);font-weight:400;">(空)</span>' : ''}</td>
        <td style="color:var(--text-sub);">文件夹</td>
        <td style="color:var(--text-sub);">${sf.rel_path ? _escHtml(sf.rel_path) : '目录'}</td>
        <td style="text-align:right;color:var(--text-sub);">${sf.count.toLocaleString()} 项</td>
        <td style="width:42px;text-align:right;"><button class="list-more-btn" onclick="event.stopPropagation();openEntryActionUI(event,'folder',${sidx})" title="更多操作">⋮</button></td>
      </tr>`;
    }).join('');
    return `<div class="section-divider"><svg class="ico ico-sm"><use href="#ic-folder"/></svg>子文件夹 (${browseSubfolders.length})</div>
      <table class="details-table"><tbody>${rows}</tbody></table>`;
  }
  const cards = browseSubfolders.map((sf, sidx) => {
    const esc = _escJs(sf.path);
    const sel = selectedFolderPaths.has(sf.path) ? ' selected' : '';
    const cut = _isCutFolder(sf.path) ? ' cut-dim' : '';
    const cover = sf.cover_url
      ? `<img loading="lazy" decoding="async" src="${sf.cover_url}" />`
      : `<div class="folder-card-icon-empty"><svg class="ico"><use href="#ic-folder"/></svg></div>`;
    const dragAttrs = browseCanWrite
      ? `draggable="true" ondragstart="onEntryDragStart(event,'folder','${esc}')" ondragover="onFolderDragOver(event,this)" ondragleave="onFolderDragLeave(this)" ondrop="onFolderDrop(event,this,'${esc}')"`
      : '';
    return `<div class="folder-card${sel}${cut}" data-folder-idx="${sidx}" data-folder-path="${_escHtml(sf.path)}" ${dragAttrs}
      onclick="onFolderCardClick(event, ${sidx})"
      onmouseenter="prefetchFolderOnHover('${esc}')" onmouseleave="cancelFolderPrefetch()"
      oncontextmenu="openEntryContextMenu(event,'folder',${sidx})"
      ontouchstart="startLongPress(event,'folder',${sidx})" ontouchmove="cancelLongPress(event)" ontouchend="cancelLongPress()">
      <span class="card-sel-dot" onclick="event.stopPropagation();toggleFolderSelection(${sidx})">✓</span>
      <button class="card-more-btn" onclick="event.stopPropagation();openEntryActionUI(event,'folder',${sidx})" title="文件夹操作">⋮</button>
      <div class="thumb-wrap">${cover}</div>
      <div class="meta">
        <div class="fname" title="${_escHtml(sf.path)}"><svg class="ico ico-sm" style="width:14px;height:14px;margin-right:4px;vertical-align:-2px;"><use href="#ic-folder"/></svg>${_escHtml(sf.name)}</div>
        <div class="sub"><span>${sf.rel_path ? _escHtml(sf.rel_path) : (sf.is_empty ? '空目录' : '目录')}</span><span style="color:var(--gold-text);font-weight:600;">${sf.count.toLocaleString()} 项</span></div>
      </div>
    </div>`;
  }).join('');
  return `<div class="section-divider"><svg class="ico ico-sm"><use href="#ic-folder"/></svg>子文件夹 (${browseSubfolders.length})</div><div class="grid">${cards}</div>`;
}

function _renderFileItemHtml(it, idx){
  const sel = selectedIds.has(it.id) ? 'selected' : '';
  const cut = _isCutFile(it.id) ? 'cut-dim' : '';
  const stars = it.rating > 0 ? '★'.repeat(it.rating) : '';
  const prio = idx < 12 ? 'fetchpriority="high"' : 'loading="lazy"';
  const isF = browseMode === 'folder';
  const dragAttr = (isF && browseCanWrite) ? `draggable="true" ondragstart="onEntryDragStart(event,'file',${it.id})"` : '';
  const ctxAttrs = isF
    ? `oncontextmenu="openEntryContextMenu(event,'file',${idx})" ontouchstart="startLongPress(event,'file',${idx})" ontouchmove="cancelLongPress(event)" ontouchend="cancelLongPress()"`
    : '';

  if(viewMode === 'list'){
    const thumb = it.thumb_url ? `<img class="list-thumb" ${prio} decoding="async" src="${it.thumb_url}" />` : '';
    const cal = it.time_calibrated ? ' <span style="color:var(--gold);font-size:10px;">[校准]</span>' : '';
    const moreTd = isF ? `<td style="width:42px;text-align:right;"><button class="list-more-btn" onclick="event.stopPropagation();openEntryActionUI(event,'file',${idx})" title="更多操作">⋮</button></td>` : '';
    return `<tr class="${sel} ${cut}" data-idx="${idx}" data-id="${it.id}" ${dragAttr} ${ctxAttrs} onclick="onCardClick(${idx})">
      <td style="width:58px;">${thumb}</td>
      <td style="font-weight:500;">${_escHtml(it.filename)}</td>
      <td style="white-space:nowrap;color:var(--text-sub);">${_escHtml(it.capture_time)}${cal}</td>
      <td style="white-space:nowrap;color:var(--text-sub);">${_escHtml(it.primary_kind)} (${_escHtml(it.ext)})</td>
      <td style="white-space:nowrap;text-align:right;color:var(--text-sub);">${it.size_mb} MB</td>
      <td class="item-stars-cell" style="white-space:nowrap;color:var(--gold);">${stars || '-'}</td>
      ${moreTd}
    </tr>`;
  }

  const thumb = it.thumb_url
    ? `<img ${prio} decoding="async" src="${it.thumb_url}" />`
    : `<div style="color:var(--text-faint);font-size:12px;">${_escHtml(it.ext)}</div>`;
  const cal = it.time_calibrated ? `<span class="cal-badge">校准</span>` : '';
  const moreBtn = isF ? `<button class="card-more-btn" onclick="event.stopPropagation();openEntryActionUI(event,'file',${idx})" title="文件操作">⋮</button>` : '';
  return `<div class="card ${sel} ${cut}" data-idx="${idx}" data-id="${it.id}" ${dragAttr} ${ctxAttrs} onclick="onCardClick(${idx})">
    <span class="card-sel-dot" onclick="event.stopPropagation();toggleFileSelection(${idx})">✓</span>
    ${moreBtn}
    <div class="thumb-wrap">${thumb}<span class="badge">${_escHtml(it.primary_kind)}</span>${cal}</div>
    <div class="meta">
      <div class="fname" title="${_escHtml(it.filename)}">${_escHtml(it.filename)}</div>
      <div class="sub"><span>${_escHtml((it.capture_time || '').slice(0,10))}</span><span class="item-stars-cell" style="color:var(--gold-text)">${stars || (it.size_mb + ' MB')}</span></div>
    </div>
  </div>`;
}

/* 120Hz Incremental DOM Renderer: appendFromIdx >= 0 appends ONLY new nodes in O(page_size)! */
function renderContent(appendFromIdx=-1){
  const box = document.getElementById('contentContainer');
  if(appendFromIdx >= 0 && appendFromIdx < lastItems.length){
    const target = document.getElementById(viewMode === 'list' ? 'itemsListBody' : 'itemsGridBox');
    if(target){
      let chunk = '';
      for(let i = appendFromIdx; i < lastItems.length; i++){
        chunk += _renderFileItemHtml(lastItems[i], i);
      }
      target.insertAdjacentHTML('beforeend', chunk);
      return;
    }
  }

  const subHtml = renderSubfoldersHtml();
  const filesHeader = (browseMode === 'folder' && browseSubfolders.length && lastItems.length)
    ? `<div class="section-divider">${browseRecursive && document.getElementById('q').value.trim() ? '匹配文件' : '当前目录直属文件'} (${currentTotal.toLocaleString()})</div>` : '';

  if(!lastItems.length && browseMode === 'folder'){
    const emptyHint = browseCanWrite
      ? `<div style="padding:44px 16px;text-align:center;color:var(--text-sub);font-size:13px;">
           <div style="margin-bottom:10px;"><svg class="ico" style="width:42px;height:42px;"><use href="#ic-folder"/></svg></div>
           <div>当前文件夹为空${document.getElementById('q').value.trim() ? '（无匹配结果）' : ''}</div>
           <div style="display:flex;gap:8px;justify-content:center;margin-top:14px;flex-wrap:wrap;">
             <button class="btn primary" onclick="openCreateFolderModal()"><svg class="ico ico-sm"><use href="#ic-folder-plus"/></svg>新建文件夹</button>
             <button class="btn" onclick="triggerFileUpload()"><svg class="ico ico-sm"><use href="#ic-upload"/></svg>上传文件</button>
           </div>
         </div>`
      : '<div style="padding:36px 16px;text-align:center;color:var(--text-sub);font-size:13px;">当前文件夹为空</div>';
    box.innerHTML = subHtml || emptyHint;
    return;
  }

  let bodyHtml = '';
  for(let i = 0; i < lastItems.length; i++){
    bodyHtml += _renderFileItemHtml(lastItems[i], i);
  }

  if(viewMode === 'list'){
    const actTh = browseMode === 'folder' ? '<th style="width:42px;"></th>' : '';
    box.innerHTML = subHtml + filesHeader + `<table class="details-table">
      <thead><tr><th>预览</th><th>文件名</th><th>时间</th><th>类型</th><th style="text-align:right;">大小</th><th>评分</th>${actTh}</tr></thead>
      <tbody id="itemsListBody">${bodyHtml}</tbody>
    </table>`;
    return;
  }

  box.innerHTML = subHtml + filesHeader + `<div class="grid" id="itemsGridBox">${bodyHtml}</div>`;
}

/* ================= O(1) SURGICAL DOM PATCHING + BATCH MODE ================= */
function patchFileSelectionInDom(idx, isSel){
  const el = document.querySelector(`[data-idx="${idx}"]`);
  if(el) el.classList.toggle('selected', isSel);
}
function patchFolderSelectionInDom(sidx, isSel){
  const el = document.querySelector(`[data-folder-idx="${sidx}"]`);
  if(el) el.classList.toggle('selected', isSel);
}
function patchItemRatingInDom(id, rating){
  const it = lastItems.find(x => x.id === id);
  const el = document.querySelector(`[data-id="${id}"] .item-stars-cell`);
  if(el && it){
    const stars = rating > 0 ? '★'.repeat(rating) : '';
    el.textContent = viewMode === 'list' ? (stars || '-') : (stars || (it.size_mb + ' MB'));
  }
}

function toggleSelectMode(forceState){
  selectMode = typeof forceState === 'boolean' ? forceState : !selectMode;
  if(!selectMode){ selectedIds.clear(); selectedFolderPaths.clear(); }
  document.body.classList.toggle('in-select-mode', selectMode);
  document.getElementById('btnSelect').classList.toggle('active', selectMode);
  document.getElementById('batchBar').classList.toggle('show', selectMode);
  updateSelCount();
  syncFolderCrudChrome();
  if(!selectMode){
    document.querySelectorAll('.selected').forEach(el => el.classList.remove('selected'));
  }
}

function updateSelCount(){
  const totalSel = selectedIds.size + selectedFolderPaths.size;
  const parts = [];
  if(selectedFolderPaths.size > 0) parts.push(`${selectedFolderPaths.size} 文件夹`);
  if(selectedIds.size > 0) parts.push(`${selectedIds.size} 文件`);
  document.getElementById('selCount').textContent = totalSel > 0 ? `已选 ${parts.join(' · ')}` : '已选 0 项';
  const renBtn = document.getElementById('btnBatchRename');
  if(renBtn) renBtn.style.display = totalSel === 1 ? 'inline-flex' : 'none';
  const cmpBtn = document.getElementById('btnCompare');
  if(cmpBtn){
    cmpBtn.classList.toggle('primary', selectedIds.size === 2);
    cmpBtn.innerHTML = `<svg class="ico ico-sm"><use href="#ic-compare"/></svg>对比${selectedIds.size === 2 ? ' (2)' : ''}`;
  }
}

function toggleFileSelection(idx){
  const it = lastItems[idx];
  if(!it) return;
  if(!selectMode) toggleSelectMode(true);
  const nextSel = !selectedIds.has(it.id);
  if(nextSel) selectedIds.add(it.id); else selectedIds.delete(it.id);
  patchFileSelectionInDom(idx, nextSel);
  updateSelCount();
}

function toggleFolderSelection(sidx){
  const sf = browseSubfolders[sidx];
  if(!sf) return;
  if(!selectMode) toggleSelectMode(true);
  const nextSel = !selectedFolderPaths.has(sf.path);
  if(nextSel) selectedFolderPaths.add(sf.path); else selectedFolderPaths.delete(sf.path);
  patchFolderSelectionInDom(sidx, nextSel);
  updateSelCount();
}

function onFolderCardClick(ev, sidx){
  if(_longPressFired){ _longPressFired = false; return; }
  const sf = browseSubfolders[sidx];
  if(!sf) return;
  if(selectMode || (ev && (ev.ctrlKey || ev.metaKey))){
    toggleFolderSelection(sidx);
    return;
  }
  navigateFolder(sf.path, true);
}

function onCardClick(idx){
  if(_longPressFired){ _longPressFired = false; return; }
  const it = lastItems[idx];
  if(!it) return;
  if(selectMode){
    toggleFileSelection(idx);
    return;
  }
  openLightbox(idx);
}

/* ================= FULLSCREEN LIGHTBOX PRO (3-SLOT CAROUSEL, PINCH, ROTATE, GRAVITY, SLIDESHOW) ================= */
let lbRotate = 0;
let lbOriginalMode = false;
let lbLandscapeMode = false;
let lbHudTimer = null;
let lbToastTimer = null;
let lbTransitioning = false;
let ssRunning = false;
let ssTimer = null;
let ssIntervalSec = Number(localStorage.getItem('mh_ss_sec') || '4');
let ssAnim = localStorage.getItem('mh_ss_anim') || 'slide';
let ssLoop = (localStorage.getItem('mh_ss_loop') ?? '1') === '1';

function showLbToast(msg){
  const el = document.getElementById('lbToast');
  if(!el) return;
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(lbToastTimer);
  lbToastTimer = setTimeout(()=> el.classList.remove('show'), 1600);
}

const HUD_AUTO_HIDE_MS = 3800;
let lbLastTouchEnd = 0;

function resetHudAutoHide(){
  clearTimeout(lbHudTimer);
  const lb = document.getElementById('lightbox');
  if(!lb || lbIdx < 0) return;
  lb.classList.remove('hud-hidden');
  if(lbSheetOpen || document.getElementById('ssModal').classList.contains('show')) return;
  lbHudTimer = setTimeout(()=>{
    if(lbIdx >= 0 && !lbSheetOpen && !document.getElementById('ssModal').classList.contains('show')){
      lb.classList.add('hud-hidden');
    }
  }, HUD_AUTO_HIDE_MS);
}

let lbHdTimer = null;
let lbHdToken = 0;
let lbWarmImg = null;
let lbVideoActive = false;
/* Bounded LRU set of already-loaded HD/original URLs so revisiting a photo skips thumbnail->HD reload */
const lbLoadedHdUrls = new Set();
function _markHdLoaded(url){
  if(!url) return;
  if(lbLoadedHdUrls.has(url)) lbLoadedHdUrls.delete(url);
  lbLoadedHdUrls.add(url);
  if(lbLoadedHdUrls.size > 120){
    const oldest = lbLoadedHdUrls.values().next().value;
    lbLoadedHdUrls.delete(oldest);
  }
}

function _fmtSec(sec){
  if(!isFinite(sec) || sec < 0) sec = 0;
  const m = Math.floor(sec / 60);
  const s = Math.floor(sec % 60);
  return `${String(m).padStart(2,'0')}:${String(s).padStart(2,'0')}`;
}

function _unloadActiveVideo(){
  lbVideoActive = false;
  const v = document.getElementById('lbVideo');
  if(v){
    try { v.pause(); v.removeAttribute('src'); v.load(); } catch(e){}
  }
  const hud = document.getElementById('lbSeekHud');
  if(hud) hud.classList.remove('show');
}

function startLightboxVideo(ev){
  if(ev) ev.stopPropagation();
  const it = lastItems[lbIdx];
  if(!it || it.primary_kind !== 'video') return;
  lbVideoActive = true;
  const wrap = document.getElementById('lbRotWrap');
  if(!wrap) return;
  wrap.innerHTML = `<video id="lbVideo" class="lb-video" controls autoplay playsinline preload="auto" poster="${it.thumb_url}" src="${it.file_url}"></video>`;
  resetHudAutoHide();
}

function _fitPhotoFrame(imgEl){
  if(!imgEl) return;
  const frame = imgEl.closest('.lb-photo-frame');
  const stage = document.getElementById('lbStage');
  if(!frame || !stage) return;
  const isCurrFrame = frame.id === 'lbPhotoFrame';
  const is90 = isCurrFrame && Math.abs(lbRotate % 180) === 90;
  const maxW = is90 ? (stage.clientHeight || window.innerHeight) : (stage.clientWidth || window.innerWidth);
  const maxH = is90 ? (stage.clientWidth || window.innerWidth) : (stage.clientHeight || window.innerHeight);
  const natW = imgEl.naturalWidth || 4;
  const natH = imgEl.naturalHeight || 3;
  const ratio = natW / Math.max(natH, 1);
  let w = maxW, h = maxW / ratio;
  if(h > maxH){ h = maxH; w = maxH * ratio; }
  frame.style.width = Math.round(w) + 'px';
  frame.style.height = Math.round(h) + 'px';
}

function _refitAllSlideFrames(){
  document.querySelectorAll('#lbTrack .lb-photo-frame > img:first-child').forEach(img => {
    if(img.complete && img.naturalWidth > 0) _fitPhotoFrame(img);
  });
}
window.addEventListener('resize', ()=>{ if(lbIdx >= 0) _refitAllSlideFrames(); });

function applyLbTransform(animate=false){
  const rotWrap = document.getElementById('lbRotWrap');
  const frame = document.getElementById('lbPhotoFrame');
  if(rotWrap){
    rotWrap.style.transform = `rotate(${lbRotate}deg)`;
  }
  const baseImg = document.getElementById('lbImg');
  if(baseImg && baseImg.complete && baseImg.naturalWidth > 0) _fitPhotoFrame(baseImg);
  if(frame){
    frame.style.transition = animate
      ? 'transform .22s cubic-bezier(.22,1,.36,1), border-radius .28s cubic-bezier(.16,1,.3,1), box-shadow .28s ease'
      : 'border-radius .28s cubic-bezier(.16,1,.3,1), box-shadow .28s ease';
    frame.style.transform = `translate3d(${lbPanX}px, ${lbPanY}px, 0) scale(${lbZoom})`;
  }
}

/* Render tightly aspect-fitted .lb-photo-frame so rounded corners (--card-r) & thumb/HD overlap BOTH work 100%! */
function renderSlideHtml(idx, isCurr){
  if(idx < 0 || idx >= lastItems.length) return '';
  const it = lastItems[idx];
  if(it.primary_kind === 'video'){
    if(isCurr){
      return `<div class="lb-rot-wrap" id="lbRotWrap">
        <div class="lb-video-poster-wrap">
          <div class="lb-photo-frame" id="lbPhotoFrame"><img id="lbImg" class="lb-media" src="${it.thumb_url}" onload="_fitPhotoFrame(this)" alt="" /></div>
          <button class="lb-play-fab" onclick="startLightboxVideo(event)" title="点击加载并播放视频">
            <svg viewBox="0 0 24 24"><polygon points="7,4.5 20,12 7,19.5" fill="#FFFFFF"/></svg>
          </button>
        </div>
      </div>`;
    }
    return `<div class="lb-rot-wrap"><div class="lb-photo-frame"><img class="lb-media" src="${it.thumb_url}" onload="_fitPhotoFrame(this)" alt="" /></div></div>`;
  }
  const targetUrl = lbOriginalMode ? `/original-view/${it.id}` : it.preview_url;
  const alreadyHd = lbLoadedHdUrls.has(targetUrl);
  if(isCurr){
    if(alreadyHd){
      return `<div class="lb-rot-wrap" id="lbRotWrap"><div class="lb-photo-frame" id="lbPhotoFrame"><img id="lbImg" class="lb-media" src="${targetUrl}" onload="_fitPhotoFrame(this)" onerror="this.src='${it.thumb_url}'" alt="" /></div></div>`;
    }
    return `<div class="lb-rot-wrap" id="lbRotWrap"><div class="lb-photo-frame" id="lbPhotoFrame"><img id="lbImg" class="lb-media" src="${it.thumb_url}" onload="_fitPhotoFrame(this)" alt="" /><img id="lbImgHd" class="lb-media lb-hd-overlay" alt="" /></div></div>`;
  }
  const sideUrl = alreadyHd ? targetUrl : it.thumb_url;
  return `<div class="lb-rot-wrap"><div class="lb-photo-frame"><img class="lb-media" src="${sideUrl}" onload="_fitPhotoFrame(this)" onerror="this.src='${it.thumb_url}'" alt="" /></div></div>`;
}

/* Progressive dwell-triggered HD upgrade (waits 360ms before fetching HD; skips completely if already loaded once!) */
function scheduleProgressiveHdLoad(idx, immediate=false){
  clearTimeout(lbHdTimer);
  const myToken = ++lbHdToken;
  const it = lastItems[idx];
  if(!it || it.primary_kind !== 'photo') return;

  const targetUrl = lbOriginalMode ? `/original-view/${it.id}` : it.preview_url;
  if(!targetUrl || targetUrl === it.thumb_url) return;

  const warmNext = () => {
    const nxt = lastItems[idx + 1];
    if(nxt && nxt.primary_kind === 'photo' && !lbOriginalMode && !lbLoadedHdUrls.has(nxt.preview_url)){
      const nextUrl = nxt.preview_url;
      lbWarmImg = new Image();
      lbWarmImg.decoding = 'async';
      lbWarmImg.onload = () => { _markHdLoaded(nextUrl); };
      lbWarmImg.src = nextUrl;
    }
  };

  /* Already loaded once -> no thumbnail-to-HD secondary transition needed! */
  if(lbLoadedHdUrls.has(targetUrl)){
    warmNext();
    return;
  }

  const delay = immediate ? 16 : 360;
  lbHdTimer = setTimeout(() => {
    if(myToken !== lbHdToken || lbIdx !== idx) return;
    const loader = new Image();
    loader.decoding = 'async';
    loader.onload = () => {
      _markHdLoaded(targetUrl);
      if(myToken !== lbHdToken || lbIdx !== idx) return;
      const hdEl = document.getElementById('lbImgHd');
      const baseEl = document.getElementById('lbImg');
      if(!hdEl) return;
      hdEl.src = targetUrl;
      if(baseEl){
        hdEl.style.transform = baseEl.style.transform;
      }
      requestAnimationFrame(() => {
        if(myToken !== lbHdToken || lbIdx !== idx) return;
        hdEl.classList.add('loaded');
        warmNext();
      });
    };
    loader.src = targetUrl;
  }, delay);
}

function toggleLbOriginal(){
  lbOriginalMode = !lbOriginalMode;
  const btn = document.getElementById('lbBtnOrig');
  if(btn) btn.classList.toggle('active', lbOriginalMode);
  if(lbIdx >= 0){
    const currEl = document.getElementById('lbSlideCurr');
    if(currEl) currEl.innerHTML = renderSlideHtml(lbIdx, true);
    applyLbTransform(false);
    scheduleProgressiveHdLoad(lbIdx, true);
  }
  showLbToast(lbOriginalMode ? '原图 1:1 模式：正在加载无压缩原图' : '已切回高清预览模式');
  resetHudAutoHide();
}

function _getCardThumbEl(idx){
  const card = document.querySelector(`[data-idx="${idx}"]`);
  if(!card) return null;
  return card.querySelector('img') || card.querySelector('.thumb-wrap') || card;
}

function _computeDestRect(natW, natH){
  const vw = window.innerWidth, vh = window.innerHeight;
  const ratio = (natW > 0 && natH > 0) ? (natW / natH) : (4 / 3);
  let w = vw, h = vw / ratio;
  if(h > vh){ h = vh; w = vh * ratio; }
  return { left: (vw - w) / 2, top: (vh - h) / 2, width: w, height: h };
}

/* Compute uniform scale + clip-path inset so 4:3 cropped tile <-> true-aspect fullscreen has ZERO aspect distortion */
function _calcUniformCoverTransform(fullRect, tileRect, visualRadius=12){
  const s = Math.max(tileRect.width / Math.max(fullRect.width, 1), tileRect.height / Math.max(fullRect.height, 1));
  const tx = (tileRect.left + tileRect.width / 2) - (fullRect.left + fullRect.width / 2);
  const ty = (tileRect.top + tileRect.height / 2) - (fullRect.top + fullRect.height / 2);
  const cropX = Math.max(0, (fullRect.width - tileRect.width / s) / 2);
  const cropY = Math.max(0, (fullRect.height - tileRect.height / s) / 2);
  const rad = (visualRadius / Math.max(s, 0.05)).toFixed(1);
  return {
    transform: `translate3d(${tx.toFixed(1)}px, ${ty.toFixed(1)}px, 0) scale(${s.toFixed(5)})`,
    clipPath: `inset(${cropY.toFixed(1)}px ${cropX.toFixed(1)}px ${cropY.toFixed(1)}px ${cropX.toFixed(1)}px round ${rad}px)`
  };
}

function _runHeroOpen(idx, it){
  const lb = document.getElementById('lightbox');
  const stage = document.getElementById('lbStage');
  const thumbEl = _getCardThumbEl(idx);
  if(!thumbEl || !it.thumb_url || window.matchMedia('(prefers-reduced-motion: reduce)').matches){
    lb.style.setProperty('--lb-bg-op', '1');
    stage.style.opacity = '1';
    return;
  }
  const srcRect = thumbEl.getBoundingClientRect();
  if(srcRect.width < 10 || srcRect.height < 10){
    lb.style.setProperty('--lb-bg-op', '1');
    stage.style.opacity = '1';
    return;
  }

  const natW = thumbEl.naturalWidth || srcRect.width;
  const natH = thumbEl.naturalHeight || srcRect.height;
  const dst = _computeDestRect(natW, natH);
  const startPose = _calcUniformCoverTransform(dst, srcRect, 12);

  lb.classList.add('lb-no-bg-trans');
  lb.style.setProperty('--lb-bg-op', '0');
  stage.style.opacity = '0';

  const fly = document.createElement('img');
  fly.className = 'lb-hero-fly';
  fly.src = it.thumb_url;
  fly.style.left = dst.left + 'px';
  fly.style.top = dst.top + 'px';
  fly.style.width = dst.width + 'px';
  fly.style.height = dst.height + 'px';
  fly.style.transform = startPose.transform;
  fly.style.clipPath = startPose.clipPath;
  document.body.appendChild(fly);

  requestAnimationFrame(() => {
    void fly.offsetWidth;
    lb.classList.remove('lb-no-bg-trans');
    lb.style.setProperty('--lb-bg-op', '1');
    fly.style.transition = 'transform 320ms cubic-bezier(0.19, 1, 0.22, 1), clip-path 310ms cubic-bezier(0.19, 1, 0.22, 1)';
    fly.style.transform = 'translate3d(0, 0, 0) scale(1)';
    fly.style.clipPath = 'inset(0px 0px 0px 0px round 0px)';
    setTimeout(() => {
      stage.style.opacity = '1';
      fly.style.transition = 'opacity 90ms ease';
      fly.style.opacity = '0';
      setTimeout(() => fly.remove(), 100);
    }, 310);
  });
}

let lbSavedWinScrollY = 0;
let lbSavedStageScrollTop = 0;
let lbOpenedIdx = -1;

function openLightbox(idx){
  const wasClosed = lbIdx < 0;
  if(wasClosed){
    lbOpenedIdx = idx;
    lbSavedWinScrollY = window.scrollY || document.documentElement.scrollTop || 0;
    const ms = document.getElementById('mainStage');
    lbSavedStageScrollTop = ms ? ms.scrollTop : 0;
  }
  lbIdx = idx;
  lbZoom = 1; lbPanX = 0; lbPanY = 0; lbRotate = 0; lbOriginalMode = false;
  const origBtn = document.getElementById('lbBtnOrig');
  if(origBtn) origBtn.classList.remove('active');
  lbSheetOpen = false;
  stopSlideshow();
  document.getElementById('lbSheet').classList.remove('open');
  const lb = document.getElementById('lightbox');
  lb.classList.remove('hud-hidden');
  lb.classList.add('show');
  syncStatusBarColor();
  if(wasClosed) pushOverlayHistory('lightbox');
  renderLightboxCarousel();
  if(wasClosed && lastItems[idx]) _runHeroOpen(idx, lastItems[idx]);
  resetHudAutoHide();
}

function closeLightbox(fromPopstate=false){
  if(lbIdx < 0) return;
  clearTimeout(lbHdTimer);
  lbHdToken++;
  lbWarmImg = null;

  const closingIdx = lbIdx;
  const closingItem = lastItems[closingIdx];
  const hdEl = document.getElementById('lbImgHd');
  const baseEl = document.getElementById('lbImg');
  const activeImg = (hdEl && hdEl.classList.contains('loaded') && hdEl.naturalWidth > 0) ? hdEl : baseEl;
  const fromRect = activeImg ? activeImg.getBoundingClientRect() : null;

  stopSlideshow();
  _unloadActiveVideo();
  clearTimeout(lbHudTimer);
  _exitLandscapeMode();
  const lb = document.getElementById('lightbox');
  const stage = document.getElementById('lbStage');

  lbIdx = -1;
  if(!fromPopstate && history.state && history.state.mhOverlay === 'lightbox'){
    _ignoreNextPop = true;
    history.back();
  }

  /* If closed on the same photo we opened, preserve exact pixel scroll;
     if user swiped to another photo, scroll directly to that photo's thumbnail before measuring dstRect! */
  let thumbEl = _getCardThumbEl(closingIdx);
  if(closingIdx === lbOpenedIdx){
    if(window.innerWidth < 960){
      window.scrollTo(0, lbSavedWinScrollY);
    } else {
      const ms = document.getElementById('mainStage');
      if(ms) ms.scrollTop = lbSavedStageScrollTop;
    }
  } else if(thumbEl){
    const r0 = thumbEl.getBoundingClientRect();
    if(r0.bottom < 80 || r0.top > window.innerHeight - 32){
      thumbEl.scrollIntoView({block:'center', behavior:'instant'});
    }
  }

  const finishClose = () => {
    lb.classList.remove('show');
    lb.style.setProperty('--lb-bg-op', '1');
    stage.style.opacity = '1';
    document.getElementById('lbSlidePrev').innerHTML = '';
    document.getElementById('lbSlideCurr').innerHTML = '';
    document.getElementById('lbSlideNext').innerHTML = '';
    syncStatusBarColor();
  };

  if(!fromRect || fromRect.width < 10 || !thumbEl || !closingItem || !closingItem.thumb_url || window.matchMedia('(prefers-reduced-motion: reduce)').matches){
    finishClose();
    return;
  }

  /* Wait 1 animation frame after scrollIntoView so content-visibility:auto lays out the exact final dstRect */
  requestAnimationFrame(() => {
    const dstRect = thumbEl.getBoundingClientRect();
    if(!dstRect || dstRect.width < 10 || dstRect.height < 10){
      finishClose();
      return;
    }

    const natW = (activeImg && activeImg.naturalWidth) || fromRect.width;
    const natH = (activeImg && activeImg.naturalHeight) || fromRect.height;
    const trueRatio = natW / Math.max(natH, 1);
    let fitW = fromRect.width, fitH = fromRect.height;
    if(fitW / Math.max(fitH, 1) > trueRatio){
      fitW = fitH * trueRatio;
    } else {
      fitH = fitW / trueRatio;
    }
    const exactFrom = {
      left: fromRect.left + (fromRect.width - fitW) / 2,
      top: fromRect.top + (fromRect.height - fitH) / 2,
      width: fitW,
      height: fitH
    };
    const endPose = _calcUniformCoverTransform(exactFrom, dstRect, 12);

    const fly = document.createElement('img');
    fly.className = 'lb-hero-fly';
    fly.src = (activeImg && activeImg.src) ? activeImg.src : closingItem.thumb_url;
    fly.style.left = exactFrom.left + 'px';
    fly.style.top = exactFrom.top + 'px';
    fly.style.width = exactFrom.width + 'px';
    fly.style.height = exactFrom.height + 'px';
    fly.style.transform = 'translate3d(0, 0, 0) scale(1)';
    fly.style.clipPath = 'inset(0px 0px 0px 0px round 0px)';
    document.body.appendChild(fly);

    stage.style.opacity = '0';
    lb.classList.add('hud-hidden');
    lb.classList.remove('lb-no-bg-trans');
    lb.style.setProperty('--lb-bg-op', '0');

    requestAnimationFrame(() => {
      void fly.offsetWidth;
      fly.style.transition = 'transform 295ms cubic-bezier(0.19, 1, 0.22, 1), clip-path 285ms cubic-bezier(0.19, 1, 0.22, 1)';
      fly.style.transform = endPose.transform;
      fly.style.clipPath = endPose.clipPath;
      setTimeout(() => {
        finishClose();
        fly.style.transition = 'opacity 85ms ease';
        fly.style.opacity = '0';
        setTimeout(() => fly.remove(), 95);
      }, 285);
    });
  });
}

function toggleLbSheet(){
  lbSheetOpen = !lbSheetOpen;
  document.getElementById('lbSheet').classList.toggle('open', lbSheetOpen);
  if(lbSheetOpen){
    clearTimeout(lbHudTimer);
    document.getElementById('lightbox').classList.remove('hud-hidden');
  } else {
    resetHudAutoHide();
  }
}

function preloadAdjacent(idx){
  [idx - 2, idx - 1, idx + 1, idx + 2].forEach(i => {
    if(i >= 0 && i < lastItems.length && lastItems[i].primary_kind === 'photo'){
      const img = new Image();
      img.src = lastItems[i].preview_url;
    }
  });
}

function _resetSlideStyles(){
  const prev = document.getElementById('lbSlidePrev');
  const curr = document.getElementById('lbSlideCurr');
  const next = document.getElementById('lbSlideNext');
  [prev, curr, next].forEach(el => {
    if(!el) return;
    el.style.transition = 'none';
    el.classList.remove('is-dragging');
  });
  if(prev){
    prev.style.zIndex = '1';
    prev.style.transform = 'translate3d(-10%, 26px, 0) scale(.82) rotate(-2deg)';
    prev.style.opacity = '0';
    prev.style.setProperty('--card-r', '22px');
    prev.style.setProperty('--card-sh', '0.55');
  }
  if(curr){
    curr.style.zIndex = '3';
    curr.style.transform = 'translate3d(0, 0, 0) scale(1) rotate(0deg)';
    curr.style.opacity = '1';
    curr.style.setProperty('--card-r', '0px');
    curr.style.setProperty('--card-sh', '0');
  }
  if(next){
    next.style.zIndex = '1';
    next.style.transform = 'translate3d(10%, 26px, 0) scale(.82) rotate(2deg)';
    next.style.opacity = '0';
    next.style.setProperty('--card-r', '22px');
    next.style.setProperty('--card-sh', '0.55');
  }
}

function renderLightboxCarousel(animClass=''){
  _unloadActiveVideo();
  const it = lastItems[lbIdx];
  if(!it) return;
  lbZoom = 1; lbPanX = 0; lbPanY = 0;
  lbRotate = 0;

  document.getElementById('lbTitle').textContent = it.filename;
  document.getElementById('lbSub').textContent = `${lbIdx + 1} / ${currentTotal.toLocaleString()} · ${it.capture_time} · ${it.size_mb} MB`;
  document.getElementById('lbOrigLink').href = it.file_url;

  _resetSlideStyles();

  document.getElementById('lbSlidePrev').innerHTML = renderSlideHtml(lbIdx - 1, false);
  const currEl = document.getElementById('lbSlideCurr');
  currEl.innerHTML = renderSlideHtml(lbIdx, true);
  document.getElementById('lbSlideNext').innerHTML = renderSlideHtml(lbIdx + 1, false);

  currEl.classList.remove('lb-anim-fade', 'lb-anim-kenburns', 'lb-anim-flip');
  if(animClass){
    void currEl.offsetWidth;
    currEl.style.setProperty('--ss-dur', ssIntervalSec + 's');
    currEl.classList.add(animClass);
  }

  applyLbTransform(false);
  _refitAllSlideFrames();
  renderLbRateStrip(it);
  renderLbSheet(it);
  scheduleProgressiveHdLoad(lbIdx, false);

  if(lbIdx >= lastItems.length - 5 && lastItems.length < currentTotal){
    loadMore();
  }
}

function renderLbRateStrip(it){
  const el = document.getElementById('lbRateStrip');
  if(!el || !it) return;
  const zeroBtn = `<button class="lb-rate-btn zero" onclick="event.stopPropagation();setRating(${it.id},0)" title="清除评分 (0星)">0★</button>`;
  const stars = [1,2,3,4,5].map(n =>
    `<button class="lb-rate-btn ${n <= it.rating ? 'lit' : ''}" onclick="event.stopPropagation();setRating(${it.id},${n})" title="${n}星">★</button>`
  ).join('');
  el.innerHTML = zeroBtn + stars;
}

function renderLbSheet(it){
  const starHtml = `<span onclick="setRating(${it.id},0)" style="font-size:13px;color:var(--text-sub);margin-right:4px;align-self:center;">0★</span>` +
    [1,2,3,4,5].map(n => `<span onclick="setRating(${it.id},${n})" style="color:${n<=it.rating?'var(--gold)':'var(--text-faint)'}">★</span>`).join('');
  const tagPills = it.tags.map(t => `<span class="pill" onclick="removeSingleTag(${it.id},'${t.replace(/'/g,"\\'")}')">${t} ×</span>`).join('');
  document.getElementById('lbSheet').innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
      <div style="font-weight:600;font-size:15px;word-break:break-all;">${it.filename}</div>
      <button class="btn" style="padding:4px 10px;" onclick="toggleLbSheet()">✕</button>
    </div>
    <div style="font-size:12px;color:var(--text-sub);word-break:break-all;margin-bottom:6px;">${it.path}</div>
    <div style="font-size:12px;color:var(--text-sub);margin-bottom:8px;">时间: ${it.capture_time} ${it.time_calibrated ? '(已按目录校准)' : ''} · ${it.size_mb} MB</div>
    <div class="lb-stars">${starHtml}</div>
    <div class="pills" style="margin:10px 0;">${tagPills || '<span style="font-size:12px;color:var(--text-faint);">暂无标签</span>'}</div>
    <div style="display:flex;gap:8px;margin-top:10px;">
      <input id="singleTagIn" class="search-input" placeholder="新增标签如 Stage/成片 或 Subject/人物/A" />
      <button class="btn primary" onclick="addSingleTag(${it.id})">写入 XMP</button>
    </div>
    <div style="display:flex;gap:8px;margin-top:12px;">
      <a class="btn" style="text-decoration:none;justify-content:center;flex:1;" href="${it.file_url}" target="_blank">打开 / 下载原文件</a>
    </div>
  `;
}

function stepLightbox(delta, useSsAnim=false, durMs=275){
  if(lbIdx < 0 || lbTransitioning) return;
  let next = lbIdx + delta;
  if(next < 0){
    if(useSsAnim && ssLoop) next = lastItems.length - 1; else return;
  } else if(next >= lastItems.length){
    if(useSsAnim && ssLoop) next = 0;
    else { if(useSsAnim) stopSlideshow(); return; }
  }

  if(useSsAnim && ssAnim !== 'slide'){
    lbIdx = next;
    const cls = ssAnim === 'fade' ? 'lb-anim-fade' : (ssAnim === 'kenburns' ? 'lb-anim-kenburns' : 'lb-anim-flip');
    renderLightboxCarousel(cls);
    return;
  }

  lbTransitioning = true;
  const prevEl = document.getElementById('lbSlidePrev');
  const currEl = document.getElementById('lbSlideCurr');
  const nextEl = document.getElementById('lbSlideNext');
  const stageEl = document.getElementById('lbStage');
  const vw = (stageEl && stageEl.clientWidth) || window.innerWidth || 390;
  /* Nonlinear exponential ease-out + subtle perceptual opacity fade */
  const ease = `transform ${durMs}ms cubic-bezier(0.19, 1, 0.22, 1), opacity ${Math.round(durMs * 0.92)}ms cubic-bezier(0.32, 0.72, 0, 1)`;

  const incoming = delta > 0 ? nextEl : prevEl;
  const hidden = delta > 0 ? prevEl : nextEl;
  hidden.style.transition = 'none';
  hidden.style.opacity = '0';

  [currEl, incoming].forEach(el => el.classList.remove('is-dragging'));

  currEl.style.zIndex = '3';
  currEl.style.transition = ease;
  currEl.style.setProperty('--card-r', '22px');
  currEl.style.setProperty('--card-sh', '0.62');
  currEl.style.transform = `translate3d(${delta > 0 ? -(vw * 0.96) : (vw * 0.96)}px, 42px, 0) scale(.80) rotate(${delta > 0 ? -6.5 : 6.5}deg)`;
  currEl.style.opacity = '0';

  incoming.style.zIndex = '2';
  incoming.style.transition = ease;
  incoming.style.setProperty('--card-r', '0px');
  incoming.style.setProperty('--card-sh', '0');
  incoming.style.transform = 'translate3d(0, 0, 0) scale(1) rotate(0deg)';
  incoming.style.opacity = '1';

  setTimeout(()=>{
    lbIdx = next;
    renderLightboxCarousel();
    lbTransitioning = false;
  }, durMs + 12);
}

/* Manual 90deg Rotation (image-only) */
function rotateLightboxManual(){
  lbRotate = (lbRotate + 90) % 360;
  lbZoom = 1; lbPanX = 0; lbPanY = 0;
  applyLbTransform(true);
  showLbToast(`图片已旋转 ${lbRotate}°`);
  resetHudAutoHide();
}

/* Full UI + Gesture Landscape / Portrait Mode (Native orientation lock first, CSS full-UI fallback) */
let lbCssLandscape = false;

function _exitLandscapeMode(){
  lbLandscapeMode = false;
  lbCssLandscape = false;
  const lb = document.getElementById('lightbox');
  if(lb) lb.classList.remove('lb-landscape-css');
  const btn = document.getElementById('lbBtnGyro');
  if(btn) btn.classList.remove('active');
  try {
    if(screen.orientation && screen.orientation.unlock) screen.orientation.unlock();
  } catch(e){}
}

async function toggleGyroRotate(){
  const lb = document.getElementById('lightbox');
  const btn = document.getElementById('lbBtnGyro');
  if(!lbLandscapeMode){
    lbLandscapeMode = true;
    lbRotate = 0; lbZoom = 1; lbPanX = 0; lbPanY = 0;
    if(btn) btn.classList.add('active');

    let nativeLocked = false;
    try {
      if(screen.orientation && screen.orientation.lock){
        await screen.orientation.lock('landscape');
        nativeLocked = true;
      }
    } catch(e){
      nativeLocked = false;
    }

    lbCssLandscape = !nativeLocked;
    if(lb) lb.classList.toggle('lb-landscape-css', lbCssLandscape);
    applyLbTransform(false);
    setTimeout(_refitAllSlideFrames, 40);
    showLbToast('已切换为横屏浏览模式（左右滑动切图）');
  } else {
    _exitLandscapeMode();
    lbRotate = 0; lbZoom = 1; lbPanX = 0; lbPanY = 0;
    applyLbTransform(false);
    setTimeout(_refitAllSlideFrames, 40);
    showLbToast('已切换为竖屏浏览模式');
  }
  resetHudAutoHide();
}

/* Slideshow Engine & GUI Settings */
function saveSsPrefs(){
  localStorage.setItem('mh_ss_sec', String(ssIntervalSec));
  localStorage.setItem('mh_ss_anim', ssAnim);
  localStorage.setItem('mh_ss_loop', ssLoop ? '1' : '0');
}
function syncSsModalUI(){
  document.getElementById('ssIntervalRange').value = String(ssIntervalSec);
  document.getElementById('ssIntervalLabel').textContent = ssIntervalSec + ' 秒';
  document.getElementById('ssLoopChk').checked = ssLoop;
  ['slide','fade','kenburns','flip'].forEach(a => {
    const el = document.getElementById('ssAnim-' + a);
    if(el) el.classList.toggle('active', ssAnim === a);
  });
}
function openSsModal(){
  clearTimeout(lbHudTimer);
  syncSsModalUI();
  document.getElementById('ssModal').classList.add('show');
}
function closeSsModal(){
  document.getElementById('ssModal').classList.remove('show');
  if(lbIdx >= 0) resetHudAutoHide();
}
function onSsRangeInput(val){ ssIntervalSec = Number(val); saveSsPrefs(); syncSsModalUI(); }
function setSsInterval(sec){ ssIntervalSec = sec; saveSsPrefs(); syncSsModalUI(); }
function setSsAnim(anim){ ssAnim = anim; saveSsPrefs(); syncSsModalUI(); }

function animateSsProgressBar(){
  const bar = document.getElementById('lbSsBar');
  const wrap = document.getElementById('lbSsProgress');
  wrap.classList.add('show');
  bar.style.transition = 'none';
  bar.style.width = '0%';
  void bar.offsetWidth;
  bar.style.transition = `width ${ssIntervalSec}s linear`;
  bar.style.width = '100%';
}

function restartSlideshowTimer(){
  clearInterval(ssTimer);
  animateSsProgressBar();
  ssTimer = setInterval(()=>{
    if(lbIdx < 0){ stopSlideshow(); return; }
    stepLightbox(1, true);
    if(ssRunning) animateSsProgressBar();
  }, ssIntervalSec * 1000);
}

function startSlideshow(){
  if(lbIdx < 0) return;
  ssRunning = true;
  const btn = document.getElementById('lbBtnPlay');
  btn.classList.add('active');
  btn.innerHTML = '<svg class="ico"><use href="#ic-pause"/></svg>';
  showLbToast(`幻灯片播放中 · 每 ${ssIntervalSec} 秒`);
  document.getElementById('lightbox').classList.add('hud-hidden');
  restartSlideshowTimer();
}

function stopSlideshow(){
  ssRunning = false;
  clearInterval(ssTimer);
  ssTimer = null;
  const btn = document.getElementById('lbBtnPlay');
  if(btn){
    btn.classList.remove('active');
    btn.innerHTML = '<svg class="ico"><use href="#ic-play"/></svg>';
  }
  const wrap = document.getElementById('lbSsProgress');
  if(wrap) wrap.classList.remove('show');
}

function toggleSlideshow(){
  if(ssRunning){
    stopSlideshow();
    showLbToast('已暂停幻灯片');
    resetHudAutoHide();
  } else {
    startSlideshow();
  }
}

/* 120Hz rAF-Locked Pinch-to-Zoom + Nonlinear Card-Depth Cross-Fade Swipe + Instant-Velocity Spring */
(function initLightboxGestures(){
  const stage = document.getElementById('lbStage');
  const prevEl = document.getElementById('lbSlidePrev');
  const currEl = document.getElementById('lbSlideCurr');
  const nextEl = document.getElementById('lbSlideNext');
  let startX = 0, startY = 0, dx = 0, dy = 0;
  let lastMoveX = 0, lastMoveY = 0, lastMoveT = 0, instVel = 0, instVelY = 0;
  let dragging = false, pinching = false, dragAxis = '', rafId = 0;
  let videoSeeking = false, seekBaseTime = 0, seekTargetTime = 0;
  let pinchStartDist = 0, pinchStartZoom = 1, panStartX = 0, panStartY = 0;

  function touchDist(t1, t2){
    return Math.hypot(t2.clientX - t1.clientX, t2.clientY - t1.clientY);
  }

  function paintSwipeFrame(){
    rafId = 0;
    if(!dragging || lbTransitioning) return;
    if(lbZoom > 1.03){
      applyLbTransform(false);
      return;
    }
    const vw = stage.clientWidth || window.innerWidth || 390;
    const vh = stage.clientHeight || window.innerHeight || 780;
    const lb = document.getElementById('lightbox');

    /* Pull-Down-to-Dismiss interactive shrink + backdrop fade */
    if(dragAxis === 'y' && dy > 0){
      const py = Math.min(1, dy / (vh * 0.45));
      const ey = 1 - Math.pow(1 - py, 2.4);
      const sc = 1 - 0.28 * ey;
      const bgOp = Math.max(0.12, 1 - 0.86 * ey);
      lb.classList.add('lb-no-bg-trans', 'hud-hidden');
      lb.style.setProperty('--lb-bg-op', bgOp.toFixed(3));
      currEl.classList.add('is-dragging');
      currEl.style.setProperty('--card-r', (24 * Math.min(1, py * 2.5)).toFixed(1) + 'px');
      currEl.style.setProperty('--card-sh', (0.65 * ey).toFixed(2));
      currEl.style.transform = `translate3d(${(dx * 0.45).toFixed(1)}px, ${dy.toFixed(1)}px, 0) scale(${sc.toFixed(4)})`;
      currEl.style.opacity = '1';
      return;
    }

    let effDx = dx;
    const atEdge = (lbIdx === 0 && dx > 0) || (lbIdx === lastItems.length - 1 && dx < 0);
    if(atEdge){
      effDx = dx / (1 + Math.abs(dx) / (vw * 0.42));
    }
    const p = Math.min(1, Math.abs(effDx) / vw);
    const e = 1 - Math.pow(1 - p, 2.8); /* nonlinear cubic ease-out */
    const s = p * p * (3 - 2 * p);     /* smoothstep S-curve for silky cross-fade */
    const rProg = 1 - Math.pow(1 - Math.min(1, p * 2.6), 2.2);

    /* Top card sinks gently & scales down nonlinearly inside viewport */
    const dir = effDx < 0 ? -1 : 1;
    const tilt = dir * Math.min(6.5, e * 7.0);
    const sinkY = 36 * e;
    const topScale = 1 - 0.16 * e;
    const topOp = Math.max(0.06, 1 - s * 0.94);
    currEl.classList.add('is-dragging');
    currEl.style.zIndex = '3';
    currEl.style.setProperty('--card-r', (22 * rProg).toFixed(1) + 'px');
    currEl.style.setProperty('--card-sh', (0.62 * rProg).toFixed(2));
    currEl.style.transform = `translate3d(${effDx}px, ${sinkY.toFixed(1)}px, 0) scale(${topScale.toFixed(4)}) rotate(${tilt.toFixed(2)}deg)`;
    currEl.style.opacity = topOp.toFixed(3);

    /* Underlying stacked card rises nonlinearly from sunk depth & fades in via smoothstep */
    if(!atEdge && effDx < 0){
      prevEl.style.opacity = '0';
      nextEl.classList.add('is-dragging');
      nextEl.style.zIndex = '2';
      const inScale = 0.82 + 0.18 * e;
      const inX = (1 - e) * 10;
      const inY = (1 - e) * 28;
      const inRot = (1 - e) * 2.0;
      const inOp = Math.min(1, Math.pow(s, 0.55) * 1.05);
      const inR = 22 * (1 - e);
      nextEl.style.setProperty('--card-r', inR.toFixed(1) + 'px');
      nextEl.style.setProperty('--card-sh', (0.55 * (1 - e)).toFixed(2));
      nextEl.style.transform = `translate3d(${inX.toFixed(2)}%, ${inY.toFixed(1)}px, 0) scale(${inScale.toFixed(4)}) rotate(${inRot.toFixed(2)}deg)`;
      nextEl.style.opacity = inOp.toFixed(3);
    } else if(!atEdge && effDx > 0){
      nextEl.style.opacity = '0';
      prevEl.classList.add('is-dragging');
      prevEl.style.zIndex = '2';
      const inScale = 0.82 + 0.18 * e;
      const inX = -(1 - e) * 10;
      const inY = (1 - e) * 28;
      const inRot = -(1 - e) * 2.0;
      const inOp = Math.min(1, Math.pow(s, 0.55) * 1.05);
      const inR = 22 * (1 - e);
      prevEl.style.setProperty('--card-r', inR.toFixed(1) + 'px');
      prevEl.style.setProperty('--card-sh', (0.55 * (1 - e)).toFixed(2));
      prevEl.style.transform = `translate3d(${inX.toFixed(2)}%, ${inY.toFixed(1)}px, 0) scale(${inScale.toFixed(4)}) rotate(${inRot.toFixed(2)}deg)`;
      prevEl.style.opacity = inOp.toFixed(3);
    }
  }

  stage.addEventListener('touchstart', e => {
    if(e.target.closest && e.target.closest('.lb-play-fab')) return;
    if(lbVideoActive && e.touches.length === 1){
      /* Horizontal swipe on active video controls timeline scrubbing instead of switching slides */
      const v = document.getElementById('lbVideo');
      if(v && isFinite(v.duration) && v.duration > 0){
        const rect = v.getBoundingClientRect();
        /* Let bottom native video controls handle taps on the bottom 48px */
        if(e.touches[0].clientY > rect.bottom - 48) return;
        videoSeeking = true; dragging = false;
        startX = e.touches[0].clientX; startY = e.touches[0].clientY;
        dx = 0; dy = 0;
        seekBaseTime = v.currentTime || 0;
        seekTargetTime = seekBaseTime;
      }
      return;
    }
    if(e.touches.length === 2){
      pinching = true; dragging = false; dragAxis = '';
      pinchStartDist = touchDist(e.touches[0], e.touches[1]);
      pinchStartZoom = lbZoom;
      return;
    }
    if(e.touches.length === 1 && !lbTransitioning){
      pinching = false; dragAxis = '';
      startX = e.touches[0].clientX;
      startY = e.touches[0].clientY;
      lastMoveX = lbCssLandscape ? startY : startX;
      lastMoveY = lbCssLandscape ? -startX : startY;
      lastMoveT = performance.now();
      instVel = 0; instVelY = 0;
      panStartX = lbPanX; panStartY = lbPanY;
      dx = 0; dy = 0; dragging = true;
      prevEl.style.transition = 'none';
      currEl.style.transition = 'none';
      nextEl.style.transition = 'none';
    }
  }, {passive:true});

  stage.addEventListener('touchmove', e => {
    if(videoSeeking && e.touches.length === 1){
      const v = document.getElementById('lbVideo');
      if(!v || !isFinite(v.duration)) return;
      const rawDx = e.touches[0].clientX - startX;
      const rawDy = e.touches[0].clientY - startY;
      dx = lbCssLandscape ? rawDy : rawDx;
      dy = lbCssLandscape ? -rawDx : rawDy;
      if(Math.abs(dx) > 10 && Math.abs(dx) > Math.abs(dy)){
        const vw = stage.clientWidth || window.innerWidth || 390;
        const span = Math.min(v.duration, 120);
        const deltaSec = (dx / vw) * span;
        seekTargetTime = Math.max(0, Math.min(v.duration, seekBaseTime + deltaSec));
        const hud = document.getElementById('lbSeekHud');
        const sign = deltaSec >= 0 ? `+${Math.round(deltaSec)}s` : `${Math.round(deltaSec)}s`;
        hud.textContent = `${deltaSec >= 0 ? '⏩' : '⏪'} ${sign} · ${_fmtSec(seekTargetTime)} / ${_fmtSec(v.duration)}`;
        hud.classList.add('show');
      }
      return;
    }
    if(pinching && e.touches.length === 2){
      const d = touchDist(e.touches[0], e.touches[1]);
      if(pinchStartDist > 0){
        lbZoom = Math.min(5, Math.max(0.85, pinchStartZoom * (d / pinchStartDist)));
        if(lbZoom <= 1.02){ lbPanX = 0; lbPanY = 0; }
        if(!rafId) rafId = requestAnimationFrame(()=>{ rafId = 0; applyLbTransform(false); });
      }
      return;
    }
    if(!dragging || e.touches.length !== 1) return;
    const cx = e.touches[0].clientX;
    const cy = e.touches[0].clientY;
    const rawDx = cx - startX;
    const rawDy = cy - startY;
    /* Remap touch axes into Lightbox local coordinates when CSS landscape fallback is active */
    dx = lbCssLandscape ? rawDy : rawDx;
    dy = lbCssLandscape ? -rawDx : rawDy;

    const axisX = lbCssLandscape ? cy : cx;
    const axisY = lbCssLandscape ? -cx : cy;
    const now = performance.now();
    const dt = now - lastMoveT;
    if(dt > 4){
      instVel = 0.65 * ((axisX - lastMoveX) / dt) + 0.35 * instVel;
      instVelY = 0.65 * ((axisY - lastMoveY) / dt) + 0.35 * instVelY;
      lastMoveX = axisX; lastMoveY = axisY; lastMoveT = now;
    }

    if(lbZoom > 1.03){
      const maxPanX = ((stage.clientWidth || window.innerWidth) * (lbZoom - 1)) * 0.65;
      const maxPanY = ((stage.clientHeight || window.innerHeight) * (lbZoom - 1)) * 0.65;
      lbPanX = Math.max(-maxPanX, Math.min(maxPanX, panStartX + dx));
      lbPanY = Math.max(-maxPanY, Math.min(maxPanY, panStartY + dy));
      if(!rafId) rafId = requestAnimationFrame(paintSwipeFrame);
      return;
    }

    if(!dragAxis && (Math.abs(dx) > 8 || Math.abs(dy) > 8)){
      dragAxis = Math.abs(dx) >= Math.abs(dy) ? 'x' : 'y';
    }
    if((dragAxis === 'x' || (dragAxis === 'y' && dy > 0)) && !lbTransitioning){
      if(!rafId) rafId = requestAnimationFrame(paintSwipeFrame);
    }
  }, {passive:true});

  stage.addEventListener('touchend', e => {
    lbLastTouchEnd = Date.now();
    if(videoSeeking){
      videoSeeking = false;
      const hud = document.getElementById('lbSeekHud');
      if(hud) hud.classList.remove('show');
      const v = document.getElementById('lbVideo');
      if(v && Math.abs(dx) > 10 && Math.abs(dx) > Math.abs(dy)){
        v.currentTime = seekTargetTime;
      }
      return;
    }
    if(rafId){ cancelAnimationFrame(rafId); rafId = 0; }
    if(pinching){
      if(e.touches.length < 2){
        pinching = false;
        if(lbZoom < 1.08){
          lbZoom = 1; lbPanX = 0; lbPanY = 0;
          applyLbTransform(true);
        }
      }
      return;
    }
    if(!dragging) return;
    dragging = false;

    if(lbZoom > 1.03){
      if(Math.abs(dx) < 8 && Math.abs(dy) < 8){
        const now = Date.now();
        if(now - lbLastTap < 280){
          lbZoom = 1; lbPanX = 0; lbPanY = 0;
          applyLbTransform(true);
          lbLastTap = 0;
        } else {
          lbLastTap = now;
        }
      }
      return;
    }

    /* Pull-down release: dismiss with Hero fly-back or spring back to fullscreen */
    if(dragAxis === 'y' && dy > 0){
      const lb = document.getElementById('lightbox');
      if(dy > 95 || instVelY > 0.45){
        closeLightbox();
        return;
      }
      lb.classList.remove('lb-no-bg-trans');
      lb.style.setProperty('--lb-bg-op', '1');
      currEl.classList.remove('is-dragging');
      currEl.style.transition = 'transform 300ms cubic-bezier(0.19, 1, 0.22, 1)';
      currEl.style.setProperty('--card-r', '0px');
      currEl.style.setProperty('--card-sh', '0');
      currEl.style.transform = 'translate3d(0,0,0) scale(1)';
      resetHudAutoHide();
      return;
    }

    const vw = stage.clientWidth || window.innerWidth || 390;
    const fastFlick = Math.abs(instVel) > 0.30 && Math.abs(dx) > 16;
    const farEnough = Math.abs(dx) > vw * 0.21;

    if(dragAxis === 'x' && (farEnough || fastFlick)){
      const dur = Math.round(Math.max(210, Math.min(330, 315 - Math.abs(instVel) * 95)));
      if(ssRunning) restartSlideshowTimer();
      if(dx < 0 && lbIdx < lastItems.length - 1){ stepLightbox(1, false, dur); return; }
      if(dx > 0 && lbIdx > 0){ stepLightbox(-1, false, dur); return; }
    }

    /* Smooth spring-back when swipe cancelled (corners smoothly morph back to 0px) */
    const springBack = 'transform 290ms cubic-bezier(0.16, 1, 0.3, 1), opacity 260ms ease';
    [prevEl, currEl, nextEl].forEach(el => el.classList.remove('is-dragging'));
    currEl.style.transition = springBack;
    currEl.style.setProperty('--card-r', '0px');
    currEl.style.setProperty('--card-sh', '0');
    currEl.style.transform = 'translate3d(0,0,0) scale(1) rotate(0deg)';
    currEl.style.opacity = '1';
    prevEl.style.transition = springBack;
    prevEl.style.setProperty('--card-r', '22px');
    prevEl.style.setProperty('--card-sh', '0.55');
    prevEl.style.transform = 'translate3d(-10%, 26px, 0) scale(.82) rotate(-2deg)';
    prevEl.style.opacity = '0';
    nextEl.style.transition = springBack;
    nextEl.style.setProperty('--card-r', '22px');
    nextEl.style.setProperty('--card-sh', '0.55');
    nextEl.style.transform = 'translate3d(10%, 26px, 0) scale(.82) rotate(2deg)';
    nextEl.style.opacity = '0';

    if(Math.abs(dx) < 10 && Math.abs(dy) < 10){
      const now = Date.now();
      if(now - lbLastTap < 280){
        lbZoom = 2.5; lbPanX = 0; lbPanY = 0;
        applyLbTransform(true);
        lbLastTap = 0;
      } else {
        lbLastTap = now;
        setTimeout(()=>{
          if(lbLastTap === now && lbIdx >= 0){
            const lb = document.getElementById('lightbox');
            if(lb.classList.contains('hud-hidden')){
              resetHudAutoHide();
            } else {
              clearTimeout(lbHudTimer);
              lb.classList.add('hud-hidden');
            }
          }
        }, 285);
      }
    }
  }, {passive:true});

  /* Desktop click on empty stage toggles HUD (ignore synthetic mobile click after touchend!) */
  stage.addEventListener('click', e => {
    if(Date.now() - lbLastTouchEnd < 650) return;
    if(e.target === stage || e.target.classList.contains('lb-slide') || e.target.classList.contains('lb-rot-wrap')){
      const lb = document.getElementById('lightbox');
      if(lb.classList.contains('hud-hidden')) resetHudAutoHide();
      else { clearTimeout(lbHudTimer); lb.classList.add('hud-hidden'); }
    }
  });

  /* Any interaction with Lightbox top/bottom bars refreshes the 3.8s auto-hide timer */
  ['.lb-topbar', '.lb-bottombar'].forEach(sel => {
    const bar = document.querySelector(sel);
    if(bar) bar.addEventListener('pointerdown', ()=>{ if(lbIdx >= 0) resetHudAutoHide(); }, {passive:true});
  });
})();

/* Keyboard navigation for Lightbox */
document.addEventListener('keydown', e => {
  if(lbIdx < 0) return;
  if(document.activeElement && document.activeElement.tagName === 'INPUT') return;
  if(e.key === 'ArrowRight') stepLightbox(1);
  else if(e.key === 'ArrowLeft') stepLightbox(-1);
  else if(e.key === 'Escape') closeLightbox();
  else if(e.key === ' ') { e.preventDefault(); toggleSlideshow(); }
  else if(e.key.toLowerCase() === 'r') rotateLightboxManual();
  else if(e.key.toLowerCase() === 'i') toggleLbSheet();
  else if(['0','1','2','3','4','5'].includes(e.key)) setRating(lastItems[lbIdx].id, Number(e.key));
});

/* ================= COMPARE VIEW ENGINE (SYNCED ZOOM/PAN + ORIGINAL MODE + PER-PANE RATING) ================= */
let cmpItems = [null, null];
let cmpSync = true;
let cmpOriginalMode = false;
let cmpState = [{z:1, x:0, y:0}, {z:1, x:0, y:0}];

function openCompareFromSelection(){
  const ids = [...selectedIds];
  if(ids.length < 2){
    alert('请先在批量模式下勾选 2 张图片再点击「对比」！');
    return;
  }
  const picked = ids.map(id => lastItems.find(x => x.id === id)).filter(Boolean);
  if(picked.length < 2){
    alert('请确保选中的 2 张图片在当前已载入列表中');
    return;
  }
  cmpItems = [picked[0], picked[1]];
  cmpOriginalMode = false;
  cmpSync = true;
  cmpState = [{z:1, x:0, y:0}, {z:1, x:0, y:0}];
  document.getElementById('compareView').classList.add('show');
  syncStatusBarColor();
  pushOverlayHistory('compare');
  renderCompareView();
}

function closeCompareView(fromPopstate=false){
  const el = document.getElementById('compareView');
  if(!el.classList.contains('show')) return;
  el.classList.remove('show');
  syncStatusBarColor();
  if(!fromPopstate && history.state && history.state.mhOverlay === 'compare'){
    _ignoreNextPop = true;
    history.back();
  }
}

function toggleCmpSync(){
  cmpSync = !cmpSync;
  const btn = document.getElementById('cmpBtnSync');
  btn.classList.toggle('active', cmpSync);
  btn.textContent = cmpSync ? '🔗 同步缩放' : '🔓 独立缩放';
  if(cmpSync){
    cmpState[1] = {...cmpState[0]};
    applyCmpTransforms(true);
  }
}

function toggleCmpOriginal(){
  cmpOriginalMode = !cmpOriginalMode;
  const btn = document.getElementById('cmpBtnOrig');
  btn.classList.toggle('active', cmpOriginalMode);
  btn.innerHTML = cmpOriginalMode
    ? '<svg class="ico ico-sm"><use href="#ic-orig"/></svg><span>原图 1:1 (已开)</span>'
    : '<svg class="ico ico-sm"><use href="#ic-orig"/></svg><span>原图模式</span>';
  renderCompareImages();
}

function swapCmpItems(){
  cmpItems = [cmpItems[1], cmpItems[0]];
  renderCompareView();
}

function resetCmpTransform(){
  cmpState = [{z:1, x:0, y:0}, {z:1, x:0, y:0}];
  applyCmpTransforms(true);
}

function applyCmpTransforms(animate=false){
  [0, 1].forEach(i => {
    const img = document.getElementById('cmpImg' + i);
    if(!img) return;
    const st = cmpState[i];
    img.style.transition = animate ? 'transform .2s cubic-bezier(.22,1,.36,1)' : 'none';
    img.style.transform = `translate3d(${st.x}px, ${st.y}px, 0) scale(${st.z})`;
  });
  document.getElementById('cmpZoomBadge').textContent = cmpState[0].z.toFixed(1) + '×';
}

function renderCompareImages(){
  [0, 1].forEach(i => {
    const it = cmpItems[i];
    if(!it) return;
    const img = document.getElementById('cmpImg' + i);
    img.src = cmpOriginalMode ? `/original-view/${it.id}` : it.preview_url;
    img.onerror = () => { img.src = it.thumb_url; };
  });
}

function renderCompareRatings(){
  [0, 1].forEach(i => {
    const it = cmpItems[i];
    const el = document.getElementById('cmpRate' + i);
    if(!it || !el) return;
    const zero = `<button class="zero" onclick="event.stopPropagation();setRating(${it.id},0)">0★</button>`;
    const stars = [1,2,3,4,5].map(n =>
      `<button class="${n <= it.rating ? 'lit' : ''}" onclick="event.stopPropagation();setRating(${it.id},${n})">★</button>`
    ).join('');
    el.innerHTML = zero + stars;
  });
}

function renderCompareView(){
  [0, 1].forEach(i => {
    const it = cmpItems[i];
    if(!it) return;
    document.getElementById('cmpName' + i).textContent = `${i===0?'A':'B'}: ${it.filename}`;
    document.getElementById('cmpMeta' + i).textContent = `${it.size_mb} MB`;
  });
  document.getElementById('cmpBtnSync').classList.toggle('active', cmpSync);
  document.getElementById('cmpBtnOrig').classList.toggle('active', cmpOriginalMode);
  renderCompareImages();
  renderCompareRatings();
  applyCmpTransforms(false);
}

/* Bind Synced Pinch, Pan, Double-Tap, and Mouse Wheel to both Compare Panes */
(function initCompareGestures(){
  [0, 1].forEach(idx => {
    const pane = document.getElementById('cmpPane' + idx);
    let dragging = false, pinching = false, lastTap = 0;
    let sx = 0, sy = 0, startPan = [{x:0,y:0},{x:0,y:0}];
    let pDist = 0, pZoom = 1;

    function targets(){ return cmpSync ? [0, 1] : [idx]; }
    function tDist(a, b){ return Math.hypot(b.clientX - a.clientX, b.clientY - a.clientY); }

    pane.addEventListener('touchstart', e => {
      if(e.target.closest('.cmp-pane-rate')) return;
      if(e.touches.length === 2){
        pinching = true; dragging = false;
        pDist = tDist(e.touches[0], e.touches[1]);
        pZoom = cmpState[idx].z;
      } else if(e.touches.length === 1){
        pinching = false; dragging = true;
        sx = e.touches[0].clientX; sy = e.touches[0].clientY;
        startPan = [{x:cmpState[0].x, y:cmpState[0].y}, {x:cmpState[1].x, y:cmpState[1].y}];
      }
    }, {passive:true});

    pane.addEventListener('touchmove', e => {
      if(pinching && e.touches.length === 2 && pDist > 0){
        const nz = Math.min(8, Math.max(1, pZoom * (tDist(e.touches[0], e.touches[1]) / pDist)));
        targets().forEach(t => {
          cmpState[t].z = nz;
          if(nz <= 1.02){ cmpState[t].x = 0; cmpState[t].y = 0; }
        });
        applyCmpTransforms(false);
        return;
      }
      if(dragging && e.touches.length === 1){
        const dx = e.touches[0].clientX - sx;
        const dy = e.touches[0].clientY - sy;
        targets().forEach(t => {
          if(cmpState[t].z > 1.02){
            cmpState[t].x = startPan[t].x + dx;
            cmpState[t].y = startPan[t].y + dy;
          }
        });
        applyCmpTransforms(false);
      }
    }, {passive:true});

    pane.addEventListener('touchend', e => {
      if(pinching && e.touches.length < 2){ pinching = false; return; }
      if(!dragging) return;
      dragging = false;
      const now = Date.now();
      if(Math.abs((e.changedTouches[0]?.clientX || sx) - sx) < 10 && Math.abs((e.changedTouches[0]?.clientY || sy) - sy) < 10){
        if(now - lastTap < 280){
          const nz = cmpState[idx].z > 1.4 ? 1 : 3;
          targets().forEach(t => { cmpState[t] = {z:nz, x:0, y:0}; });
          applyCmpTransforms(true);
          lastTap = 0;
        } else { lastTap = now; }
      }
    }, {passive:true});

    /* Desktop Mouse Wheel Zoom + Drag Pan */
    pane.addEventListener('wheel', e => {
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.18 : 0.85;
      const nz = Math.min(8, Math.max(1, cmpState[idx].z * factor));
      targets().forEach(t => {
        cmpState[t].z = nz;
        if(nz <= 1.02){ cmpState[t].x = 0; cmpState[t].y = 0; }
      });
      applyCmpTransforms(false);
    }, {passive:false});

    pane.addEventListener('mousedown', e => {
      if(e.target.closest('.cmp-pane-rate')) return;
      dragging = true; sx = e.clientX; sy = e.clientY;
      startPan = [{x:cmpState[0].x, y:cmpState[0].y}, {x:cmpState[1].x, y:cmpState[1].y}];
    });
    window.addEventListener('mousemove', e => {
      if(!dragging || !document.getElementById('compareView').classList.contains('show')) return;
      const dx = e.clientX - sx; const dy = e.clientY - sy;
      targets().forEach(t => {
        if(cmpState[t].z > 1.02){
          cmpState[t].x = startPan[t].x + dx;
          cmpState[t].y = startPan[t].y + dy;
        }
      });
      applyCmpTransforms(false);
    });
    window.addEventListener('mouseup', ()=>{ dragging = false; });
  });
})();

/* ================= NAS ORGANIZE & CROSS-DEVICE ZIP DOWNLOAD ================= */
let cullActiveTab = 'organize';

function buildCullPayload(){
  const useSelected = selectedIds.size > 0;
  const activeFolders = (browseMode === 'folder' && browseFolderPath) ? [browseFolderPath] : [...selectedFolders];
  return {
    asset_ids: useSelected ? [...selectedIds] : [],
    space: currentSpace,
    folders: activeFolders,
    include: browseMode === 'folder' ? [] : [...includeTags],
    exclude: browseMode === 'folder' ? [] : [...excludeTags],
    q: document.getElementById('q').value.trim(),
    min_rating: Number(document.getElementById('cullMinRating').value || '0'),
  };
}

function openCullModal(tab='organize'){
  document.getElementById('cullMinRating').value = '0';
  const scopeEl = document.getElementById('cullScopeText');
  if(selectedIds.size > 0){
    scopeEl.textContent = `当前已手动勾选的 ${selectedIds.size} 项文件`;
  } else {
    scopeEl.textContent = `当前筛选命中的全部 ${currentTotal.toLocaleString()} 项（按目录/标签/星级）`;
  }
  document.getElementById('cullModal').classList.add('show');
  switchCullTab(tab);
}
function closeCullModal(){ document.getElementById('cullModal').classList.remove('show'); }

function switchCullTab(tab){
  cullActiveTab = tab;
  document.getElementById('cullTabOrg').className = tab === 'organize' ? 'seg-btn active-shoot' : 'seg-btn';
  document.getElementById('cullTabZip').className = tab === 'zip' ? 'seg-btn active-shoot' : 'seg-btn';
  document.getElementById('cullPaneOrg').style.display = tab === 'organize' ? 'block' : 'none';
  document.getElementById('cullPaneZip').style.display = tab === 'zip' ? 'block' : 'none';
  if(tab === 'organize') previewOrganize();
}

async function previewOrganize(){
  const box = document.getElementById('orgPreviewBox');
  box.textContent = '正在计算 NAS 目录分类方案...';
  const payload = Object.assign(buildCullPayload(), {
    target_subfolder: document.getElementById('orgSubfolder').value.trim() || '选片',
    mode: document.querySelector('input[name="orgMode"]:checked').value,
    classify_by_type: document.getElementById('orgByType').checked,
    dry_run: true,
  });
  const res = await fetch('/api/organize', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
  const data = await res.json();
  if(!res.ok){ box.textContent = '预览失败：' + (data.detail || res.status); return; }
  const b = data.buckets || {};
  const sampleHtml = (data.samples || []).map(s => `<div style="font-family:monospace;font-size:11px;margin-top:3px;word-break:break-all;">• ${s}</div>`).join('');
  box.innerHTML = `<div style="color:var(--text);font-weight:600;margin-bottom:5px;">将整理 ${data.to_process} 个文件（跳过已在目标目录 ${data.skipped} 个）</div>
    <div style="margin-bottom:6px;">分类统计：<b>JPG</b> ${b.JPG||0} · <b>RAW</b> ${b.RAW||0} · <b>VIDEO</b> ${b.VIDEO||0} · <b>其他</b> ${b.OTHER||0}</div>
    ${sampleHtml || '<div style="color:var(--text-faint);">暂无需要移动的文件</div>'}`;
}

async function executeOrganize(){
  const btn = document.getElementById('btnExecOrg');
  const mode = document.querySelector('input[name="orgMode"]:checked').value;
  if(!confirm(`确认要在 NAS 中${mode==='move'?'移动':'复制'}文件到选片分类目录吗？（伴随 .xmp 标签文件将自动同步处理）`)) return;
  btn.disabled = true; btn.textContent = '整理中...';
  try {
    const payload = Object.assign(buildCullPayload(), {
      target_subfolder: document.getElementById('orgSubfolder').value.trim() || '选片',
      mode,
      classify_by_type: document.getElementById('orgByType').checked,
      dry_run: false,
    });
    const res = await fetch('/api/organize', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    const data = await res.json();
    if(!res.ok){ alert('整理失败：' + (data.detail || res.status)); return; }
    alert(`整理完成！成功处理 ${data.processed} 个文件（JPG ${data.buckets.JPG||0} / RAW ${data.buckets.RAW||0} / VIDEO ${data.buckets.VIDEO||0}）${data.errors && data.errors.length ? '\n部分异常：' + data.errors.join('\n') : ''}`);
    closeCullModal();
    selectedIds.clear(); updateSelCount();
    await Promise.all([loadTags(), loadAssets(false)]);
  } finally {
    btn.disabled = false; btn.textContent = '确认执行整理';
  }
}

async function executeZipDownload(){
  const btn = document.getElementById('btnExecZip');
  const msg = document.getElementById('zipStatusMsg');
  btn.disabled = true;
  msg.textContent = '正在服务器上高速打包 ZIP，请稍候...';
  try {
    const payload = Object.assign(buildCullPayload(), {
      layout: document.querySelector('input[name="zipLayout"]:checked').value,
      quality: document.querySelector('input[name="zipQuality"]:checked').value,
      zip_name: document.getElementById('zipFileName').value.trim() || 'HikawaMediaHub_Export.zip',
    });
    const res = await fetch('/api/download/zip', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    if(!res.ok){
      const err = await res.json().catch(()=>({}));
      msg.textContent = '打包失败：' + (err.detail || res.status);
      return;
    }
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = payload.zip_name.endsWith('.zip') ? payload.zip_name : (payload.zip_name + '.zip');
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(()=>URL.revokeObjectURL(url), 10000);
    msg.textContent = `打包完成（${(blob.size / (1024*1024)).toFixed(2)} MB），已开始下载到当前设备！`;
  } finally {
    btn.disabled = false;
  }
}

/* ================= TAG & RATING MUTATIONS ================= */
function _syncLocalRatingTag(it, rating){
  it.rating = rating;
  it.tags = (it.tags || []).filter(t => t !== 'Rating' && !t.startsWith('Rating/'));
  if(rating > 0) it.tags.push(`Rating/${rating}星`);
}

async function setRating(id, rating){
  await fetch('/api/assets/tag', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({asset_ids:[id], rating})});
  const it = lastItems.find(x => x.id === id);
  if(it) _syncLocalRatingTag(it, rating);
  patchItemRatingInDom(id, rating);
  clearBrowseClientCache();
  loadTags();
  if(lbIdx >= 0 && lastItems[lbIdx] && lastItems[lbIdx].id === id){
    renderLbRateStrip(lastItems[lbIdx]);
    renderLbSheet(lastItems[lbIdx]);
    showLbToast(rating > 0 ? `已评 ${rating}★（同步 Rating/${rating}星）` : '已清除星级评分');
  }
  if(cmpItems[0]?.id === id || cmpItems[1]?.id === id) renderCompareRatings();
}

async function applyBatchRating(rating){
  if(selectedIds.size === 0){ alert('请先勾选至少 1 个文件'); return; }
  const ids = [...selectedIds];
  await fetch('/api/assets/tag', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({asset_ids:ids, rating})});
  ids.forEach(id => {
    const it = lastItems.find(x => x.id === id);
    if(it) _syncLocalRatingTag(it, rating);
    patchItemRatingInDom(id, rating);
  });
  clearBrowseClientCache();
  await loadTags();
}
async function addSingleTag(id){
  const val = document.getElementById('singleTagIn').value.trim();
  if(!val) return;
  await fetch('/api/assets/tag', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({asset_ids:[id], add_tags:[val]})});
  const it = lastItems.find(x => x.id === id); if(it && !it.tags.includes(val)) it.tags.push(val);
  await loadTags();
  if(lbIdx >= 0 && lastItems[lbIdx] && lastItems[lbIdx].id === id) renderLbSheet(lastItems[lbIdx]);
}
async function removeSingleTag(id, tag){
  await fetch('/api/assets/tag', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({asset_ids:[id], remove_tags:[tag]})});
  const it = lastItems.find(x => x.id === id); if(it) it.tags = it.tags.filter(t => t !== tag);
  await loadTags();
  if(lbIdx >= 0 && lastItems[lbIdx] && lastItems[lbIdx].id === id) renderLbSheet(lastItems[lbIdx]);
}
async function applyBatchTag(){
  const val = document.getElementById('batchTagInput').value.trim();
  if(!val || selectedIds.size===0) return;
  await quickBatch(val);
  document.getElementById('batchTagInput').value = '';
}
async function quickBatch(tag){
  if(selectedIds.size===0) return;
  await fetch('/api/assets/tag', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({asset_ids:[...selectedIds], add_tags:[tag]})});
  await loadTags(); await loadAssets(false);
}

/* ================= SMB AUTO-DISCOVERY & STORAGE CONFIGURATION ================= */
function _renderSmbDetected(mapped, lanHosts=[]){
  const box = document.getElementById('smbDetectedBox');
  let html = '';
  if(mapped && mapped.length){
    html += '<div style="margin-bottom:6px;font-weight:600;color:var(--ok-text);">已映射 SMB 网络驱动器：</div>';
    html += mapped.map(d => {
      const esc = d.root_path.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
      return `<div style="display:flex;align-items:center;justify-content:space-between;gap:6px;padding:4px 0;border-bottom:1px solid var(--border);">
        <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${d.unc}"><b>${d.drive}</b> (${d.unc})</span>
        <span style="display:flex;gap:4px;flex-shrink:0;">
          <button class="btn" style="min-height:26px;padding:2px 8px;font-size:11px;" onclick="document.getElementById('cfgShootRoot').value='${esc}'">设为拍摄库</button>
          <button class="btn" style="min-height:26px;padding:2px 8px;font-size:11px;" onclick="appendPrivateRoot('${esc}')">+私人库</button>
        </span>
      </div>`;
    }).join('');
  } else {
    html += '<div style="color:var(--text-faint);margin-bottom:6px;">未检测到已映射的 Windows SMB 驱动器，可点击右上角扫描局域网或下方手动输入。</div>';
  }
  if(lanHosts && lanHosts.length){
    html += '<div style="margin:8px 0 4px;font-weight:600;color:var(--accent-text);">局域网发现的 SMB 设备：</div>';
    html += lanHosts.map(h => {
      const shareBtns = (h.shares && h.shares.length ? h.shares : ['\\\\' + h.ip + '\\']).map(sh => {
        const esc = sh.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
        return `<button class="btn" style="min-height:26px;padding:2px 8px;font-size:11px;" onclick="document.getElementById('smbUncIn').value='${esc}'">${sh}</button>`;
      }).join(' ');
      return `<div style="padding:4px 0;border-bottom:1px solid var(--border);"><b>${h.ip}</b> (${h.hostname}) <div style="display:flex;flex-wrap:wrap;gap:4px;margin-top:4px;">${shareBtns}</div></div>`;
    }).join('');
  }
  box.innerHTML = html;
}

function appendPrivateRoot(p){
  const el = document.getElementById('cfgPrivateRoots');
  const cur = el.value.split(',').map(x => x.trim()).filter(Boolean);
  if(!cur.includes(p)) cur.push(p);
  el.value = cur.join(', ');
}

async function openSmbModal(){
  document.getElementById('smbModal').classList.add('show');
  document.getElementById('smbMountMsg').textContent = '';
  try {
    const res = await fetch('/api/smb/status');
    const data = await res.json();
    const cfg = data.config || {};
    document.getElementById('cfgShootRoot').value = cfg.shoot_root || '';
    document.getElementById('cfgDefaultShoot').value = cfg.default_shoot_folder || '';
    document.getElementById('cfgPrivateRoots').value = (cfg.private_roots || []).join(', ');
    document.getElementById('cfgP2pIp').value = cfg.p2p_virtual_ip || '';
    _renderSmbDetected(data.mapped_drives || [], []);
  } catch(e){
    document.getElementById('smbDetectedBox').textContent = '加载存储状态失败';
  }
}

async function scanLanSmb(){
  const btn = document.getElementById('btnScanSmb');
  btn.disabled = true; btn.textContent = '扫描中...';
  try {
    const res = await fetch('/api/smb/scan');
    const data = await res.json();
    if(!res.ok){ alert(data.detail || '仅允许在本机浏览器执行局域网扫描'); return; }
    _renderSmbDetected(data.mapped_drives || [], data.hosts || []);
  } finally {
    btn.disabled = false; btn.textContent = '🔍 扫描局域网 SMB';
  }
}

async function mountManualSmb(){
  const unc = document.getElementById('smbUncIn').value.trim();
  if(!unc){ alert('请输入 SMB 地址，例如 \\\\192.168.1.10\\Photos'); return; }
  const msg = document.getElementById('smbMountMsg');
  const btn = document.getElementById('btnMountSmb');
  btn.disabled = true; msg.textContent = '正在连接 SMB 共享...';
  try {
    const res = await fetch('/api/smb/mount', {
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        unc_path: unc,
        username: document.getElementById('smbUserIn').value.trim(),
        password: document.getElementById('smbPassIn').value,
        drive_letter: document.getElementById('smbDriveIn').value.trim(),
        persistent: true
      })
    });
    const data = await res.json();
    if(!res.ok || !data.ok){
      msg.style.color = 'var(--danger)';
      msg.textContent = '挂载失败：' + (data.error || data.detail || res.status);
      return;
    }
    msg.style.color = 'var(--ok-text)';
    msg.textContent = `挂载成功：${data.root_path} (${data.unc})，已自动填入拍摄库路径！`;
    if(!document.getElementById('cfgShootRoot').value.trim()){
      document.getElementById('cfgShootRoot').value = data.root_path;
    }
    await openSmbModal();
  } finally {
    btn.disabled = false;
  }
}

async function saveStorageCfg(){
  const privs = document.getElementById('cfgPrivateRoots').value.split(',').map(x => x.trim()).filter(Boolean);
  const res = await fetch('/api/config/storage', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({
      shoot_root: document.getElementById('cfgShootRoot').value.trim(),
      default_shoot_folder: document.getElementById('cfgDefaultShoot').value.trim(),
      private_roots: privs,
      p2p_virtual_ip: document.getElementById('cfgP2pIp').value.trim(),
      trigger_scan: document.getElementById('cfgTriggerScan').checked
    })
  });
  const data = await res.json();
  if(!res.ok){ alert('保存失败：' + (data.detail || res.status)); return; }
  document.getElementById('smbModal').classList.remove('show');
  await refreshInfo();
  selectedFolders.clear();
  if(defaultShootFolder) selectedFolders.add(defaultShootFolder);
  renderActiveFolders();
  await Promise.all([loadBookmarks(), loadTags(), loadAssets(false)]);
  if(data.scan_started) alert('配置已保存，后台已开始增量扫描索引！');
}

async function openQrModal(){
  const res = await fetch('/api/info');
  const data = await res.json();
  document.getElementById('qrUrl').textContent = data.url;
  document.getElementById('qrP2pUrl').textContent = data.p2p_url;
  document.getElementById('qrModal').classList.add('show');
}

/* ================= v1.1 FOLDER VIEW CRUD + PC/MOBILE INTERACTION ENGINE ================= */
let _globalToastTimer = null;
let _toastUndoTrashId = '';
function showGlobalToast(msg, undoTrashId=''){
  const el = document.getElementById('globalToast');
  const txt = document.getElementById('globalToastText');
  const btn = document.getElementById('globalToastUndo');
  if(!el || !txt) return;
  txt.textContent = msg;
  _toastUndoTrashId = undoTrashId || '';
  if(btn) btn.style.display = _toastUndoTrashId ? 'inline-flex' : 'none';
  el.classList.add('show');
  clearTimeout(_globalToastTimer);
  _globalToastTimer = setTimeout(()=>{
    el.classList.remove('show');
    _toastUndoTrashId = '';
  }, _toastUndoTrashId ? 8500 : 2800);
}

async function triggerToastUndo(){
  if(!_toastUndoTrashId) return;
  const tid = _toastUndoTrashId;
  _toastUndoTrashId = '';
  document.getElementById('globalToast').classList.remove('show');
  const res = await fetch('/api/fs/restore', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({trash_id: tid, space: currentSpace})
  });
  const data = await res.json();
  if(!res.ok){ showGlobalToast('撤销失败：' + (data.detail || res.status)); return; }
  clearBrowseClientCache();
  await Promise.all([loadFolderBrowse(false, true), loadTags(), loadBookmarks()]);
  showGlobalToast(`已恢复 ${data.restored_folders || 0} 个文件夹、${data.restored_files || 0} 个文件`);
}

async function refreshCurrentFolder(){
  clearBrowseClientCache();
  await fetch('/api/fs/refresh', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body:JSON.stringify({dir_path: browseFolderPath, space: currentSpace})
  }).catch(()=>{});
  await loadFolderBrowse(false, true);
  showGlobalToast('目录已刷新');
}

/* ----- Create Folder / Create Note / Rename Modal ----- */
let _fsPromptCtx = null;
function _openFsPrompt(ctx){
  _fsPromptCtx = ctx;
  document.getElementById('fsPromptTitle').textContent = ctx.title;
  document.getElementById('fsPromptHint').textContent = ctx.hint || '';
  const inp = document.getElementById('fsPromptInput');
  const ta = document.getElementById('fsPromptContent');
  document.getElementById('fsPromptErr').textContent = '';
  inp.value = ctx.defaultValue || '';
  inp.placeholder = ctx.placeholder || '请输入名称...';
  ta.style.display = ctx.showContent ? 'block' : 'none';
  ta.value = ctx.defaultContent || '';
  document.getElementById('fsPromptSubmitBtn').textContent = ctx.submitLabel || '确定';
  document.getElementById('fsPromptModal').classList.add('show');
  pushOverlayHistory('fs_prompt');
  setTimeout(()=>{
    inp.focus();
    if(ctx.selectStem && inp.value.includes('.')){
      inp.setSelectionRange(0, inp.value.lastIndexOf('.'));
    } else {
      inp.select();
    }
  }, 40);
}
function closeFsPromptModal(){
  document.getElementById('fsPromptModal').classList.remove('show');
  _fsPromptCtx = null;
}
function openCreateFolderModal(){
  closeContextMenu(); closeMobileActionSheet();
  if(!browseCanWrite){ showGlobalToast('当前路径不可写入，请先进入已挂载的目录'); return; }
  _openFsPrompt({
    kind:'create_folder',
    title:'新建文件夹',
    hint:'位置：' + browseFolderPath,
    placeholder:'输入新文件夹名称（如 202605_精修）',
    submitLabel:'创建',
  });
}
function openCreateFileModal(){
  closeContextMenu(); closeMobileActionSheet();
  if(!browseCanWrite){ showGlobalToast('当前路径不可写入，请先进入已挂载的目录'); return; }
  _openFsPrompt({
    kind:'create_file',
    title:'新建文本 / Markdown 笔记',
    hint:'位置：' + browseFolderPath,
    defaultValue:'拍摄笔记.md',
    placeholder:'文件名（例如 拍摄笔记.md）',
    showContent:true,
    selectStem:true,
    submitLabel:'创建并保存',
  });
}
function openRenameFolderModal(folderPath){
  closeContextMenu(); closeMobileActionSheet();
  const baseName = folderPath.split('\\').pop() || folderPath;
  _openFsPrompt({
    kind:'rename_folder',
    folderPath,
    title:'重命名文件夹',
    hint:'路径：' + folderPath,
    defaultValue:baseName,
    submitLabel:'保存重命名',
  });
}
function openRenameFileModal(asset){
  closeContextMenu(); closeMobileActionSheet();
  if(!asset) return;
  _openFsPrompt({
    kind:'rename_file',
    assetId:asset.id,
    title:'重命名文件（同步 .xmp）',
    hint:'路径：' + asset.path,
    defaultValue:asset.filename,
    selectStem:true,
    submitLabel:'保存重命名',
  });
}

async function submitFsPromptModal(){
  if(!_fsPromptCtx) return;
  const ctx = _fsPromptCtx;
  const nameVal = document.getElementById('fsPromptInput').value.trim();
  const errEl = document.getElementById('fsPromptErr');
  if(!nameVal){ errEl.textContent = '名称不能为空'; return; }
  const btn = document.getElementById('fsPromptSubmitBtn');
  btn.disabled = true;
  errEl.textContent = '';
  try {
    let url = '', payload = {};
    if(ctx.kind === 'create_folder'){
      url = '/api/fs/folder';
      payload = {parent_dir: browseFolderPath, name: nameVal, space: currentSpace};
    } else if(ctx.kind === 'create_file'){
      url = '/api/fs/file';
      payload = {parent_dir: browseFolderPath, filename: nameVal, content: document.getElementById('fsPromptContent').value, space: currentSpace};
    } else if(ctx.kind === 'rename_folder'){
      url = '/api/fs/rename';
      payload = {target_type: 'folder', folder_path: ctx.folderPath, new_name: nameVal, space: currentSpace};
    } else if(ctx.kind === 'rename_file'){
      url = '/api/fs/rename';
      payload = {target_type: 'file', asset_id: ctx.assetId, new_name: nameVal, space: currentSpace};
    }
    const res = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    const data = await res.json();
    if(!res.ok){ errEl.textContent = data.detail || ('操作失败: ' + res.status); return; }
    closeFsPromptModal();
    clearBrowseClientCache();
    await loadFolderBrowse(false, true);
    if(ctx.kind === 'rename_folder') loadBookmarks();
    showGlobalToast(ctx.kind === 'create_folder' ? `已创建文件夹「${nameVal}」` : (ctx.kind === 'create_file' ? `已创建文件「${nameVal}」` : `已重命名为「${nameVal}」`));
  } finally {
    btn.disabled = false;
  }
}

/* ----- Multi-File Streaming Upload (Button + Drag & Drop with Live Progress) ----- */
function triggerFileUpload(){
  closeContextMenu(); closeMobileActionSheet();
  if(!browseCanWrite){ showGlobalToast('当前路径不可写入，请先进入具体目录'); return; }
  const inp = document.getElementById('fsUploadInput');
  inp.value = '';
  inp.click();
}
function handleFileInputUpload(inp){
  if(inp && inp.files && inp.files.length){
    uploadFilesToDir(inp.files, browseFolderPath);
  }
}
function uploadFilesToDir(fileList, targetDir){
  if(!fileList || !fileList.length || !targetDir) return;
  const fd = new FormData();
  fd.append('target_dir', targetDir);
  fd.append('space', currentSpace);
  fd.append('conflict', 'rename');
  let totalBytes = 0;
  for(const f of fileList){
    fd.append('files', f);
    totalBytes += f.size || 0;
  }
  const banner = document.getElementById('fsUploadBanner');
  const titleEl = document.getElementById('fsUploadTitle');
  const subEl = document.getElementById('fsUploadSub');
  const pctEl = document.getElementById('fsUploadPct');
  const fillEl = document.getElementById('fsUploadFill');
  banner.classList.add('show');
  titleEl.textContent = `正在上传 ${fileList.length} 个文件...`;
  subEl.textContent = `${(totalBytes / 1048576).toFixed(2)} MB → ${targetDir.split('\\').pop() || targetDir}`;
  pctEl.textContent = '0%';
  fillEl.style.width = '0%';

  const xhr = new XMLHttpRequest();
  xhr.open('POST', '/api/fs/upload', true);
  xhr.upload.onprogress = e => {
    if(e.lengthComputable){
      const p = Math.min(99, Math.round((e.loaded / e.total) * 100));
      pctEl.textContent = p + '%';
      fillEl.style.width = p + '%';
    }
  };
  xhr.onload = async () => {
    fillEl.style.width = '100%';
    pctEl.textContent = '100%';
    setTimeout(()=> banner.classList.remove('show'), 900);
    try {
      const data = JSON.parse(xhr.responseText || '{}');
      if(xhr.status >= 200 && xhr.status < 300){
        clearBrowseClientCache();
        await Promise.all([loadFolderBrowse(false, true), loadTags()]);
        showGlobalToast(`成功上传 ${data.uploaded_count || 0} 个文件${data.errors && data.errors.length ? `（${data.errors.length} 个异常）` : ''}`);
      } else {
        showGlobalToast('上传失败：' + (data.detail || xhr.status));
      }
    } catch(err){
      showGlobalToast('上传响应解析失败');
    }
  };
  xhr.onerror = () => {
    banner.classList.remove('show');
    showGlobalToast('网络错误，上传中断');
  };
  xhr.send(fd);
}

/* ----- Clipboard (Cut / Copy / Paste across PC & Mobile) ----- */
function setClipboardEntries(mode, assetIds, folderPaths){
  closeContextMenu(); closeMobileActionSheet();
  if(!assetIds.length && !folderPaths.length){ showGlobalToast('未选择任何项目'); return; }
  fsClipboard = {mode, asset_ids:[...assetIds], folder_paths:[...folderPaths]};
  syncClipboardBanner();
  renderContent(-1);
  const cnt = assetIds.length + folderPaths.length;
  showGlobalToast(`已${mode === 'cut' ? '剪切' : '复制'} ${cnt} 项，导航至目标目录后点击粘贴`);
}
function setClipboardFromSelection(mode){
  setClipboardEntries(mode, [...selectedIds], [...selectedFolderPaths]);
  if(selectMode) toggleSelectMode(false);
}
function clearClipboard(){
  fsClipboard = null;
  syncClipboardBanner();
  renderContent(-1);
}
function syncClipboardBanner(){
  const ban = document.getElementById('fsClipBanner');
  if(!ban) return;
  if(!fsClipboard || browseMode !== 'folder'){
    ban.classList.remove('show');
    return;
  }
  const cnt = fsClipboard.asset_ids.length + fsClipboard.folder_paths.length;
  const clipIco = fsClipboard.mode === 'cut' ? '#ic-cut' : '#ic-copy';
  document.getElementById('fsClipText').innerHTML = `<svg class="ico ico-sm" style="margin-right:4px;"><use href="${clipIco}"/></svg>${fsClipboard.mode === 'cut' ? '已剪切' : '已复制'} ${cnt} 项`;
  ban.classList.add('show');
}
async function pasteClipboardHere(){
  if(!fsClipboard) return;
  if(!browseCanWrite){ showGlobalToast('当前路径不可粘贴'); return; }
  const mode = fsClipboard.mode === 'cut' ? 'move' : 'copy';
  const payload = {
    mode,
    dest_dir: browseFolderPath,
    asset_ids: fsClipboard.asset_ids,
    folder_paths: fsClipboard.folder_paths,
    conflict: 'rename',
    space: currentSpace,
  };
  const res = await fetch('/api/fs/transfer', {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)
  });
  const data = await res.json();
  if(!res.ok){ showGlobalToast('粘贴失败：' + (data.detail || res.status)); return; }
  if(mode === 'move') fsClipboard = null;
  syncClipboardBanner();
  clearBrowseClientCache();
  await Promise.all([loadFolderBrowse(false, true), loadBookmarks()]);
  const doneCnt = (data.processed_files || 0) + (data.processed_folders || 0);
  showGlobalToast(`已${mode === 'move' ? '移动' : '复制'} ${doneCnt} 项到当前目录${data.errors && data.errors.length ? ' · 部分失败' : ''}`);
}

/* ----- Interactive Move / Copy Destination Picker Modal ----- */
let _fsMoveCtx = {mode:'move', asset_ids:[], folder_paths:[], dest_dir:''};
let _fsMoveTreeRoots = [];
let _fsMoveAllFolders = [];
let _fsMoveExpanded = new Set();

function setFsMoveMode(mode){
  _fsMoveCtx.mode = mode;
  document.getElementById('fsMoveTabMove').className = mode === 'move' ? 'seg-btn active-shoot' : 'seg-btn';
  document.getElementById('fsMoveTabCopy').className = mode === 'copy' ? 'seg-btn active-shoot' : 'seg-btn';
  document.getElementById('fsMoveConfirmBtn').textContent = mode === 'move' ? '确认移动到此处' : '确认复制到此处';
}

async function openFsMoveModal(mode, assetIds, folderPaths){
  closeContextMenu(); closeMobileActionSheet();
  if(!assetIds.length && !folderPaths.length){ showGlobalToast('请先选择文件或文件夹'); return; }
  _fsMoveCtx = {mode, asset_ids:[...assetIds], folder_paths:[...folderPaths], dest_dir: browseFolderPath || shootPrefix};
  setFsMoveMode(mode);
  document.getElementById('fsMoveSummary').textContent = `待处理：${folderPaths.length} 个文件夹、${assetIds.length} 个文件`;
  document.getElementById('fsMoveSearch').value = '';
  document.getElementById('fsMoveTreeBox').innerHTML = '<div style="padding:14px;color:var(--text-sub);font-size:12px;">正在加载目录树...</div>';
  document.getElementById('fsMoveModal').classList.add('show');
  pushOverlayHistory('fs_move');

  const res = await fetch('/api/folders?space=' + currentSpace);
  const data = await res.json();
  _fsMoveAllFolders = data.folders || [];
  if(browseFolderPath && !_fsMoveAllFolders.some(x => x.path.toLowerCase() === browseFolderPath.toLowerCase())){
    _fsMoveAllFolders.unshift({path: browseFolderPath, count: 0});
  }
  _fsMoveTreeRoots = buildFolderTree(_fsMoveAllFolders);
  _fsMoveExpanded.clear();
  if(_fsMoveTreeRoots.length === 1) _fsMoveExpanded.add(_fsMoveTreeRoots[0].key);
  if(_fsMoveCtx.dest_dir){
    const parts = _fsMoveCtx.dest_dir.replace(/\//g,'\\').split('\\');
    for(let i = 2; i < parts.length; i++) _fsMoveExpanded.add(parts.slice(0,i).join('\\').toLowerCase());
  }
  renderFsMoveTree();
}
function openMoveModalFromSelection(mode){
  openFsMoveModal(mode, [...selectedIds], [...selectedFolderPaths]);
}
function closeFsMoveModal(){ document.getElementById('fsMoveModal').classList.remove('show'); }
function toggleFsMoveExpand(key){
  if(_fsMoveExpanded.has(key)) _fsMoveExpanded.delete(key); else _fsMoveExpanded.add(key);
  renderFsMoveTree();
}
function selectFsMoveDest(pathStr){
  _fsMoveCtx.dest_dir = pathStr;
  renderFsMoveTree();
}
function _renderFsMoveNodes(nodes, depth){
  let html = '';
  const curDestLow = (_fsMoveCtx.dest_dir || '').toLowerCase();
  for(const n of nodes){
    const hasKids = n.children.length > 0;
    const isOpen = _fsMoveExpanded.has(n.key);
    const isSel = n.path.toLowerCase() === curDestLow;
    const escP = _escJs(n.path), escK = _escJs(n.key);
    const pad = 8 + depth * 18;
    html += `<div class="folder-row" style="padding-left:${pad}px;${isSel ? 'background:var(--accent-soft);border-left:3px solid var(--accent);' : ''}" onclick="selectFsMoveDest('${escP}')">
      <span class="${hasKids ? 'ft-toggle' : 'ft-toggle leaf'}" onclick="event.stopPropagation();toggleFsMoveExpand('${escK}')">${isOpen ? '▾' : '▸'}</span>
      <span class="folder-path" title="${_escHtml(n.path)}">📁 ${_escHtml(depth === 0 ? n.path : n.name)}</span>
      <span class="folder-cnt">${typeof n.count === 'number' ? n.count.toLocaleString() + ' 项' : ''}</span>
    </div>`;
    if(hasKids && isOpen) html += _renderFsMoveNodes(n.children, depth + 1);
  }
  return html;
}
function renderFsMoveTree(){
  const kw = document.getElementById('fsMoveSearch').value.trim().toLowerCase();
  const box = document.getElementById('fsMoveTreeBox');
  if(!kw){
    box.innerHTML = _renderFsMoveNodes(_fsMoveTreeRoots, 0) || '<div style="padding:14px;color:var(--text-sub);font-size:12px;">暂无目标目录</div>';
    return;
  }
  const curDestLow = (_fsMoveCtx.dest_dir || '').toLowerCase();
  const matched = _fsMoveAllFolders.filter(f => f.path.toLowerCase().includes(kw)).slice(0, 150);
  box.innerHTML = matched.map(f => {
    const isSel = f.path.toLowerCase() === curDestLow;
    return `<div class="folder-row" style="${isSel ? 'background:var(--accent-soft);border-left:3px solid var(--accent);' : ''}" onclick="selectFsMoveDest('${_escJs(f.path)}')">
      <span class="folder-path" title="${_escHtml(f.path)}">📁 ${_escHtml(f.path)}</span>
      <span class="folder-cnt">${f.count.toLocaleString()} 项</span>
    </div>`;
  }).join('') || '<div style="padding:14px;color:var(--text-sub);font-size:12px;">无匹配目录</div>';
}
async function createSubfolderInMoveModal(){
  if(!_fsMoveCtx.dest_dir){ showGlobalToast('请先选择一个父目录'); return; }
  const nm = prompt(`在 ${_fsMoveCtx.dest_dir} 下新建子文件夹：`);
  if(!nm || !nm.trim()) return;
  const res = await fetch('/api/fs/folder', {
    method:'POST', headers:{'Content-Type':'application/json'},
    body:JSON.stringify({parent_dir: _fsMoveCtx.dest_dir, name: nm.trim(), space: currentSpace})
  });
  const data = await res.json();
  if(!res.ok){ alert('创建失败：' + (data.detail || res.status)); return; }
  const np = data.folder.path;
  _fsMoveAllFolders.push({path: np, count: 0});
  _fsMoveTreeRoots = buildFolderTree(_fsMoveAllFolders);
  _fsMoveExpanded.add(_fsMoveCtx.dest_dir.toLowerCase());
  _fsMoveCtx.dest_dir = np;
  renderFsMoveTree();
}
async function confirmFsMoveModal(){
  if(!_fsMoveCtx.dest_dir){ showGlobalToast('请选择目标文件夹'); return; }
  const btn = document.getElementById('fsMoveConfirmBtn');
  btn.disabled = true;
  try {
    const res = await fetch('/api/fs/transfer', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        mode: _fsMoveCtx.mode,
        dest_dir: _fsMoveCtx.dest_dir,
        asset_ids: _fsMoveCtx.asset_ids,
        folder_paths: _fsMoveCtx.folder_paths,
        conflict: document.getElementById('fsMoveConflict').value,
        space: currentSpace,
      })
    });
    const data = await res.json();
    if(!res.ok){ alert('操作失败：' + (data.detail || res.status)); return; }
    closeFsMoveModal();
    if(selectMode) toggleSelectMode(false);
    clearBrowseClientCache();
    await Promise.all([loadFolderBrowse(false, true), loadBookmarks()]);
    const cnt = (data.processed_files || 0) + (data.processed_folders || 0);
    showGlobalToast(`已${_fsMoveCtx.mode === 'move' ? '移动' : '复制'} ${cnt} 项${data.errors && data.errors.length ? ' · ' + data.errors[0] : ''}`);
  } finally {
    btn.disabled = false;
  }
}

/* ----- Safe Trash Delete Modal + 1-Click Undo + clip-path Hold-to-Confirm Permanent Delete ----- */
let _fsDeleteCtx = {asset_ids:[], folder_paths:[]};
let _fsHoldTimer = null;
let _fsHoldCompleted = false;
function _cancelDeleteHold(){
  if(_fsHoldTimer){ clearTimeout(_fsHoldTimer); _fsHoldTimer = null; }
  const btn = document.getElementById('fsDeleteConfirmBtn');
  if(btn) btn.classList.remove('holding');
}
function syncDeleteConfirmMode(){
  _cancelDeleteHold();
  const perm = !!document.getElementById('fsDeletePermChk')?.checked;
  const lbl = document.getElementById('fsDeleteBtnLabel');
  const hint = document.getElementById('fsDeleteHoldHint');
  if(lbl) lbl.textContent = perm ? '按住确认永久删除' : '移入回收站';
  if(hint) hint.classList.toggle('show', perm);
}
function openFsDeleteModal(assetIds, folderPaths, labelText=''){
  closeContextMenu(); closeMobileActionSheet();
  if(!assetIds.length && !folderPaths.length){ showGlobalToast('未选择任何待删除项'); return; }
  _fsDeleteCtx = {asset_ids:[...assetIds], folder_paths:[...folderPaths]};
  document.getElementById('fsDeletePermChk').checked = false;
  syncDeleteConfirmMode();
  const desc = labelText
    ? `确认删除「${labelText}」吗？`
    : `确认删除选中的 ${folderPaths.length} 个文件夹与 ${assetIds.length} 个文件吗？`;
  document.getElementById('fsDeleteSummary').textContent = desc + ' 默认会安全移入 .mediahub_trash 回收站，支持一键撤销恢复。';
  document.getElementById('fsDeleteModal').classList.add('show');
  pushOverlayHistory('fs_delete');
}
function openDeleteModalFromSelection(){
  openFsDeleteModal([...selectedIds], [...selectedFolderPaths]);
}
function closeFsDeleteModal(){
  _cancelDeleteHold();
  document.getElementById('fsDeleteModal').classList.remove('show');
}
(function initDeleteHoldGuard(){
  const btn = document.getElementById('fsDeleteConfirmBtn');
  if(!btn) return;
  const startHold = (e) => {
    if(btn.disabled) return;
    if(e.type === 'pointerdown' && e.button !== 0 && e.pointerType === 'mouse') return;
    const perm = !!document.getElementById('fsDeletePermChk')?.checked;
    if(!perm) return; /* Safe Trash uses instant click */
    e.preventDefault();
    _fsHoldCompleted = false;
    _cancelDeleteHold();
    btn.classList.add('holding');
    _fsHoldTimer = setTimeout(()=>{
      _fsHoldTimer = null;
      _fsHoldCompleted = true;
      btn.classList.remove('holding');
      try { if(navigator.vibrate) navigator.vibrate(25); } catch(_){}
      confirmFsDeleteModal();
    }, 1400);
  };
  const stopHold = () => {
    if(_fsHoldTimer){
      _cancelDeleteHold();
      const hint = document.getElementById('fsDeleteHoldHint');
      if(hint){
        hint.textContent = '已取消 · 如需彻底删除请按住 1.4 秒直至进度填满';
        hint.classList.add('show');
      }
    }
  };
  btn.addEventListener('pointerdown', startHold);
  btn.addEventListener('pointerup', stopHold);
  btn.addEventListener('pointerleave', stopHold);
  btn.addEventListener('pointercancel', stopHold);
  btn.addEventListener('blur', stopHold);
  btn.addEventListener('click', (e) => {
    const perm = !!document.getElementById('fsDeletePermChk')?.checked;
    if(!perm){
      confirmFsDeleteModal();
      return;
    }
    if(_fsHoldCompleted){ _fsHoldCompleted = false; return; }
    e.preventDefault();
    const hint = document.getElementById('fsDeleteHoldHint');
    if(hint){
      hint.textContent = '永久删除不可撤销，请按住按钮 1.4 秒直至填满';
      hint.classList.add('show');
    }
  });
})();
async function confirmFsDeleteModal(){
  const perm = document.getElementById('fsDeletePermChk').checked;
  const btn = document.getElementById('fsDeleteConfirmBtn');
  btn.disabled = true;
  try {
    const res = await fetch('/api/fs/delete', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({
        asset_ids: _fsDeleteCtx.asset_ids,
        folder_paths: _fsDeleteCtx.folder_paths,
        permanent: perm,
        space: currentSpace,
      })
    });
    const data = await res.json();
    if(!res.ok){ alert('删除失败：' + (data.detail || res.status)); return; }
    closeFsDeleteModal();
    if(selectMode) toggleSelectMode(false);
    clearBrowseClientCache();
    await Promise.all([loadFolderBrowse(false, true), loadTags(), loadBookmarks()]);
    const cnt = (data.deleted_files || 0) + (data.deleted_folders || 0);
    if(perm || !data.trash_id){
      showGlobalToast(`已永久删除 ${cnt} 项`);
    } else {
      showGlobalToast(`已移入回收站（${cnt} 项）`, data.trash_id);
    }
  } finally {
    btn.disabled = false;
  }
}

/* ----- Folder / File Properties Modal ----- */
async function openEntryStatModal(targetType, assetId, folderPath){
  closeContextMenu(); closeMobileActionSheet();
  const params = new URLSearchParams({target_type: targetType});
  if(assetId != null) params.set('asset_id', String(assetId));
  if(folderPath) params.set('folder_path', folderPath);
  const res = await fetch('/api/fs/stat?' + params.toString());
  const d = await res.json();
  if(!res.ok){ showGlobalToast('读取属性失败：' + (d.detail || res.status)); return; }
  document.getElementById('fsStatTitle').innerHTML = `<span style="display:inline-flex;align-items:center;gap:7px;"><svg class="ico"><use href="${targetType === 'folder' ? '#ic-folder' : '#ic-note'}"/></svg>${_escHtml((targetType === 'folder' ? '文件夹属性：' : '文件属性：') + d.name)}</span>`;
  if(targetType === 'folder'){
    const kinds = Object.entries(d.by_kind || {}).map(([k,v]) => `${k}: ${v}`).join(' · ') || '空目录';
    const gb = d.total_mb >= 1024 ? `${(d.total_mb / 1024).toFixed(2)} GB` : `${d.total_mb} MB`;
    document.getElementById('fsStatBody').innerHTML = `
      <div><b>完整路径：</b><span style="word-break:break-all;">${_escHtml(d.path)}</span></div>
      <div><b>磁盘状态：</b>${d.exists_on_disk ? '✅ 在线可读写' : '⚠️ 离线'}</div>
      <div><b>直属子文件夹：</b>${d.direct_subfolders} 个</div>
      <div><b>文件统计：</b>直属 ${d.direct_files.toLocaleString()} 个 · 含子目录共 ${d.total_files.toLocaleString()} 个</div>
      <div><b>总占用空间：</b>${gb}</div>
      <div><b>类型分布：</b>${_escHtml(kinds)}</div>`;
  } else {
    document.getElementById('fsStatBody').innerHTML = `
      <div><b>完整路径：</b><span style="word-break:break-all;">${_escHtml(d.path)}</span></div>
      <div><b>类型 / 扩展名：</b>${_escHtml(d.primary_kind)} (${_escHtml(d.ext)})</div>
      <div><b>文件大小：</b>${d.size_mb} MB (${(d.size_bytes || 0).toLocaleString()} B)</div>
      <div><b>拍摄/修改时间：</b>${_escHtml(d.capture_time)}${d.time_calibrated ? ' [目录校准]' : ''}</div>
      <div><b>星级评分：</b>${d.rating > 0 ? '★'.repeat(d.rating) : '未评分'}</div>
      <div><b>伴随 XMP：</b>${d.has_xmp ? '✅ 存在 .xmp' : '无'}</div>
      <div style="margin-top:6px;"><b>标签：</b>${(d.tags || []).map(t => `<span class="pill" style="margin:2px;">${_escHtml(t)}</span>`).join('') || '无'}</div>`;
  }
  document.getElementById('fsStatModal').classList.add('show');
  pushOverlayHistory('fs_stat');
}

function batchRenameSelected(){
  if(selectedFolderPaths.size === 1 && selectedIds.size === 0){
    openRenameFolderModal([...selectedFolderPaths][0]);
  } else if(selectedIds.size === 1 && selectedFolderPaths.size === 0){
    const id = [...selectedIds][0];
    openRenameFileModal(lastItems.find(x => x.id === id));
  }
}

/* ----- Unified Action Builder (100% Google Material Origami SVG Icons) ----- */
function _buildEntryActions(type, idx){
  if(type === 'folder'){
    const sf = browseSubfolders[idx];
    if(!sf) return null;
    return {
      title: sf.name,
      sub: `${sf.count.toLocaleString()} 项 · ${sf.path}`,
      iconId: 'ic-folder',
      actions: [
        {ico:'ic-folder', label:'打开文件夹', kbd:'Enter', fn:()=> navigateFolder(sf.path, true)},
        {ico:'ic-select-all', label: selectedFolderPaths.has(sf.path) ? '取消选中' : '多选勾选', fn:()=> toggleFolderSelection(idx)},
        {sep:true},
        {ico:'ic-edit', label:'重命名', kbd:'F2', fn:()=> openRenameFolderModal(sf.path)},
        {ico:'ic-cut', label:'剪切', kbd:'Ctrl+X', fn:()=> setClipboardEntries('cut', [], [sf.path])},
        {ico:'ic-copy', label:'复制', kbd:'Ctrl+C', fn:()=> setClipboardEntries('copy', [], [sf.path])},
        {ico:'ic-move', label:'移动到 / 复制到...', fn:()=> openFsMoveModal('move', [], [sf.path])},
        {sep:true},
        {ico:'ic-star', label:'收藏此目录', fn:()=> { const prev=browseFolderPath; browseFolderPath=sf.path; bookmarkBrowseFolder().finally(()=>{ browseFolderPath=prev; }); }},
        {ico:'ic-info', label:'属性详情', fn:()=> openEntryStatModal('folder', null, sf.path)},
        {sep:true},
        {ico:'ic-trash', label:'删除文件夹', kbd:'Del', danger:true, fn:()=> openFsDeleteModal([], [sf.path], sf.name)},
      ]
    };
  }
  if(type === 'file'){
    const it = lastItems[idx];
    if(!it) return null;
    return {
      title: it.filename,
      sub: `${it.size_mb} MB · ${it.capture_time}`,
      thumb: it.thumb_url,
      iconId: 'ic-note',
      actions: [
        {ico:'ic-open', label:'全屏预览', kbd:'Enter', fn:()=> openLightbox(idx)},
        {ico:'ic-download', label:'下载 / 打开原文件', fn:()=> window.open(it.file_url, '_blank')},
        {ico:'ic-select-all', label: selectedIds.has(it.id) ? '取消选中' : '多选勾选', fn:()=> toggleFileSelection(idx)},
        {sep:true},
        {ico:'ic-edit', label:'重命名（同步 .xmp）', kbd:'F2', fn:()=> openRenameFileModal(it)},
        {ico:'ic-cut', label:'剪切', kbd:'Ctrl+X', fn:()=> setClipboardEntries('cut', [it.id], [])},
        {ico:'ic-copy', label:'复制', kbd:'Ctrl+C', fn:()=> setClipboardEntries('copy', [it.id], [])},
        {ico:'ic-move', label:'移动到 / 复制到...', fn:()=> openFsMoveModal('move', [it.id], [])},
        {sep:true},
        {ico:'ic-info', label:'属性详情', fn:()=> openEntryStatModal('file', it.id, '')},
        {sep:true},
        {ico:'ic-trash', label:'删除文件', kbd:'Del', danger:true, fn:()=> openFsDeleteModal([it.id], [], it.filename)},
      ]
    };
  }
  /* Current directory background actions */
  const acts = [
    {ico:'ic-folder-plus', label:'新建文件夹', kbd:'Ctrl+Shift+N', fn:()=> openCreateFolderModal()},
    {ico:'ic-upload', label:'上传照片 / 文件', fn:()=> triggerFileUpload()},
    {ico:'ic-note', label:'新建文本 / 笔记', fn:()=> openCreateFileModal()},
  ];
  if(fsClipboard){
    acts.push({sep:true});
    acts.push({ico:'ic-paste', label:`粘贴 (${fsClipboard.asset_ids.length + fsClipboard.folder_paths.length} 项)`, kbd:'Ctrl+V', fn:()=> pasteClipboardHere()});
  }
  acts.push({sep:true});
  acts.push({ico:'ic-select-all', label:'全选当前目录', kbd:'Ctrl+A', fn:()=> selectAllInFolderView()});
  acts.push({ico:'ic-info', label:'当前目录属性', fn:()=> openEntryStatModal('folder', null, browseFolderPath)});
  acts.push({ico:'ic-refresh', label:'刷新当前目录', fn:()=> refreshCurrentFolder()});
  return {
    title: browseFolderPath ? (browseFolderPath.split('\\').pop() || browseFolderPath) : '当前目录',
    sub: browseFolderPath || '根目录',
    iconId: 'ic-folder',
    actions: acts,
  };
}

let _ctxMenuActions = [];
function closeContextMenu(){
  const m = document.getElementById('fsCtxMenu');
  if(m) m.classList.remove('show');
}
function openDesktopContextMenu(x, y, spec, anchorX, anchorY){
  closeMobileActionSheet();
  const menu = document.getElementById('fsCtxMenu');
  if(!menu || !spec) return;
  const wasOpen = menu.classList.contains('show');
  if(wasOpen) menu.classList.remove('show');
  _ctxMenuActions = [];
  menu.innerHTML = spec.actions.map(a => {
    if(a.sep) return '<div class="fs-ctx-sep"></div>';
    const ai = _ctxMenuActions.length;
    _ctxMenuActions.push(a.fn);
    const icoHtml = a.ico ? `<svg class="ico ico-sm"><use href="#${a.ico}"/></svg>` : '';
    return `<button class="fs-ctx-item ${a.danger ? 'danger' : ''}" onclick="runCtxAction(${ai})">
      <span style="display:inline-flex;align-items:center;gap:9px;">${icoHtml}${_escHtml(a.label)}</span>
      ${a.kbd ? `<span class="fs-ctx-kbd">${_escHtml(a.kbd)}</span>` : ''}
    </button>`;
  }).join('');
  const mw = menu.offsetWidth || 220, mh = menu.offsetHeight || 280;
  const lx = Math.min(window.innerWidth - mw - 10, Math.max(8, x));
  const ly = Math.min(window.innerHeight - mh - 10, Math.max(8, y));
  const ax = typeof anchorX === 'number' ? anchorX : x;
  const ay = typeof anchorY === 'number' ? anchorY : y;
  const originX = Math.max(0, Math.min(mw, Math.round(ax - lx)));
  const originY = Math.max(0, Math.min(mh, Math.round(ay - ly)));
  menu.style.left = lx + 'px';
  menu.style.top = ly + 'px';
  menu.style.transformOrigin = `${originX}px ${originY}px`;
  void menu.offsetWidth;
  menu.classList.add('show');
}
function runCtxAction(ai){
  const fn = _ctxMenuActions[ai];
  closeContextMenu();
  if(fn) fn();
}

let _sheetActions = [];
function closeMobileActionSheet(){
  const bd = document.getElementById('fsActionSheetBackdrop');
  const sh = document.getElementById('fsActionSheet');
  if(bd){
    bd.classList.remove('dragging');
    bd.style.opacity = '';
    bd.classList.remove('show');
  }
  if(sh) sh.style.transform = '';
}
function openMobileActionSheet(spec){
  closeContextMenu();
  const bd = document.getElementById('fsActionSheetBackdrop');
  const sh = document.getElementById('fsActionSheet');
  if(!bd || !sh || !spec) return;
  bd.classList.remove('dragging');
  bd.style.opacity = '';
  sh.style.transform = '';
  _sheetActions = [];
  const headThumb = spec.thumb
    ? `<img src="${spec.thumb}" style="width:44px;height:44px;border-radius:10px;object-fit:cover;flex-shrink:0;" />`
    : `<div style="width:44px;height:44px;border-radius:12px;background:var(--surface);border:1px solid var(--border);display:flex;align-items:center;justify-content:center;flex-shrink:0;"><svg class="ico" style="width:24px;height:24px;"><use href="#${spec.iconId || 'ic-folder'}"/></svg></div>`;
  const rowsHtml = spec.actions.filter(a => !a.sep).map(a => {
    const ai = _sheetActions.length;
    _sheetActions.push(a.fn);
    const icoHtml = a.ico ? `<svg class="ico" style="width:20px;height:20px;"><use href="#${a.ico}"/></svg>` : '';
    return `<button class="fs-sheet-row ${a.danger ? 'danger' : ''}" onclick="runSheetAction(${ai})">${icoHtml}<span>${_escHtml(a.label)}</span></button>`;
  }).join('');
  sh.innerHTML = `<div class="fs-sheet-handle"></div>
    <div class="fs-sheet-head">${headThumb}
      <div style="min-width:0;flex:1;">
        <div style="font-size:14.5px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${_escHtml(spec.title)}</div>
        <div style="font-size:11.5px;color:var(--text-sub);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;margin-top:2px;">${_escHtml(spec.sub || '')}</div>
      </div>
    </div>
    ${rowsHtml}`;
  sh.scrollTop = 0;
  void bd.offsetWidth;
  bd.classList.add('show');
  pushOverlayHistory('fs_sheet');
}
/* Vaul-Grade Bidirectional Touch Drag-to-Dismiss with Upward Rubber-Band Damping */
(function initActionSheetGesture(){
  const bd = document.getElementById('fsActionSheetBackdrop');
  const sh = document.getElementById('fsActionSheet');
  if(!bd || !sh) return;
  let active = false, locked = false;
  let startY = 0, lastY = 0, lastT = 0, curDy = 0, velocity = 0;

  sh.addEventListener('touchstart', (e) => {
    if(!bd.classList.contains('show') || e.touches.length !== 1) return;
    if(sh.scrollTop > 2) return;
    active = true; locked = false; curDy = 0; velocity = 0;
    startY = lastY = e.touches[0].clientY;
    lastT = performance.now();
  }, {passive: true});

  sh.addEventListener('touchmove', (e) => {
    if(!active || e.touches.length !== 1) return;
    const y = e.touches[0].clientY;
    const dy = y - startY;
    if(!locked){
      if(Math.abs(dy) < 5) return;
      if(dy < 0 && sh.scrollHeight > sh.clientHeight + 2){ active = false; return; }
      locked = true;
      bd.classList.add('dragging');
    }
    e.preventDefault();
    const now = performance.now();
    const dt = Math.max(8, now - lastT);
    velocity = (y - lastY) / dt;
    lastY = y; lastT = now;
    curDy = dy;
    if(dy >= 0){
      sh.style.transform = `translate3d(0, ${dy.toFixed(1)}px, 0)`;
      const h = Math.max(180, sh.offsetHeight || 320);
      bd.style.opacity = String(Math.max(0.12, 1 - dy / (h * 0.95)).toFixed(3));
    } else {
      /* Logarithmic upward rubber-band resistance (Vaul/iOS feel) */
      const damped = dy / (1 + Math.abs(dy) / 48);
      sh.style.transform = `translate3d(0, ${damped.toFixed(1)}px, 0)`;
      bd.style.opacity = '1';
    }
  }, {passive: false});

  const finishDrag = () => {
    if(!active) return;
    active = false;
    if(!locked) return;
    locked = false;
    const h = sh.offsetHeight || 320;
    const shouldClose = curDy > Math.min(95, h * 0.30) || (curDy > 24 && velocity > 0.35);
    bd.classList.remove('dragging');
    if(shouldClose){
      /* Release inline overrides after next frame so CSS drawer exit glides smoothly from current finger Y */
      bd.style.opacity = '';
      sh.style.transform = '';
      bd.classList.remove('show');
    } else {
      bd.style.opacity = '';
      sh.style.transform = '';
    }
  };
  sh.addEventListener('touchend', finishDrag, {passive: true});
  sh.addEventListener('touchcancel', finishDrag, {passive: true});
})();
function runSheetAction(ai){
  const fn = _sheetActions[ai];
  closeMobileActionSheet();
  if(fn) fn();
}

function openEntryContextMenu(ev, type, idx){
  if(browseMode !== 'folder') return;
  ev.preventDefault();
  ev.stopPropagation();
  const spec = _buildEntryActions(type, idx);
  if(_isMobileViewport()) openMobileActionSheet(spec);
  else openDesktopContextMenu(ev.clientX, ev.clientY, spec);
}
function openEntryActionUI(ev, type, idx){
  const spec = _buildEntryActions(type, idx);
  if(_isMobileViewport()){
    openMobileActionSheet(spec);
  } else {
    const rect = ev.currentTarget ? ev.currentTarget.getBoundingClientRect() : {left: ev.clientX, right: ev.clientX, bottom: ev.clientY};
    openDesktopContextMenu(rect.right - 220, rect.bottom + 6, spec, rect.right, rect.bottom);
  }
}
function openCurrentDirActions(ev){
  const spec = _buildEntryActions('bg', -1);
  if(_isMobileViewport()) openMobileActionSheet(spec);
  else openDesktopContextMenu(ev.clientX - 180, ev.clientY + 12, spec, ev.clientX, ev.clientY);
}
function openMobileCreateSheet(){
  openMobileActionSheet(_buildEntryActions('bg', -1));
}

/* ----- Mobile Long-Press (450ms + Haptic Feedback) ----- */
let _lpTimer = null;
let _lpStartX = 0, _lpStartY = 0;
let _longPressFired = false;
function startLongPress(ev, type, idx){
  if(browseMode !== 'folder' || !ev.touches || ev.touches.length !== 1) return;
  _lpStartX = ev.touches[0].clientX;
  _lpStartY = ev.touches[0].clientY;
  _longPressFired = false;
  clearTimeout(_lpTimer);
  _lpTimer = setTimeout(()=>{
    _longPressFired = true;
    try { if(navigator.vibrate) navigator.vibrate(15); } catch(e){}
    openMobileActionSheet(_buildEntryActions(type, idx));
  }, 450);
}
function cancelLongPress(ev){
  if(ev && ev.touches && ev.touches.length === 1){
    if(Math.hypot(ev.touches[0].clientX - _lpStartX, ev.touches[0].clientY - _lpStartY) < 12) return;
  }
  clearTimeout(_lpTimer);
}

/* ----- Desktop Internal Drag-to-Move & External OS Drag-to-Upload ----- */
let _dragPayload = null;
function onEntryDragStart(ev, type, idOrPath){
  if(browseMode !== 'folder' || !browseCanWrite) return;
  if(type === 'file'){
    const ids = selectedIds.has(idOrPath) ? [...selectedIds] : [idOrPath];
    const fps = selectedIds.has(idOrPath) ? [...selectedFolderPaths] : [];
    _dragPayload = {asset_ids: ids, folder_paths: fps};
  } else {
    const fps = selectedFolderPaths.has(idOrPath) ? [...selectedFolderPaths] : [idOrPath];
    const ids = selectedFolderPaths.has(idOrPath) ? [...selectedIds] : [];
    _dragPayload = {asset_ids: ids, folder_paths: fps};
  }
  ev.dataTransfer.effectAllowed = 'move';
  try { ev.dataTransfer.setData('text/plain', JSON.stringify(_dragPayload)); } catch(e){}
}
function onFolderDragOver(ev, el){
  if(!_dragPayload && !(ev.dataTransfer && ev.dataTransfer.types && ev.dataTransfer.types.includes('Files'))) return;
  ev.preventDefault();
  ev.dataTransfer.dropEffect = _dragPayload ? 'move' : 'copy';
  el.classList.add('drop-target-active');
}
function onFolderDragLeave(el){
  el.classList.remove('drop-target-active');
}
async function onFolderDrop(ev, el, destPath){
  ev.preventDefault();
  ev.stopPropagation();
  el.classList.remove('drop-target-active');
  document.getElementById('fsDropOverlay').classList.remove('show');
  if(ev.dataTransfer && ev.dataTransfer.files && ev.dataTransfer.files.length > 0 && !_dragPayload){
    uploadFilesToDir(ev.dataTransfer.files, destPath);
    return;
  }
  const payload = _dragPayload;
  _dragPayload = null;
  if(!payload || !destPath) return;
  const res = await fetch('/api/fs/transfer', {
    method:'POST', headers:{'Content-Type':'application/json'},
    body:JSON.stringify({
      mode: 'move', dest_dir: destPath,
      asset_ids: payload.asset_ids, folder_paths: payload.folder_paths,
      conflict: 'rename', space: currentSpace
    })
  });
  const data = await res.json();
  if(!res.ok){ showGlobalToast('拖拽移动失败：' + (data.detail || res.status)); return; }
  if(selectMode) toggleSelectMode(false);
  clearBrowseClientCache();
  await Promise.all([loadFolderBrowse(false, true), loadBookmarks()]);
  const cnt = (data.processed_files || 0) + (data.processed_folders || 0);
  showGlobalToast(`已移动 ${cnt} 项至「${destPath.split('\\').pop() || destPath}」`);
}

/* Global OS File Drop Zone + Canvas Right-Click + PC Keyboard Shortcuts */
(function initFolderDesktopInteractions(){
  let dragDepth = 0;
  document.addEventListener('click', () => closeContextMenu());
  document.addEventListener('dragend', () => { _dragPayload = null; });

  const mainStage = document.getElementById('mainStage');
  if(mainStage){
    mainStage.addEventListener('contextmenu', e => {
      if(browseMode !== 'folder' || !browseCanWrite) return;
      if(e.target.closest('.card, .folder-card, tr, .btn, .crumb-item, input, select')) return;
      e.preventDefault();
      openDesktopContextMenu(e.clientX, e.clientY, _buildEntryActions('bg', -1));
    });
  }

  window.addEventListener('dragenter', e => {
    if(browseMode !== 'folder' || !browseCanWrite || _dragPayload) return;
    if(e.dataTransfer && e.dataTransfer.types && e.dataTransfer.types.includes('Files')){
      dragDepth++;
      document.getElementById('fsDropTargetLabel').textContent = browseFolderPath;
      document.getElementById('fsDropOverlay').classList.add('show');
    }
  });
  window.addEventListener('dragover', e => {
    if(browseMode !== 'folder' || !browseCanWrite || _dragPayload) return;
    if(e.dataTransfer && e.dataTransfer.types && e.dataTransfer.types.includes('Files')){
      e.preventDefault();
      e.dataTransfer.dropEffect = 'copy';
    }
  });
  window.addEventListener('dragleave', () => {
    if(dragDepth > 0){
      dragDepth--;
      if(dragDepth === 0) document.getElementById('fsDropOverlay').classList.remove('show');
    }
  });
  window.addEventListener('drop', e => {
    dragDepth = 0;
    document.getElementById('fsDropOverlay').classList.remove('show');
    if(browseMode !== 'folder' || !browseCanWrite || _dragPayload) return;
    if(e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files.length > 0){
      e.preventDefault();
      uploadFilesToDir(e.dataTransfer.files, browseFolderPath);
    }
  });

  document.addEventListener('keydown', e => {
    if(browseMode !== 'folder' || lbIdx >= 0) return;
    if(document.querySelector('.modal.show, .cmp-root.show')) return;
    const tag = document.activeElement ? document.activeElement.tagName : '';
    if(tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
    const mod = e.ctrlKey || e.metaKey;

    if(e.key === 'Escape'){
      closeContextMenu(); closeMobileActionSheet();
      if(selectMode) toggleSelectMode(false);
    } else if(e.key === 'F2'){
      if(selectedIds.size + selectedFolderPaths.size === 1){
        e.preventDefault(); batchRenameSelected();
      }
    } else if(e.key === 'Delete'){
      if(selectedIds.size + selectedFolderPaths.size > 0){
        e.preventDefault(); openDeleteModalFromSelection();
      }
    } else if(mod && e.key.toLowerCase() === 'a'){
      e.preventDefault(); selectAllInFolderView();
    } else if(mod && e.key.toLowerCase() === 'c'){
      if(selectedIds.size + selectedFolderPaths.size > 0){
        e.preventDefault(); setClipboardFromSelection('copy');
      }
    } else if(mod && e.key.toLowerCase() === 'x'){
      if(selectedIds.size + selectedFolderPaths.size > 0){
        e.preventDefault(); setClipboardFromSelection('cut');
      }
    } else if(mod && e.key.toLowerCase() === 'v'){
      if(fsClipboard && browseCanWrite){
        e.preventDefault(); pasteClipboardHere();
      }
    } else if(mod && e.shiftKey && e.key.toLowerCase() === 'n'){
      if(browseCanWrite){ e.preventDefault(); openCreateFolderModal(); }
    } else if((e.key === 'Backspace' || (e.altKey && e.key === 'ArrowUp')) && browseBreadcrumbs.length > 1){
      e.preventDefault(); navigateFolder(browseParentDir, true);
    }
  });
})();

function selectAllInFolderView(){
  if(!selectMode) toggleSelectMode(true);
  browseSubfolders.forEach((sf, i) => { selectedFolderPaths.add(sf.path); patchFolderSelectionInDom(i, true); });
  lastItems.forEach((it, i) => { selectedIds.add(it.id); patchFileSelectionInDom(i, true); });
  updateSelCount();
}

/* ================= MOBILE GESTURE BACK INTERCEPTION (HISTORY ROUTER) ================= */
let _ignoreNextPop = false;
function pushOverlayHistory(name){
  try { history.pushState({mhOverlay: name}, ''); } catch(e){}
}
window.addEventListener('popstate', () => {
  if(_ignoreNextPop){ _ignoreNextPop = false; return; }
  if(document.getElementById('fsActionSheetBackdrop').classList.contains('show')){ closeMobileActionSheet(); return; }
  if(document.getElementById('fsPromptModal').classList.contains('show')){ closeFsPromptModal(); return; }
  if(document.getElementById('fsMoveModal').classList.contains('show')){ closeFsMoveModal(); return; }
  if(document.getElementById('fsDeleteModal').classList.contains('show')){ closeFsDeleteModal(); return; }
  if(document.getElementById('fsStatModal').classList.contains('show')){ document.getElementById('fsStatModal').classList.remove('show'); return; }
  if(document.getElementById('ssModal').classList.contains('show')){ closeSsModal(); return; }
  if(document.getElementById('compareView').classList.contains('show')){ closeCompareView(true); return; }
  if(lbIdx >= 0){
    if(lbSheetOpen){ toggleLbSheet(); pushOverlayHistory('lightbox'); return; }
    closeLightbox(true);
    return;
  }
  if(document.getElementById('cullModal').classList.contains('show')){ closeCullModal(); return; }
  if(document.getElementById('folderModal').classList.contains('show')){ closeFolderModal(); return; }
  if(document.getElementById('themeModal').classList.contains('show')){ document.getElementById('themeModal').classList.remove('show'); return; }
  if(document.getElementById('qrModal').classList.contains('show')){ document.getElementById('qrModal').classList.remove('show'); return; }
  if(browseMode === 'folder' && browseBreadcrumbs.length > 1){
    const parent = browseBreadcrumbs[browseBreadcrumbs.length - 2];
    navigateFolder(parent.path, false);
  }
});

/* ================= SEAMLESS 120Hz INFINITE SCROLL ================= */
if('IntersectionObserver' in window){
  const loadMoreObserver = new IntersectionObserver(entries => {
    if(entries.some(e => e.isIntersecting) && lastItems.length < currentTotal && !isLoadingMore){
      loadMore();
    }
  }, {rootMargin: '900px 0px'});
  loadMoreObserver.observe(document.getElementById('loadMoreWrap'));
}

/* ================= BOOT ================= */
if('serviceWorker' in navigator){
  navigator.serviceWorker.register('/sw.js').catch(()=>{});
}
if(window.innerWidth < 960){
  document.getElementById('sidebar').classList.add('mobile-collapsed');
}
refreshInfo().then(()=>{
  if(defaultShootFolder) selectedFolders.add(defaultShootFolder);
  renderActiveFolders();
  loadBookmarks();
  loadTags();
  loadAssets(false);
});
</script>
</body>
</html>
"""


if __name__ == "__main__":
    if sys.stdout is None or sys.stderr is None:
        log_path = DB_PATH.parent / "mediahub_server.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_stream = open(log_path, "a", encoding="utf-8", buffering=1)
        if sys.stdout is None:
            sys.stdout = log_stream
        if sys.stderr is None:
            sys.stderr = log_stream
    lan_ip = get_lan_ip()
    print(f"Hikawa MediaHub v1.1.0 listening on http://{lan_ip}:{SERVER_PORT} (local: http://127.0.0.1:{SERVER_PORT})")
    uvicorn.run(app, host=APP_CFG.get("host", "0.0.0.0"), port=SERVER_PORT, log_level="warning", use_colors=False)
