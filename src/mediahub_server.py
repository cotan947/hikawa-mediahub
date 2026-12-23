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

import asyncio
import hashlib
import io
import json
import mimetypes
import os
import queue as std_queue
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
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from PIL import Image, ImageOps
from pydantic import BaseModel

import fs_manager as fs_mod
from agent_ops import (
    commit_agent_plan,
    create_agent_plan,
    ensure_agent_schema,
    list_agent_transactions,
    log_mcp_audit,
    render_contact_sheet_b64,
    undo_agent_transaction,
)
from auth_manager import (
    AUTH_COOKIE_NAME,
    PUBLIC_EXEMPT_PATHS,
    create_direct_token,
    create_pair_code,
    ensure_auth_schema,
    extract_token_from_headers_and_cookies,
    is_localhost_client,
    list_devices,
    redeem_pair_code,
    revoke_device,
    verify_token,
)
from config_manager import (
    CONFIG_PATH,
    detect_lan_ip,
    get_configured_roots,
    get_libraries,
    get_private_space_ids,
    load_config,
    normalize_libraries,
    normalize_win_path,
    sanitize_library_id,
    save_config,
    sync_legacy_from_libraries,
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
from image_pipeline import HAS_PYVIPS, render_fast_preview_jpeg
from preview_engine import (
    PreviewCacheGC,
    PreviewWarmPool,
    build_raw_preview_fast,
    extract_raw_embedded_jpeg_fast,
)
from smb_manager import (
    detect_mapped_smb_drives,
    mount_smb_share,
    scan_lan_smb_hosts,
)
from stack_manager import (
    backfill_stems_and_stacks_batched,
    compute_stem_key,
    ensure_stack_columns_and_indexes,
    fetch_burst_map_for_items,
    fetch_pair_map_for_items,
    get_burst_members,
    get_stack_partners,
    manual_create_stack,
    manual_unstack,
    recompute_stack_for_dirs,
    repair_all_stacks,
    set_burst_cover,
    sync_burst_rollups_for_assets,
)
from smart_scraper import SmartScraperEngine, ensure_scraper_schema
from tether_ingest import TETHER_MANAGER
from volume_manager import (
    add_extra_volume,
    detect_import_sources,
    ensure_volume_and_ingest_schema,
    execute_ingest_session,
    list_volumes,
    match_client_local_to_library,
    remove_extra_volume,
    scan_ingest_source,
    sync_volumes_and_space_triggers,
)

app = FastAPI(title="Hikawa MediaHub", version="1.2.0")


class SelectiveGZipMiddleware:
    """P1-12: Bypass GZip compression on SSE event streams so tether updates flush immediately."""

    def __init__(self, app_inner: Any, minimum_size: int = 500) -> None:
        self.app_inner = app_inner
        self.gzip_app = GZipMiddleware(app_inner, minimum_size=minimum_size)

    async def __call__(self, scope: Dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "http":
            p = scope.get("path", "")
            if p.startswith("/api/tether/stream") or p.startswith("/api/scraper/stream"):
                await self.app_inner(scope, receive, send)
                return
        await self.gzip_app(scope, receive, send)


app.add_middleware(SelectiveGZipMiddleware, minimum_size=500)


@app.middleware("http")
async def device_auth_middleware(request: Request, call_next: Any) -> Response:
    """
    P0-2: Enforce device-token authentication based on APP_CFG['auth_mode'] ('off' | 'write_only' | 'all').
    Localhost (127.0.0.1 / ::1) is always trusted. Also guards /api/agent/* against cross-site browser Origin.
    """
    path = request.url.path
    method = request.method.upper()
    client_host = request.client.host if request.client else ""

    if "SMART_SCRAPER" in globals() and not path.startswith("/api/scraper/"):
        SMART_SCRAPER.note_user_activity(
            heavy_io=path.startswith(("/preview/", "/original-view/", "/api/browse", "/api/assets", "/file/"))
        )

    if path.startswith("/api/agent/"):
        origin = (request.headers.get("origin") or "").strip()
        if origin and not (
            origin.startswith("http://127.0.0.1")
            or origin.startswith("http://localhost")
            or origin.startswith(f"http://{get_lan_ip()}")
            or (P2P_VIRTUAL_IP and origin.startswith(f"http://{P2P_VIRTUAL_IP}"))
        ):
            return JSONResponse(status_code=403, content={"detail": "Cross-origin access to /api/agent/* is forbidden"})

    if is_localhost_client(client_host):
        return await call_next(request)

    mode = str(APP_CFG.get("auth_mode", "write_only")).lower()
    if mode == "off":
        return await call_next(request)

    if path in PUBLIC_EXEMPT_PATHS:
        return await call_next(request)

    is_write = method in ("POST", "PUT", "DELETE", "PATCH")
    needs_auth = (mode == "all") or (mode == "write_only" and is_write)
    if not needs_auth:
        return await call_next(request)

    raw_tok = extract_token_from_headers_and_cookies(
        request.headers.get("authorization", ""),
        request.cookies.get(AUTH_COOKIE_NAME, ""),
    )
    dev = verify_token(get_conn(), raw_tok) if raw_tok else None
    if not dev:
        return JSONResponse(
            status_code=401,
            content={
                "detail": "Device pairing required for this operation. Pair via QR code on localhost (🔐).",
                "auth_required": True,
                "auth_mode": mode,
            },
        )
    request.state.device = dev
    return await call_next(request)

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
    if "SMART_SCRAPER" in globals() and getattr(SMART_SCRAPER, "_started", False):
        SMART_SCRAPER.refresh_local_watchers()
    return APP_CFG
BOOKMARKS_FILE = DB_PATH.parent / "bookmarks.json"
PREVIEW_DIR = DB_PATH.parent / "previews"
PREVIEW_DIR.mkdir(parents=True, exist_ok=True)

init_db().close()


def get_conn() -> sqlite3.Connection:
    """Return persistent thread-local pooled SQLite connection (hot 128MB page cache)."""
    return POOL.get_conn(DB_PATH)


def sync_space_triggers_and_rows(existing_conn: Optional[sqlite3.Connection] = None) -> None:
    """Synchronize SQLite volumes, longest-prefix space triggers, and volume_id assignments (P0-5)."""
    conn = existing_conn or get_conn()
    ensure_stack_columns_and_indexes(conn)
    sync_volumes_and_space_triggers(conn, APP_CFG, recompute_existing_rows=True)


def ensure_db_optimizations() -> None:
    """Ensure v1.1 + v1.2 schema, volumes triggers, covering indexes, auth/agent tables, and FTS5 exist."""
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
    v12_changed = ensure_stack_columns_and_indexes(conn)
    ensure_scraper_schema(conn)
    ensure_auth_schema(conn)
    ensure_volume_and_ingest_schema(conn)
    ensure_agent_schema(conn)
    sync_volumes_and_space_triggers(conn, APP_CFG, recompute_existing_rows=(changed or v12_changed))
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_time ON assets(space, capture_time DESC, filename ASC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_size ON assets(space, size_bytes DESC, filename ASC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_rating ON assets(space, rating DESC, capture_time DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_assets_space_dir ON assets(space, dir_norm, capture_time DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_asset_tags_tag_asset ON asset_tags(tag, asset_id)")
    conn.commit()
    ensure_v11_db_optimizations(DB_PATH, sync_fts=False)
    total_cnt = int(conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0])
    if total_cnt <= 5000:
        backfill_stems_and_stacks_batched(conn, batch_size=5000)
    else:
        def _bg_stack_backfill() -> None:
            try:
                backfill_stems_and_stacks_batched(get_conn(), batch_size=5000)
                invalidate_caches(spaces_only=True)
            except Exception:
                pass
        threading.Thread(target=_bg_stack_backfill, daemon=True, name="MediaHub_StackBackfill").start()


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


def _get_libraries() -> List[Dict[str, Any]]:
    return get_libraries(APP_CFG)


def _resolve_space_id(space: str) -> str:
    libs = _get_libraries()
    ids = {l["id"] for l in libs}
    sp = (space or "").strip()
    if sp in ids:
        return sp
    return libs[0]["id"] if libs else "shoot"


def _get_library_def(space_id: str) -> Dict[str, Any]:
    libs = _get_libraries()
    for l in libs:
        if l["id"] == space_id:
            return l
    return libs[0] if libs else {"id": "shoot", "name": "拍摄库", "icon": "camera", "color": "accent", "roots": [], "default_folder": "", "is_private": False}


def _get_library_single_root(space_id: str) -> str:
    """Return the single root prefix when a library has exactly 1 root; otherwise '' for multi-root libraries."""
    lib = _get_library_def(space_id)
    roots = lib.get("roots") or []
    if len(roots) == 1:
        return normalize_win_path(str(roots[0]))
    if space_id == "shoot" and SHOOT_PREFIX:
        return SHOOT_PREFIX
    return ""


def _make_in_root_fn(root_prefix: str):
    if not root_prefix:
        return lambda _p: True
    low = root_prefix.replace("/", "\\").rstrip("\\").lower()
    return lambda p: p.replace("/", "\\").lower().startswith(low)


def _enrich_libraries_payload(counts: Dict[str, int]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for lib in _get_libraries():
        roots = lib.get("roots") or []
        single_root = roots[0] if len(roots) == 1 else ""
        online_any = False
        for r in roots:
            try:
                if Path(r).exists():
                    online_any = True
                    break
            except Exception:
                pass
        out.append(
            {
                "id": lib["id"],
                "name": lib["name"],
                "icon": lib["icon"],
                "color": lib["color"],
                "roots": roots,
                "single_root": single_root,
                "default_folder": lib.get("default_folder") or single_root,
                "is_private": bool(lib.get("is_private", False)),
                "asset_count": int(counts.get(lib["id"], 0)),
                "online": online_any if roots else False,
            }
        )
    return out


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
    counts: Dict[str, int] = {"shoot": 0, "private": 0}
    for lib in _get_libraries():
        counts.setdefault(lib["id"], 0)
    for r in rows:
        if r[0]:
            counts[str(r[0])] = int(r[1])
    with _CACHE_LOCK:
        _INFO_CACHE = counts
    return counts


def _compute_folders_for_space(space: str) -> List[Dict[str, Any]]:
    conn = get_conn()
    clean_sp = _resolve_space_id(space)
    single_root = _get_library_single_root(clean_sp)
    return FOLDER_TREE.get_flat_folders(conn, clean_sp, single_root, _make_in_root_fn(single_root))


def _compute_tags(space: str, folders: List[str], stack_pairs: bool = True) -> Dict[str, Any]:
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    cache_key = (space, norm_folders, bool(stack_pairs))
    cached = _TAG_CACHE.get(cache_key)
    if cached is not None:
        return cached

    clauses = ["a.space = ?"]
    params: List[Any] = [space]
    if stack_pairs:
        clauses.append("a.stack_hidden = 0")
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
    """Pre-warm base caches for ALL configured libraries so switching tabs is < 1ms."""
    try:
        _compute_info_counts()
        for lib in _get_libraries():
            lid = lib["id"]
            _compute_folders_for_space(lid)
            def_f = lib.get("default_folder") or ""
            if def_f:
                _compute_tags(lid, [def_f])
            _compute_tags(lid, [])
    except Exception:
        pass


ensure_db_optimizations()
threading.Thread(target=_warmup_caches, daemon=True).start()


def _get_scraper_roots() -> List[Tuple[str, str]]:
    out: List[Tuple[str, str]] = []
    seen = set()
    for lib in _get_libraries():
        lid = lib["id"]
        for r in (lib.get("roots") or []):
            nr = normalize_win_path(str(r))
            if nr and nr.lower() not in seen:
                seen.add(nr.lower())
                out.append((lid, nr))
    for v in (APP_CFG.get("extra_volumes") or []):
        if isinstance(v, dict):
            nr = normalize_win_path(str(v.get("root_path") or ""))
            sp = _resolve_space_id(str(v.get("space") or "shoot"))
            if nr and nr.lower() not in seen:
                seen.add(nr.lower())
                out.append((sp, nr))
    return out


def _on_scraper_delta(delta: Dict[str, Any]) -> None:
    invalidate_caches(spaces_only=False, clear_disk_subdirs=True, space=delta.get("space"))


SMART_SCRAPER = SmartScraperEngine(
    db_path=DB_PATH,
    get_roots_fn=_get_scraper_roots,
    on_delta_fn=_on_scraper_delta,
    initial_cfg=APP_CFG.get("smart_scraper"),
)


@app.on_event("startup")
def _on_app_startup() -> None:
    if os.environ.get("HIKAWA_DISABLE_BG_SCRAPER", "") != "1":
        SMART_SCRAPER.start()
        threading.Thread(target=PREVIEW_GC.run_gc_now, daemon=True, name="mh-preview-gc-boot").start()


@app.on_event("shutdown")
def _on_app_shutdown() -> None:
    SMART_SCRAPER.stop()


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
    sync_pair: bool = False


class TransferEntriesRequest(BaseModel):
    mode: str  # "move" | "copy"
    dest_dir: str
    asset_ids: List[int] = []
    folder_paths: List[str] = []
    conflict: str = "rename"  # "rename" | "overwrite" | "skip"
    space: str = "shoot"
    sync_pair: bool = False


class DeleteEntriesRequest(BaseModel):
    asset_ids: List[int] = []
    folder_paths: List[str] = []
    permanent: bool = False
    space: str = "shoot"
    sync_pair: bool = False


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
    color_label: Optional[str] = None
    cull_group: Optional[str] = None
    apply_to_stack: bool = False
    sync_pair: bool = True


class CullCheckpointRequest(BaseModel):
    space: str = "shoot"
    dir_path: str = ""
    asset_id: int
    burst_group_id: str = ""
    note: str = ""
    is_pinned: bool = False


VALID_COLOR_LABELS = {"red", "yellow", "green", "blue", "purple"}
COLOR_TAG_NAMES = {"red": "Red", "yellow": "Yellow", "green": "Green", "blue": "Blue", "purple": "Purple"}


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

    clean_space = _resolve_space_id(space)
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
def api_info(request: Request) -> Dict[str, Any]:
    ip = get_lan_ip()
    counts = _compute_info_counts()
    client_host = request.client.host if request.client else ""
    raw_tok = extract_token_from_headers_and_cookies(
        request.headers.get("authorization", ""),
        request.cookies.get(AUTH_COOKIE_NAME, ""),
    )
    dev = verify_token(get_conn(), raw_tok) if raw_tok else None
    libs_payload = _enrich_libraries_payload(counts)
    return {
        "version": "1.2.0",
        "lan_ip": ip,
        "url": f"http://{ip}:{SERVER_PORT}",
        "p2p_ip": P2P_VIRTUAL_IP,
        "p2p_url": f"http://{P2P_VIRTUAL_IP}:{SERVER_PORT}" if P2P_VIRTUAL_IP else "",
        "shoot_prefix": SHOOT_PREFIX,
        "default_shoot_folder": DEFAULT_SHOOT_FOLDER,
        "private_roots": APP_CFG.get("private_roots", []),
        "libraries": libs_payload,
        "configured": bool(any(l.get("roots") for l in libs_payload) or SHOOT_PREFIX or APP_CFG.get("private_roots")),
        "shoot_assets": counts.get("shoot", 0),
        "private_assets": counts.get("private", 0),
        "db_path": str(DB_PATH),
        "fts_ready": is_fts_ready(),
        "auth_mode": APP_CFG.get("auth_mode", "write_only"),
        "is_localhost": is_localhost_client(client_host),
        "paired_device": dev["device_name"] if dev else "",
        "mcp_enabled": bool(APP_CFG.get("mcp_enabled", False)),
        "mcp_allow_private": bool(APP_CFG.get("mcp_allow_private", False)),
        "ui_stack_pairs_default": bool(APP_CFG.get("ui_stack_pairs_default", True)),
        "tether_running": bool(TETHER_MANAGER.status().get("running", False)),
        "has_pyvips": HAS_PYVIPS,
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


class LibraryUpsertRequest(BaseModel):
    id: str = ""
    name: str
    icon: str = "folder"
    color: str = "accent"
    roots: List[str] = []
    default_folder: str = ""
    is_private: bool = False
    trigger_scan: bool = False


class LibraryReorderRequest(BaseModel):
    ids: List[str]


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
    if res.get("ok") and req.assign_as:
        cfg = load_config()
        root_p = res["root_path"]
        libs = normalize_libraries(cfg)
        target_lib = next((l for l in libs if l["id"] == req.assign_as), None)
        if target_lib is not None:
            if root_p not in target_lib["roots"]:
                if target_lib["id"] == "shoot" and not target_lib["roots"]:
                    target_lib["roots"] = [root_p]
                    if not target_lib.get("default_folder"):
                        target_lib["default_folder"] = root_p
                else:
                    target_lib["roots"].append(root_p)
            cfg["libraries"] = libs
            sync_legacy_from_libraries(cfg)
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
    libs = normalize_libraries(cfg)
    for l in libs:
        if l["id"] == "shoot":
            l["roots"] = [cfg["shoot_root"]] if cfg["shoot_root"] else []
            l["default_folder"] = cfg["default_shoot_folder"]
        elif l["id"] == "private":
            l["roots"] = list(cfg["private_roots"])
    cfg["libraries"] = libs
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


def _trigger_bg_scan_roots(roots_to_scan: List[str]) -> bool:
    valid = [r for r in roots_to_scan if r and Path(r).exists()]
    if not valid:
        return False

    def _bg_scan() -> None:
        for r in valid:
            try:
                scan_directory(Path(r), write_xmp=True, make_thumbs=True, max_files=0)
            except Exception:
                pass
        invalidate_caches(spaces_only=False)
        _warmup_caches()

    threading.Thread(target=_bg_scan, daemon=True).start()
    return True


@app.get("/api/libraries")
def api_list_libraries() -> Dict[str, Any]:
    counts = _compute_info_counts()
    return {"libraries": _enrich_libraries_payload(counts)}


@app.post("/api/libraries")
def api_create_library(req: LibraryUpsertRequest) -> Dict[str, Any]:
    name = (req.name or "").strip()[:32]
    if not name:
        raise HTTPException(status_code=400, detail="Library name cannot be empty")
    cfg = load_config()
    libs = normalize_libraries(cfg)
    existing_ids = {l["id"] for l in libs}
    new_id = sanitize_library_id(req.id or name, existing_ids)
    clean_roots = [normalize_win_path(x) for x in req.roots if str(x).strip()]
    clean_def = normalize_win_path(req.default_folder) if req.default_folder.strip() else ""
    entry = {
        "id": new_id,
        "name": name,
        "icon": req.icon or "folder",
        "color": req.color or ("priv" if req.is_private else "accent"),
        "roots": clean_roots,
        "default_folder": clean_def,
        "is_private": bool(req.is_private),
    }
    libs.append(entry)
    cfg["libraries"] = libs
    sync_legacy_from_libraries(cfg)
    save_config(cfg)
    reload_runtime_config(recompute_db_spaces=True)
    scan_started = _trigger_bg_scan_roots(clean_roots) if req.trigger_scan else False
    counts = _compute_info_counts()
    return {
        "ok": True,
        "library": next((l for l in _enrich_libraries_payload(counts) if l["id"] == new_id), entry),
        "libraries": _enrich_libraries_payload(counts),
        "scan_started": scan_started,
    }


@app.put("/api/libraries/{lib_id}")
def api_update_library(lib_id: str, req: LibraryUpsertRequest) -> Dict[str, Any]:
    name = (req.name or "").strip()[:32]
    if not name:
        raise HTTPException(status_code=400, detail="Library name cannot be empty")
    cfg = load_config()
    libs = normalize_libraries(cfg)
    target = next((l for l in libs if l["id"] == lib_id), None)
    if target is None:
        raise HTTPException(status_code=404, detail=f"Library '{lib_id}' not found")
    clean_roots = [normalize_win_path(x) for x in req.roots if str(x).strip()]
    clean_def = normalize_win_path(req.default_folder) if req.default_folder.strip() else ""
    target["name"] = name
    target["icon"] = req.icon or target.get("icon", "folder")
    target["color"] = req.color or target.get("color", "accent")
    target["roots"] = clean_roots
    target["default_folder"] = clean_def
    target["is_private"] = bool(req.is_private)
    cfg["libraries"] = libs
    sync_legacy_from_libraries(cfg)
    save_config(cfg)
    reload_runtime_config(recompute_db_spaces=True)
    scan_started = _trigger_bg_scan_roots(clean_roots) if req.trigger_scan else False
    counts = _compute_info_counts()
    return {
        "ok": True,
        "library": next((l for l in _enrich_libraries_payload(counts) if l["id"] == lib_id), target),
        "libraries": _enrich_libraries_payload(counts),
        "scan_started": scan_started,
    }


@app.delete("/api/libraries/{lib_id}")
def api_delete_library(lib_id: str, purge_index: bool = Query(default=True)) -> Dict[str, Any]:
    """Delete a library configuration (NEVER touches real files on disk)."""
    cfg = load_config()
    libs = normalize_libraries(cfg)
    if len(libs) <= 1:
        raise HTTPException(status_code=400, detail="Cannot delete the last remaining library")
    if not any(l["id"] == lib_id for l in libs):
        raise HTTPException(status_code=404, detail=f"Library '{lib_id}' not found")

    libs = [l for l in libs if l["id"] != lib_id]
    cfg["libraries"] = libs
    fallback_id = libs[0]["id"]
    for ev in cfg.get("extra_volumes", []):
        if isinstance(ev, dict) and ev.get("space") == lib_id:
            ev["space"] = fallback_id
    sync_legacy_from_libraries(cfg)
    save_config(cfg)

    removed_rows = 0
    if purge_index:
        conn = get_conn()
        cur = conn.execute("DELETE FROM assets WHERE space = ?", (lib_id,))
        removed_rows = int(cur.rowcount or 0)
        conn.commit()
    bms = [b for b in _load_bookmarks_file() if b.get("space") != lib_id]
    _save_bookmarks_file(bms)

    reload_runtime_config(recompute_db_spaces=True)
    counts = _compute_info_counts()
    return {
        "ok": True,
        "deleted": lib_id,
        "purged_index_rows": removed_rows,
        "libraries": _enrich_libraries_payload(counts),
    }


@app.post("/api/libraries/reorder")
def api_reorder_libraries(req: LibraryReorderRequest) -> Dict[str, Any]:
    cfg = load_config()
    libs = normalize_libraries(cfg)
    by_id = {l["id"]: l for l in libs}
    ordered: List[Dict[str, Any]] = []
    seen = set()
    for lid in req.ids:
        if lid in by_id and lid not in seen:
            ordered.append(by_id[lid])
            seen.add(lid)
    for l in libs:
        if l["id"] not in seen:
            ordered.append(l)
    cfg["libraries"] = ordered
    sync_legacy_from_libraries(cfg)
    save_config(cfg)
    reload_runtime_config(recompute_db_spaces=False)
    counts = _compute_info_counts()
    return {"ok": True, "libraries": _enrich_libraries_payload(counts)}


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
                "color_label": str(r[13] or "") if len(r) > 13 else "",
                "cull_group": str(r[14] or "") if len(r) > 14 else "",
                "stack_color_label": str(r[15] or "") if len(r) > 15 else "",
            }
        )
    return items


def _build_cursor_clause(sort: str, cursor: str, use_stack_max_rating: bool = False) -> Tuple[Optional[str], List[Any]]:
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
        if sort == "rating_desc":
            if use_stack_max_rating and len(parts) == 4:
                return "(a.stack_max_rating, a.rating, a.capture_time, a.id) < (?, ?, ?, ?)", [int(parts[0]), int(parts[1]), parts[2], int(parts[3])]
            if len(parts) == 3:
                return "(a.rating, a.capture_time, a.id) < (?, ?, ?)", [int(parts[0]), parts[1], int(parts[2])]
    except ValueError:
        return None, []
    return None, []


def _encode_next_cursor(sort: str, rows: List[Any], limit: int, use_stack_max_rating: bool = False) -> Optional[str]:
    if len(rows) < limit:
        return None
    last = rows[-1]
    if sort in ("time_desc", "time_asc"):
        return f"{last[7]}|{last[0]}"
    if sort in ("size_desc", "size_asc"):
        return f"{last[6]}|{last[0]}"
    if sort == "rating_desc":
        if use_stack_max_rating and len(last) > 12:
            return f"{last[12]}|{last[9]}|{last[7]}|{last[0]}"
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
    stack_pairs: bool = Query(default=True),
) -> Response:
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    return make_cached_json_response(
        request,
        ("tags", space, norm_folders, bool(stack_pairs)),
        lambda: _compute_tags(space, list(norm_folders), stack_pairs=bool(stack_pairs)),
    )


def _natural_folder_key(name: str) -> List[Any]:
    return [int(tok) if tok.isdigit() else tok.lower() for tok in re.split(r"(\d+)", name)]


def _resolve_stack_query_mode(
    stack_pairs: bool,
    stack_bursts: bool,
    stack_mode: str,
    has_content_filter: bool,
    include_tags: Optional[List[str]] = None,
) -> Tuple[str, bool, bool, bool]:
    """
    Resolve Smart Stacking 2.0 SQL visibility flags:
      returns (clean_mode, hide_pairs, hide_bursts, burst_penetrated)
    - `smart` (default): collapses pairs & bursts during normal browsing, but AUTOMATICALLY
      penetrates burst stacks when filtering by rating/tags/search so every matching inner
      frame surfaces directly! Also penetrates RAW pairs if user explicitly filters RAW.
    - `strict`: strictly hides collapsed burst members even under filters.
    - `flat`: expands all pairs and bursts into individual cards.
    """
    sm = (stack_mode or "smart").strip().lower()
    if sm not in ("smart", "strict", "flat"):
        sm = "smart"
    if sm == "flat":
        return sm, False, False, False
    if sm == "strict":
        return sm, bool(stack_pairs), bool(stack_bursts), False
    # Smart mode
    inc_low = [t.lower() for t in (include_tags or [])]
    wants_raw = any("raw" in t or t.startswith("format/.arw") or t.startswith("format/.raf") for t in inc_low)
    hide_pairs = bool(stack_pairs) and not wants_raw
    burst_penetrated = bool(stack_bursts and has_content_filter)
    hide_bursts = bool(stack_bursts and not has_content_filter)
    return sm, hide_pairs, hide_bursts, burst_penetrated


def _enrich_stacked_items(
    conn: sqlite3.Connection,
    items: List[Dict[str, Any]],
    stack_pairs: bool,
    stack_bursts: bool = False,
    burst_penetrated: bool = False,
) -> List[Dict[str, Any]]:
    if not items:
        return items
    if stack_pairs:
        pmap = fetch_pair_map_for_items(conn, items)
        if pmap:
            for it in items:
                sk = compute_stem_key(it.get("dir_path", ""), it.get("filename", ""), it.get("ext", ""))
                partner = pmap.get(sk)
                if partner:
                    it["pair_raw_id"] = partner["raw_id"]
                    it["pair_raw_ext"] = partner["raw_ext"]
                    it["pair_raw_filename"] = partner["raw_filename"]
                    it["pair_raw_size_mb"] = partner["raw_size_mb"]
                    it["pair_raw_url"] = f"/file/{partner['raw_id']}"
                    it["pair_count"] = 2
                    if partner["raw_rating"] > int(it.get("rating") or 0):
                        it["rating"] = partner["raw_rating"]
                    try:
                        raw_tags = json.loads(partner["raw_tags_json"])
                        if raw_tags:
                            it["tags"] = sorted(set(it.get("tags") or []) | set(raw_tags))
                    except Exception:
                        pass
    if stack_bursts or burst_penetrated:
        bmap = fetch_burst_map_for_items(conn, items)
        if bmap:
            for it in items:
                binfo = bmap.get(int(it["id"]))
                if binfo:
                    it["burst_group_id"] = binfo["burst_group_id"]
                    it["burst_count"] = binfo["burst_count"]
                    it["burst_thumbs"] = binfo["burst_thumbs"]
                    it["stack_max_rating"] = binfo["stack_max_rating"]
                    it["stack_rated_count"] = binfo["stack_rated_count"]
                    it["stack_manual"] = binfo["stack_manual"]
                    it["cover_pinned"] = binfo["cover_pinned"]
                    it["stack_color_label"] = binfo.get("stack_color_label", it.get("stack_color_label", ""))
                    it["burst_pos"] = binfo["burst_pos"]
                    it["burst_penetrated"] = bool(burst_penetrated)
    return items


@app.get("/api/browse")
def api_browse(
    request: Request,
    space: str = Query(default="shoot"),
    dir: str = Query(default=""),
    q: str = Query(default=""),
    recursive: bool = Query(default=False),
    kind: str = Query(default=""),
    min_rating: int = Query(default=0),
    color: str = Query(default=""),
    cull_group: str = Query(default=""),
    sort: str = Query(default="time_desc"),
    limit: int = Query(default=150, le=500),
    offset: int = Query(default=0, ge=0),
    cursor: str = Query(default=""),
    stack_pairs: bool = Query(default=False),
    stack_bursts: bool = Query(default=False),
    stack_mode: str = Query(default="smart"),
) -> Response:
    """
    v1.2 High-Speed Physical Folder Browser:
      - O(1) RAM folder graph & single-query precomputed covers (zero N+1 queries)
      - Live empty-folder merging via cached os.scandir()
      - Instant current-folder & recursive subtree search powered by FTS5 trigram
      - Smart Stacking 2.0 (RAW+JPG pairs + filter-penetrating bursts + color/group filters)
      - L0 Viewport Instant Scraper Hook (<0.5ms directory mtime check)
    """
    clean_space = _resolve_space_id(space)
    lib_def = _get_library_def(clean_space)
    single_root = _get_library_single_root(clean_space)
    single_root_low = single_root.lower()
    in_root_fn = _make_in_root_fn(single_root)
    cur_dir = dir.strip().replace("/", "\\").rstrip("\\")
    if not cur_dir and single_root:
        cur_dir = single_root
    ql = q.strip()
    clean_kind = kind.strip().lower()
    clean_color = color.strip().lower()
    clean_group = cull_group.strip()
    has_content_filter = bool(ql or min_rating > 0 or clean_kind or clean_color or clean_group)
    sm, hide_pairs, hide_bursts, burst_penetrated = _resolve_stack_query_mode(
        stack_pairs, stack_bursts, stack_mode, has_content_filter
    )

    if cur_dir and getattr(SMART_SCRAPER, "_started", False):
        SMART_SCRAPER.on_viewport_visit(cur_dir, clean_space)

    cache_key = (
        "browse",
        clean_space,
        _normalize_folder(cur_dir),
        ql.lower(),
        recursive,
        clean_kind,
        min_rating,
        clean_color,
        clean_group,
        sort,
        limit,
        offset,
        cursor,
        bool(stack_pairs),
        bool(stack_bursts),
        sm,
    )

    def _build() -> Dict[str, Any]:
        t0 = time.perf_counter()
        conn = get_conn()
        cur_norm = _normalize_folder(cur_dir) if cur_dir else ""
        allowed_roots = get_configured_roots(APP_CFG)

        # 1. O(1) indexed direct subfolders (with precomputed covers — ZERO SQL queries!)
        indexed_children = FOLDER_TREE.get_direct_children(
            conn, clean_space, cur_norm, single_root, in_root_fn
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
        elif not cur_norm:
            # Ensure configured roots for this multi-root library always appear even when completely empty
            for pr in lib_def.get("roots", []):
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
                all_space_folders = FOLDER_TREE.get_flat_folders(conn, clean_space, single_root, in_root_fn)
                prefix = cur_norm + "\\"
                matched_dirs: Dict[str, Dict[str, Any]] = {}
                for f in all_space_folders:
                    fn = _normalize_folder(f["path"])
                    if fn.startswith(prefix) and ql_low in f["path"][len(prefix):].lower():
                        idx_node = FOLDER_TREE.get_space_index(conn, clean_space, single_root, in_root_fn)["nodes"].get(fn)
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

        # Sort subfolders cleanly (newest year/event first at single root, natural sort elsewhere)
        if sort == "name_desc":
            direct_children.sort(key=lambda x: _natural_folder_key(x["name"]), reverse=True)
        elif sort == "size_desc":
            direct_children.sort(key=lambda x: (x.get("total_bytes", 0), x.get("count", 0)), reverse=True)
        elif sort == "size_asc":
            direct_children.sort(key=lambda x: (x.get("total_bytes", 0), x.get("count", 0)))
        else:
            direct_children.sort(
                key=lambda x: _natural_folder_key(x["name"]),
                reverse=(bool(single_root_low) and cur_norm == single_root_low and sort != "name_asc"),
            )

        # 2. Build clickable breadcrumbs
        breadcrumbs: List[Dict[str, str]] = []
        lib_label = lib_def.get("name") or clean_space
        if single_root:
            breadcrumbs.append({"name": lib_label, "path": single_root})
            if cur_dir.lower().startswith(single_root_low + "\\"):
                rel_parts = cur_dir[len(single_root) + 1:].split("\\")
                acc = single_root
                for part in rel_parts:
                    acc = f"{acc}\\{part}"
                    breadcrumbs.append({"name": part, "path": acc})
        else:
            breadcrumbs.append({"name": lib_label, "path": ""})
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
        use_stack_max_rat = (sort == "rating_desc" and hide_bursts)
        order_sql = (
            "a.stack_max_rating DESC, a.rating DESC, a.capture_time DESC, a.id DESC"
            if use_stack_max_rat
            else ORDER_BY_MAP.get(sort, ORDER_BY_MAP["time_desc"])
        )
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

            if clean_color:
                if clean_color == "none":
                    where_clauses.append("COALESCE(a.color_label, '') = ''")
                elif clean_color == "any":
                    where_clauses.append("COALESCE(a.color_label, '') != ''")
                elif clean_color in VALID_COLOR_LABELS:
                    where_clauses.append("a.color_label = ?")
                    params.append(clean_color)

            if clean_group:
                if clean_group == "__none__":
                    where_clauses.append("COALESCE(a.cull_group, '') = ''")
                else:
                    where_clauses.append("a.cull_group = ?")
                    params.append(clean_group)

            if hide_pairs:
                where_clauses.append("a.stack_hidden = 0")
            if hide_bursts:
                where_clauses.append("a.burst_hidden = 0")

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
            count_key = ("browse_cnt", clean_space, cur_norm, ql.lower(), recursive, clean_kind, min_rating, clean_color, clean_group, hide_pairs, hide_bursts)
            total = _COUNT_CACHE.get(count_key)
            if total is None:
                total = int(
                    conn.execute(f"SELECT COUNT(*) FROM assets a WHERE {base_where}", params).fetchone()[0]
                )
                _COUNT_CACHE.set(count_key, total)

            cur_clause, cur_params = _build_cursor_clause(sort, cursor, use_stack_max_rating=use_stack_max_rat)
            if cur_clause:
                rows = conn.execute(
                    f"""
                    SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                           a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json,
                           COALESCE(a.stack_max_rating, a.rating),
                           COALESCE(a.color_label, ''), COALESCE(a.cull_group, ''), COALESCE(a.stack_color_label, '')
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
                           a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json,
                           COALESCE(a.stack_max_rating, a.rating),
                           COALESCE(a.color_label, ''), COALESCE(a.cull_group, ''), COALESCE(a.stack_color_label, '')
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
        items = _enrich_stacked_items(
            conn,
            _rows_to_items(rows),
            hide_pairs,
            bool(stack_bursts and sm != "flat"),
            burst_penetrated=burst_penetrated,
        )
        next_cursor = _encode_next_cursor(sort, rows, limit, use_stack_max_rating=use_stack_max_rat)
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
            "stack_mode": sm,
            "burst_penetrated": burst_penetrated,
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
    color: str = Query(default=""),
    cull_group: str = Query(default=""),
    sort: str = Query(default="time_desc"),
    limit: int = Query(default=150, le=500),
    offset: int = Query(default=0, ge=0),
    cursor: str = Query(default=""),
    stack_pairs: bool = Query(default=False),
    stack_bursts: bool = Query(default=False),
    stack_mode: str = Query(default="smart"),
    volume_id: str = Query(default=""),
) -> Response:
    clean_space = _resolve_space_id(space)
    clean_inc = sorted({t for t in include if t.strip()})
    clean_exc = sorted({e for e in exclude if e.strip()})
    norm_folders = tuple(sorted({_normalize_folder(f) for f in folders if f.strip()}))
    ql = q.strip()
    clean_color = color.strip().lower()
    clean_group = cull_group.strip()
    clean_vol = volume_id.strip()
    has_content_filter = bool(clean_inc or clean_exc or ql or min_rating > 0 or clean_color or clean_group)
    sm, hide_pairs, hide_bursts, burst_penetrated = _resolve_stack_query_mode(
        stack_pairs, stack_bursts, stack_mode, has_content_filter, include_tags=clean_inc
    )

    cache_key = (
        "assets",
        clean_space,
        norm_folders,
        tuple(clean_inc),
        tuple(clean_exc),
        ql.lower(),
        min_rating,
        clean_color,
        clean_group,
        sort,
        limit,
        offset,
        cursor,
        bool(stack_pairs),
        bool(stack_bursts),
        sm,
        clean_vol,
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

        if clean_color:
            if clean_color == "none":
                where_clauses.append("COALESCE(a.color_label, '') = ''")
            elif clean_color == "any":
                where_clauses.append("COALESCE(a.color_label, '') != ''")
            elif clean_color in VALID_COLOR_LABELS:
                where_clauses.append("a.color_label = ?")
                params.append(clean_color)

        if clean_group:
            if clean_group == "__none__":
                where_clauses.append("COALESCE(a.cull_group, '') = ''")
            else:
                where_clauses.append("a.cull_group = ?")
                params.append(clean_group)

        if hide_pairs:
            where_clauses.append("a.stack_hidden = 0")
        if hide_bursts:
            where_clauses.append("a.burst_hidden = 0")

        if clean_vol:
            where_clauses.append("a.volume_id = ?")
            params.append(clean_vol)

        where_sql = " AND ".join(where_clauses)
        use_stack_max_rat = (sort == "rating_desc" and hide_bursts)
        order_sql = (
            "a.stack_max_rating DESC, a.rating DESC, a.capture_time DESC, a.id DESC"
            if use_stack_max_rat
            else ORDER_BY_MAP.get(sort, ORDER_BY_MAP["time_desc"])
        )

        count_key = (
            clean_space,
            norm_folders,
            tuple(clean_inc),
            tuple(clean_exc),
            ql.lower(),
            min_rating,
            clean_color,
            clean_group,
            hide_pairs,
            hide_bursts,
            clean_vol,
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

        cur_clause, cur_params = _build_cursor_clause(sort, cursor, use_stack_max_rating=use_stack_max_rat)
        if cur_clause:
            rows = conn.execute(
                f"""
                SELECT a.id, a.path, a.filename, a.dir_path, a.ext, a.primary_kind, a.size_bytes,
                       a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json,
                       COALESCE(a.stack_max_rating, a.rating),
                       COALESCE(a.color_label, ''), COALESCE(a.cull_group, ''), COALESCE(a.stack_color_label, '')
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
                       a.capture_time, a.time_calibrated, a.rating, a.thumb_name, a.tags_json,
                       COALESCE(a.stack_max_rating, a.rating),
                       COALESCE(a.color_label, ''), COALESCE(a.cull_group, ''), COALESCE(a.stack_color_label, '')
                FROM assets a
                {join_sql}
                WHERE {where_sql}
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
                """,
                params + [limit, offset],
            ).fetchall()

        items = _enrich_stacked_items(
            conn,
            _rows_to_items(rows),
            hide_pairs,
            bool(stack_bursts and sm != "flat"),
            burst_penetrated=burst_penetrated,
        )
        next_cursor = _encode_next_cursor(sort, rows, limit, use_stack_max_rating=use_stack_max_rat)
        return {
            "space": clean_space,
            "total": total,
            "items": items,
            "next_cursor": next_cursor,
            "fts_used": fts_used,
            "stack_mode": sm,
            "burst_penetrated": burst_penetrated,
        }

    return make_cached_json_response(request, cache_key, _build)


# ================= v1.1 FOLDER VIEW FILE & FOLDER CRUD ENDPOINTS =================


@app.post("/api/fs/folder")
def api_fs_create_folder(req: CreateFolderRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    SMART_SCRAPER.mark_self_write(req.parent_dir, suppress_sec=6.0)
    res = fs_create_folder(req.parent_dir, req.name, allowed)
    clean_space = _resolve_space_id(req.space)
    FOLDER_TREE.patch_add_folder(clean_space, res["folder"]["path"])
    bump_cache_epoch()
    return res


@app.post("/api/fs/file")
def api_fs_create_file(req: CreateFileRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    SMART_SCRAPER.mark_self_write(req.parent_dir, suppress_sec=6.0)
    conn = get_conn()
    res = fs_create_text_file(
        conn, req.parent_dir, req.filename, req.content, allowed, overwrite=req.overwrite
    )
    invalidate_caches(spaces_only=False, space=_resolve_space_id(req.space))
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
    SMART_SCRAPER.mark_self_write(target_dir, suppress_sec=8.0)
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
        invalidate_caches(spaces_only=False, space=_resolve_space_id(space))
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
    if req.folder_path:
        SMART_SCRAPER.mark_self_write(str(Path(req.folder_path).parent), suppress_sec=8.0)
    res = fs_rename_entry(
        conn,
        req.target_type,
        req.new_name,
        allowed,
        asset_id=req.asset_id,
        folder_path=req.folder_path,
        bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
        sync_pair=req.sync_pair,
    )
    if res.get("new_path"):
        SMART_SCRAPER.mark_self_write(str(Path(res["new_path"]).parent), suppress_sec=8.0)
    if req.target_type == "file" and req.asset_id is not None:
        ASSET_META_CACHE.delete(req.asset_id)
        bump_cache_epoch()
    else:
        invalidate_caches(spaces_only=False, clear_asset_meta=True)
    return res


@app.post("/api/fs/transfer")
def api_fs_transfer(req: TransferEntriesRequest) -> Dict[str, Any]:
    allowed = get_configured_roots(APP_CFG)
    SMART_SCRAPER.mark_self_write(req.dest_dir, suppress_sec=8.0)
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
        sync_pair=req.sync_pair,
    )
    if res["processed_files"] > 0 or res["processed_folders"] > 0:
        invalidate_caches(spaces_only=False, clear_asset_meta=True)
    return res


@app.post("/api/fs/delete")
def api_fs_delete(req: DeleteEntriesRequest) -> Dict[str, Any]:
    if not req.asset_ids and not req.folder_paths:
        raise HTTPException(status_code=400, detail="Nothing selected to delete")
    allowed = get_configured_roots(APP_CFG)
    for fp in req.folder_paths:
        SMART_SCRAPER.mark_self_write(str(Path(fp).parent), suppress_sec=8.0)
    conn = get_conn()
    res = fs_delete_entries(
        conn,
        req.asset_ids,
        req.folder_paths,
        req.permanent,
        allowed,
        bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
        sync_pair=req.sync_pair,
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
    invalidate_caches(spaces_only=False, space=_resolve_space_id(req.space))
    return {"ok": True, "epoch": get_cache_epoch()}


@app.get("/api/perf/stats")
def api_perf_stats() -> Dict[str, Any]:
    return {
        "version": "1.2.0",
        "cache_epoch": get_cache_epoch(),
        "fts_ready": is_fts_ready(),
        "has_pyvips": HAS_PYVIPS,
        "response_cache": {"size": len(RESPONSE_CACHE), "hits": RESPONSE_CACHE.hits, "misses": RESPONSE_CACHE.misses},
        "asset_meta_cache": {"size": len(ASSET_META_CACHE), "hits": ASSET_META_CACHE.hits, "misses": ASSET_META_CACHE.misses},
        "count_cache": {"size": len(_COUNT_CACHE), "hits": _COUNT_CACHE.hits, "misses": _COUNT_CACHE.misses},
        "tag_cache": {"size": len(_TAG_CACHE), "hits": _TAG_CACHE.hits, "misses": _TAG_CACHE.misses},
        "preview_warmer": PREVIEW_WARMER.stats() if "PREVIEW_WARMER" in globals() else {},
        "preview_cache_gc": PREVIEW_GC.last_gc_stats if "PREVIEW_GC" in globals() else {},
    }


@app.post("/api/client/diag")
async def api_upload_client_diag(request: Request) -> Dict[str, Any]:
    """Receive bounded startup timing & P2P diagnostic log from the Android client."""
    raw = (await request.body())[:32768]
    text = raw.decode("utf-8", errors="replace")
    diag_path = DB_PATH.parent / "android_last_diag.txt"
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    client_host = request.client.host if request.client else ""
    diag_path.write_text(f"=== Android Diag @ {ts} (from {client_host}) ===\n{text}\n", encoding="utf-8")
    return {"ok": True, "bytes": len(text)}


@app.get("/api/client/diag")
def api_get_client_diag(request: Request) -> Response:
    _require_localhost(request)
    diag_path = DB_PATH.parent / "android_last_diag.txt"
    if not diag_path.exists():
        return Response(content="No Android diagnostic log received yet.", media_type="text/plain; charset=utf-8")
    return Response(content=diag_path.read_text(encoding="utf-8", errors="replace"), media_type="text/plain; charset=utf-8")


def _apply_tag_update_internal(
    asset_ids: List[int],
    add_tags: List[str],
    remove_tags: List[str],
    rating: Optional[int],
    sync_pair: bool = True,
    color_label: Optional[str] = None,
    cull_group: Optional[str] = None,
    apply_to_stack: bool = False,
) -> Dict[str, Any]:
    conn = get_conn()
    seed_ids: List[int] = []
    seen_seed = set()
    for raw_aid in asset_ids:
        aid = int(raw_aid)
        if aid not in seen_seed:
            seen_seed.add(aid)
            seed_ids.append(aid)

    # Whole-stack propagation when user colors/groups/rates an entire burst/manual stack
    if apply_to_stack and seed_ids:
        ph_s = ",".join("?" for _ in seed_ids)
        gids = [
            str(r[0])
            for r in conn.execute(
                f"SELECT DISTINCT burst_group_id FROM assets WHERE id IN ({ph_s}) AND burst_group_id != ''",
                seed_ids,
            ).fetchall()
            if r[0]
        ]
        if gids:
            ph_g = ",".join("?" for _ in gids)
            for (mid,) in conn.execute(
                f"SELECT id FROM assets WHERE burst_group_id IN ({ph_g}) AND stack_hidden = 0",
                gids,
            ).fetchall():
                mi = int(mid)
                if mi not in seen_seed:
                    seen_seed.add(mi)
                    seed_ids.append(mi)

    target_ids: List[int] = []
    seen = set()
    for aid in seed_ids:
        if aid not in seen:
            seen.add(aid)
            target_ids.append(aid)
        if sync_pair:
            for pt in get_stack_partners(conn, aid):
                pid = int(pt["id"])
                if pid not in seen:
                    seen.add(pid)
                    target_ids.append(pid)

    clean_color: Optional[str] = None
    if color_label is not None:
        c_low = color_label.strip().lower()
        clean_color = c_low if c_low in VALID_COLOR_LABELS else ""

    clean_group: Optional[str] = None
    if cull_group is not None:
        clean_group = re.sub(r'[\\/:*?"<>|]+', "_", cull_group.strip()).strip()[:32]

    updated = 0
    xmp_synced = 0
    saved_items: Dict[str, Dict[str, Any]] = {}
    for aid in target_ids:
        row = conn.execute(
            "SELECT path, tags_json, rating, COALESCE(color_label, ''), COALESCE(cull_group, '') FROM assets WHERE id = ?",
            (aid,),
        ).fetchone()
        if not row:
            continue
        fpath = Path(row[0])
        xmp_path = Path(f"{fpath}.xmp")
        current_tags = set(json.loads(row[1])) | read_existing_xmp_tags(xmp_path)

        for t in add_tags:
            clean = t.strip().strip("/")
            if clean:
                current_tags.add(clean)
        for t in remove_tags:
            clean = t.strip().strip("/")
            current_tags.discard(clean)

        new_rating = max(0, min(5, int(rating))) if rating is not None else int(row[2])
        if rating is not None:
            current_tags = {t for t in current_tags if not (t == "Rating" or t.startswith("Rating/"))}
            if new_rating > 0:
                current_tags.add(f"Rating/{new_rating}星")

        new_color = clean_color if clean_color is not None else str(row[3] or "")
        if clean_color is not None:
            current_tags = {t for t in current_tags if not (t == "Color" or t.startswith("Color/"))}
            if new_color:
                current_tags.add(f"Color/{COLOR_TAG_NAMES[new_color]}")

        new_group = clean_group if clean_group is not None else str(row[4] or "")
        if clean_group is not None:
            current_tags = {t for t in current_tags if not (t == "Group" or t.startswith("Group/"))}
            if new_group:
                current_tags.add(f"Group/{new_group}")

        sorted_tags = sorted(current_tags)

        conn.execute(
            "UPDATE assets SET tags_json = ?, rating = ?, color_label = ?, cull_group = ? WHERE id = ?",
            (json.dumps(sorted_tags, ensure_ascii=False), new_rating, new_color, new_group, aid),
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
        saved_items[str(aid)] = {
            "id": aid,
            "rating": new_rating,
            "color_label": new_color,
            "cull_group": new_group,
            "tags": sorted_tags,
        }

        try:
            if fpath.parent.exists():
                SMART_SCRAPER.mark_self_write(str(fpath.parent), suppress_sec=6.0)
                write_xmp_sidecar(
                    xmp_path,
                    current_tags,
                    rating=new_rating if new_rating > 0 else None,
                    color_label=new_color or None,
                )
                xmp_synced += 1
        except OSError:
            pass

    stack_updates: List[Dict[str, Any]] = []
    if (rating is not None or clean_color is not None) and target_ids:
        stack_updates = sync_burst_rollups_for_assets(
            conn,
            target_ids,
            allow_auto_promote=(rating is not None),
        )

    conn.commit()
    invalidate_caches(spaces_only=True)
    return {
        "ok": True,
        "updated": updated,
        "xmp_synced": xmp_synced,
        "items": saved_items,
        "stack_updates": stack_updates,
    }


@app.post("/api/assets/tag")
def api_update_tags(req: TagUpdateRequest) -> Dict[str, Any]:
    if not req.asset_ids:
        raise HTTPException(status_code=400, detail="No asset_ids provided")
    return _apply_tag_update_internal(
        req.asset_ids,
        req.add_tags,
        req.remove_tags,
        req.rating,
        sync_pair=req.sync_pair,
        color_label=req.color_label,
        cull_group=req.cull_group,
        apply_to_stack=req.apply_to_stack,
    )


@app.get("/api/cull/groups")
def api_cull_groups(
    space: str = Query(default="shoot"),
    folders: List[str] = Query(default=[]),
) -> Dict[str, Any]:
    """List distinct custom cull groups with logical photo counts."""
    clean_space = _resolve_space_id(space)
    clauses = ["a.space = ?", "a.stack_hidden = 0", "COALESCE(a.cull_group, '') != ''"]
    params: List[Any] = [clean_space]
    f_clause, f_params = folder_sql_clause([f for f in folders if f.strip()])
    if f_clause:
        clauses.append(f_clause)
        params.extend(f_params)
    rows = get_conn().execute(
        f"""
        SELECT a.cull_group, COUNT(*) AS cnt
        FROM assets a
        WHERE {' AND '.join(clauses)}
        GROUP BY a.cull_group
        ORDER BY cnt DESC, a.cull_group ASC
        """,
        params,
    ).fetchall()
    return {"space": clean_space, "groups": [{"name": str(r[0]), "count": int(r[1])} for r in rows]}


@app.get("/api/cull/checkpoint")
def api_get_cull_checkpoint(
    space: str = Query(default="shoot"),
    dir: str = Query(default=""),
) -> Dict[str, Any]:
    """Retrieve saved culling progress checkpoint (manual pin or latest auto trail) for resume-culling."""
    clean_space = _resolve_space_id(space)
    dn = _normalize_folder(dir) if dir.strip() else ""
    scope_key = f"{clean_space}|{dn}"
    conn = get_conn()
    row = conn.execute(
        """
        SELECT scope_key, space, dir_norm, asset_id, burst_group_id, filename, thumb_url,
               capture_time, color_label, note, is_pinned, updated_at
        FROM cull_checkpoints
        WHERE scope_key = ?
        """,
        (scope_key,),
    ).fetchone()
    if not row and not dn:
        row = conn.execute(
            """
            SELECT scope_key, space, dir_norm, asset_id, burst_group_id, filename, thumb_url,
                   capture_time, color_label, note, is_pinned, updated_at
            FROM cull_checkpoints
            WHERE space = ?
            ORDER BY is_pinned DESC, updated_at DESC
            LIMIT 1
            """,
            (clean_space,),
        ).fetchone()
    if not row:
        return {"found": False, "checkpoint": None}

    aid = int(row[3])
    live = conn.execute(
        "SELECT id, filename, dir_path, capture_time, thumb_name, COALESCE(burst_group_id, ''), COALESCE(color_label, '') FROM assets WHERE id = ?",
        (aid,),
    ).fetchone()
    if not live:
        return {"found": False, "checkpoint": None}

    tname = live[4]
    turl = f"/thumb/{tname}" if tname else f"/thumb/asset/{aid}"
    return {
        "found": True,
        "checkpoint": {
            "scope_key": row[0],
            "space": row[1],
            "dir_norm": row[2],
            "dir_path": live[2],
            "asset_id": aid,
            "burst_group_id": str(live[5] or row[4] or ""),
            "filename": str(live[1] or row[5] or ""),
            "thumb_url": turl,
            "capture_time": str(live[3] or row[7] or ""),
            "color_label": str(live[6] or row[8] or ""),
            "note": str(row[9] or ""),
            "is_pinned": bool(row[10]),
            "updated_at": float(row[11] or 0.0),
        },
    }


@app.post("/api/cull/checkpoint")
def api_save_cull_checkpoint(req: CullCheckpointRequest) -> Dict[str, Any]:
    """Save or pin a culling progress checkpoint (auto trail never overwrites a manual pin)."""
    clean_space = _resolve_space_id(req.space)
    conn = get_conn()
    live = conn.execute(
        "SELECT id, filename, dir_path, dir_norm, capture_time, thumb_name, COALESCE(burst_group_id, ''), COALESCE(color_label, '') FROM assets WHERE id = ?",
        (int(req.asset_id),),
    ).fetchone()
    if not live:
        raise HTTPException(status_code=404, detail="Checkpoint asset not found")

    dn = _normalize_folder(req.dir_path) if req.dir_path.strip() else ""
    scope_key = f"{clean_space}|{dn}"

    if not req.is_pinned:
        existing = conn.execute(
            "SELECT is_pinned FROM cull_checkpoints WHERE scope_key = ?",
            (scope_key,),
        ).fetchone()
        if existing and int(existing[0] or 0) == 1:
            return {"ok": True, "skipped_due_to_pin": True, "scope_key": scope_key}

    tname = live[5]
    turl = f"/thumb/{tname}" if tname else f"/thumb/asset/{int(live[0])}"
    now_ts = time.time()
    note_clean = (req.note or "").strip()[:80]
    gid = (req.burst_group_id or str(live[6] or "")).strip()
    conn.execute(
        """
        INSERT INTO cull_checkpoints (
            scope_key, space, dir_norm, asset_id, burst_group_id, filename, thumb_url,
            capture_time, color_label, note, is_pinned, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(scope_key) DO UPDATE SET
            asset_id=excluded.asset_id,
            burst_group_id=excluded.burst_group_id,
            filename=excluded.filename,
            thumb_url=excluded.thumb_url,
            capture_time=excluded.capture_time,
            color_label=excluded.color_label,
            note=excluded.note,
            is_pinned=excluded.is_pinned,
            updated_at=excluded.updated_at
        """,
        (
            scope_key, clean_space, dn, int(live[0]), gid, str(live[1] or ""), turl,
            str(live[4] or ""), str(live[7] or ""), note_clean, 1 if req.is_pinned else 0, now_ts,
        ),
    )
    conn.commit()
    return {
        "ok": True,
        "scope_key": scope_key,
        "checkpoint": {
            "scope_key": scope_key,
            "space": clean_space,
            "dir_norm": dn,
            "dir_path": str(live[2] or ""),
            "asset_id": int(live[0]),
            "burst_group_id": gid,
            "filename": str(live[1] or ""),
            "thumb_url": turl,
            "capture_time": str(live[4] or ""),
            "color_label": str(live[7] or ""),
            "note": note_clean,
            "is_pinned": bool(req.is_pinned),
            "updated_at": now_ts,
        },
    }


@app.delete("/api/cull/checkpoint")
def api_delete_cull_checkpoint(
    space: str = Query(default="shoot"),
    dir: str = Query(default=""),
) -> Dict[str, Any]:
    clean_space = _resolve_space_id(space)
    dn = _normalize_folder(dir) if dir.strip() else ""
    scope_key = f"{clean_space}|{dn}"
    conn = get_conn()
    conn.execute("DELETE FROM cull_checkpoints WHERE scope_key = ?", (scope_key,))
    conn.commit()
    return {"ok": True, "deleted": scope_key}


class ScopedScanRequest(BaseModel):
    space: str = ""
    dir_path: str = ""
    force: bool = False
    prune_missing: bool = True


_SCAN_JOB_LOCK = threading.Lock()
_SCAN_JOB_STATE: Dict[str, Any] = {
    "job_id": "",
    "running": False,
    "done": False,
    "phase": "idle",
    "scope_type": "",
    "scope_label": "",
    "space": "",
    "dir_path": "",
    "target_dirs": [],
    "started_at": 0.0,
    "finished_at": 0.0,
    "scanned": 0,
    "skipped_existing": 0,
    "xmp_written": 0,
    "thumbs_ready": 0,
    "pruned": 0,
    "stacks_updated": 0,
    "error": "",
    "epoch": 0,
}


def _all_allowed_scan_roots() -> List[str]:
    roots: List[str] = []
    for lib in _get_libraries():
        for r in (lib.get("roots") or []):
            nr = normalize_win_path(str(r))
            if nr and nr not in roots:
                roots.append(nr)
    for v in (load_config().get("extra_volumes") or []):
        nr = normalize_win_path(str(v.get("root_path") or ""))
        if nr and nr not in roots:
            roots.append(nr)
    return roots


def _is_under_any_root(target: str, roots: List[str]) -> bool:
    tn = _normalize_folder(target)
    if not tn:
        return False
    for r in roots:
        rn = _normalize_folder(r)
        if not rn:
            continue
        if tn == rn or tn.startswith(rn + "\\"):
            return True
    return False


def _prune_missing_under_dir(conn: sqlite3.Connection, target_dir: Path) -> int:
    """Remove stale DB rows under `target_dir` whose files no longer exist on disk."""
    dn = _normalize_folder(str(target_dir))
    if not dn or not target_dir.exists():
        return 0
    prefix_lo = dn + "\\"
    prefix_hi = dn + "]"
    rows = conn.execute(
        "SELECT id, path FROM assets WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)",
        (dn, prefix_lo, prefix_hi),
    ).fetchall()
    dead_ids: List[int] = []
    for aid, fpath in rows:
        try:
            if not Path(fpath).exists():
                dead_ids.append(int(aid))
        except OSError:
            pass
    if not dead_ids:
        return 0
    for i in range(0, len(dead_ids), 400):
        chunk = dead_ids[i : i + 400]
        ph = ",".join("?" for _ in chunk)
        conn.execute(f"DELETE FROM asset_tags WHERE asset_id IN ({ph})", chunk)
        conn.execute(f"DELETE FROM assets WHERE id IN ({ph})", chunk)
    conn.commit()
    return len(dead_ids)


def _run_scoped_scan_worker(
    job_id: str,
    target_paths: List[Path],
    space_id: str,
    is_folder_scope: bool,
    force: bool,
    prune_missing: bool,
) -> None:
    try:
        total_scanned = 0
        total_skipped = 0
        total_xmp = 0
        total_thumbs = 0
        total_pruned = 0
        touched_dirs: List[str] = []

        for p in target_paths:
            with _SCAN_JOB_LOCK:
                _SCAN_JOB_STATE["phase"] = f"扫描中：{p.name or str(p)}"
            res = scan_directory(p, write_xmp=True, make_thumbs=True, max_files=0, force=force)
            total_scanned += int(res.get("scanned", 0))
            total_skipped += int(res.get("skipped_existing", 0))
            total_xmp += int(res.get("xmp_written", 0))
            total_thumbs += int(res.get("thumbs_ready", 0))
            touched_dirs.append(str(p))

            if prune_missing and p.exists():
                with _SCAN_JOB_LOCK:
                    _SCAN_JOB_STATE["phase"] = f"核验已删文件：{p.name or str(p)}"
                c_prune = sqlite3.connect(str(DB_PATH), timeout=30.0)
                try:
                    c_prune.execute("PRAGMA busy_timeout=10000")
                    total_pruned += _prune_missing_under_dir(c_prune, p)
                finally:
                    c_prune.close()

            with _SCAN_JOB_LOCK:
                _SCAN_JOB_STATE["scanned"] = total_scanned
                _SCAN_JOB_STATE["skipped_existing"] = total_skipped
                _SCAN_JOB_STATE["xmp_written"] = total_xmp
                _SCAN_JOB_STATE["thumbs_ready"] = total_thumbs
                _SCAN_JOB_STATE["pruned"] = total_pruned

        # Recompute RAW+JPG pair stacks & burst stacks for scanned scope
        stacks_updated = 0
        if total_scanned > 0 or total_pruned > 0 or force:
            with _SCAN_JOB_LOCK:
                _SCAN_JOB_STATE["phase"] = "更新 RAW+JPG 与连拍叠堆..."
            c_stk = sqlite3.connect(str(DB_PATH), timeout=30.0)
            try:
                c_stk.execute("PRAGMA busy_timeout=10000")
                if is_folder_scope:
                    # Collect all subdirectories under target_paths that have assets
                    dir_set: set[str] = set()
                    for tp in target_paths:
                        dn = _normalize_folder(str(tp))
                        if not dn:
                            continue
                        for (d_row,) in c_stk.execute(
                            "SELECT DISTINCT dir_path FROM assets WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)",
                            (dn, dn + "\\", dn + "]"),
                        ).fetchall():
                            if d_row:
                                dir_set.add(str(d_row))
                    if dir_set:
                        stacks_updated = recompute_stack_for_dirs(c_stk, list(dir_set))
                else:
                    stacks_updated = repair_all_stacks(c_stk)
            finally:
                c_stk.close()

        invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)
        threading.Thread(target=_warmup_caches, daemon=True).start()
        with _SCAN_JOB_LOCK:
            _SCAN_JOB_STATE.update(
                {
                    "running": False,
                    "done": True,
                    "phase": "done",
                    "finished_at": time.time(),
                    "scanned": total_scanned,
                    "skipped_existing": total_skipped,
                    "xmp_written": total_xmp,
                    "thumbs_ready": total_thumbs,
                    "pruned": total_pruned,
                    "stacks_updated": stacks_updated,
                    "error": "",
                    "epoch": get_cache_epoch(),
                }
            )
    except Exception as exc:
        with _SCAN_JOB_LOCK:
            _SCAN_JOB_STATE.update(
                {
                    "running": False,
                    "done": True,
                    "phase": "error",
                    "finished_at": time.time(),
                    "error": str(exc)[:300],
                }
            )


@app.post("/api/scan/trigger")
def api_scan_trigger(req: ScopedScanRequest) -> Dict[str, Any]:
    """Trigger non-blocking incremental scan & XMP/EXIF scrape for the current library or folder."""
    space_id = _resolve_space_id(req.space)
    lib = _get_library_def(space_id)
    allowed_roots = _all_allowed_scan_roots()

    target_paths: List[Path] = []
    dir_str = normalize_win_path(req.dir_path or "")
    is_folder_scope = False

    if dir_str:
        if not _is_under_any_root(dir_str, allowed_roots):
            raise HTTPException(status_code=403, detail="Target folder is outside configured library roots")
        p = Path(dir_str)
        if not p.exists() or not p.is_dir():
            raise HTTPException(status_code=404, detail=f"目录不在线或不存在：{dir_str}")
        target_paths = [p]
        is_folder_scope = True
        scope_label = p.name or dir_str
    else:
        for r in (lib.get("roots") or []):
            p = Path(str(r))
            try:
                if p.exists() and p.is_dir():
                    target_paths.append(p)
            except OSError:
                pass
        if not target_paths:
            raise HTTPException(status_code=404, detail=f"图库「{lib.get('name', space_id)}」当前没有在线的磁盘目录")
        scope_label = f"图库「{lib.get('name', space_id)}」"

    with _SCAN_JOB_LOCK:
        if _SCAN_JOB_STATE.get("running"):
            snap = dict(_SCAN_JOB_STATE)
            snap["elapsed_s"] = round(max(0.0, time.time() - float(snap.get("started_at") or time.time())), 1)
            return {"ok": True, "already_running": True, "job": snap}

        job_id = f"scan_{int(time.time() * 1000)}"
        _SCAN_JOB_STATE.clear()
        _SCAN_JOB_STATE.update(
            {
                "job_id": job_id,
                "running": True,
                "done": False,
                "phase": f"正在检测新文件：{scope_label}",
                "scope_type": "folder" if is_folder_scope else "library",
                "scope_label": scope_label,
                "space": space_id,
                "dir_path": dir_str,
                "target_dirs": [str(p) for p in target_paths],
                "started_at": time.time(),
                "finished_at": 0.0,
                "scanned": 0,
                "skipped_existing": 0,
                "xmp_written": 0,
                "thumbs_ready": 0,
                "pruned": 0,
                "stacks_updated": 0,
                "error": "",
                "epoch": get_cache_epoch(),
            }
        )
        snap = dict(_SCAN_JOB_STATE)

    threading.Thread(
        target=_run_scoped_scan_worker,
        args=(job_id, target_paths, space_id, is_folder_scope, bool(req.force), bool(req.prune_missing)),
        daemon=True,
        name=f"mh-scan-{job_id}",
    ).start()
    return {"ok": True, "already_running": False, "job": snap}


@app.get("/api/scan/status")
def api_scan_status() -> Dict[str, Any]:
    with _SCAN_JOB_LOCK:
        snap = dict(_SCAN_JOB_STATE)
    started = float(snap.get("started_at") or 0.0)
    finished = float(snap.get("finished_at") or 0.0)
    if started > 0:
        end_t = finished if (not snap.get("running") and finished > 0) else time.time()
        snap["elapsed_s"] = round(max(0.0, end_t - started), 1)
    else:
        snap["elapsed_s"] = 0.0
    return {"ok": True, "job": snap}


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


PREVIEW_GC = PreviewCacheGC(
    PREVIEW_DIR,
    max_mb=int(APP_CFG.get("preview_cache_max_mb", 3072)),
    max_files=int(APP_CFG.get("preview_cache_max_files", 12000)),
)


def _build_hd_preview(src: Path, dest: Path, asset_id: Optional[int] = None) -> bool:
    """
    Generate a crisp 1600px JPEG preview as fast as possible:
    - RAW files (.ARW/.RAF/.NEF/.CR2/.DNG): pure-Python binary header extractor (50x-200x faster
      than ExifTool subprocess) with zero-reencode pass-through when already <=1920px & upright!
    - JPG/PNG/WebP: pyvips or Pillow DCT shrink-on-decode with single-pass JPEG encode.
    - Notifies bounded disk LRU PreviewCacheGC automatically.
    """
    lk = PREVIEW_LOCK_POOL.acquire_lock(str(dest))
    with lk:
        if dest.exists():
            return True
        ext = src.suffix.lower()
        try:
            if ext in RAW_EXTS:
                ok, dhash = build_raw_preview_fast(
                    src,
                    dest,
                    max_edge=1600,
                    quality=84,
                    exiftool_bin=EXIFTOOL_BIN,
                )
            else:
                ok, dhash = render_fast_preview_jpeg(src, dest, max_edge=1600, quality=84)
            if ok:
                PREVIEW_GC.note_write()
                if asset_id and dhash:
                    try:
                        c = get_conn()
                        c.execute(
                            "UPDATE assets SET dhash64 = ? WHERE id = ? AND (dhash64 IS NULL OR dhash64 = 0)",
                            (dhash, asset_id),
                        )
                        c.commit()
                    except Exception:
                        pass
            return ok
        except Exception:
            return False


PREVIEW_WARMER = PreviewWarmPool(
    preview_dir=PREVIEW_DIR,
    get_meta_fn=_get_asset_meta_cached,
    build_fn=_build_hd_preview,
    max_workers=4,
)


@app.get("/api/preview/warm")
def api_preview_warm_get(ids: str = Query(default="")) -> Dict[str, Any]:
    """Read-safe batch background pre-warmer for upcoming Lightbox & burst previews (max 12 IDs)."""
    parsed: List[int] = []
    for tok in ids.split(","):
        tok = tok.strip()
        if tok.isdigit():
            parsed.append(int(tok))
    if not parsed:
        return {"queued": 0, "already_cached": 0}
    return PREVIEW_WARMER.submit_batch(parsed, max_batch=12)


@app.post("/api/preview/gc")
def api_preview_gc_now() -> Dict[str, Any]:
    """Manually run bounded LRU disk cache garbage collection on PREVIEW_DIR."""
    return {"ok": True, "stats": PREVIEW_GC.run_gc_now()}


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
    if ext in RAW_EXTS:
        key = hashlib.sha1(str(p).encode("utf-8")).hexdigest()[:20]
        full_jpg = PREVIEW_DIR / f"{key}_full.jpg"
        if not full_jpg.exists():
            lk = PREVIEW_LOCK_POOL.acquire_lock(str(full_jpg))
            with lk:
                if not full_jpg.exists():
                    raw_jb, _ori = extract_raw_embedded_jpeg_fast(p)
                    if raw_jb:
                        tmp_f = full_jpg.with_suffix(".tmp.jpg")
                        tmp_f.write_bytes(raw_jb)
                        os.replace(tmp_f, full_jpg)
                        PREVIEW_GC.note_write()
                    elif EXIFTOOL_BIN:
                        for tag in ("-PreviewImage", "-JpgFromRaw"):
                            try:
                                proc = subprocess.run([EXIFTOOL_BIN, "-b", tag, str(p)], capture_output=True, timeout=20)
                                if proc.returncode == 0 and len(proc.stdout) > 8192:
                                    tmp_f = full_jpg.with_suffix(".tmp.jpg")
                                    tmp_f.write_bytes(proc.stdout)
                                    os.replace(tmp_f, full_jpg)
                                    PREVIEW_GC.note_write()
                                    break
                            except Exception:
                                pass
        if full_jpg.exists():
            PREVIEW_GC.touch_lru(full_jpg)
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
        touched = {str(Path(r["path"]).parent) for r in rows}
        recompute_stack_for_dirs(conn, touched)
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
            _build_hd_preview(p, cached_hd, asset_id=asset_id)
        if cached_hd.exists():
            PREVIEW_GC.touch_lru(cached_hd)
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


# ================= v1.2 DEVICE AUTH, VOLUMES, INGEST, TETHER & MCP ENDPOINTS =================


class AuthModeRequest(BaseModel):
    auth_mode: str  # "off" | "write_only" | "all"


class PairCreateRequest(BaseModel):
    device_hint: str = "Mobile / Mac"
    scope: str = "full"


class PairRedeemRequest(BaseModel):
    code: str
    device_name: str = ""


class DirectTokenRequest(BaseModel):
    device_name: str = "Mac Agent MCP"
    scope: str = "mcp"


class AddVolumeRequest(BaseModel):
    label: str
    root_path: str
    space: str = "shoot"
    kind: str = "local_disk"
    read_only: bool = False
    trigger_scan: bool = False


class IngestScanRequest(BaseModel):
    source_root: str
    dest_root: str = ""
    event_name: str = ""
    device_override: str = ""
    include_sony_video: bool = True


class IngestExecuteRequest(BaseModel):
    session_id: str


class TetherFtpStartRequest(BaseModel):
    dest_dir: str = ""
    event_name: str = "Live"
    device_label: str = "sony"
    port: int = 2121
    passive_start: int = 50000
    passive_end: int = 50020
    bind_ip: str = ""
    username: str = "hina"
    password: str = ""


class McpConfigRequest(BaseModel):
    mcp_enabled: Optional[bool] = None
    mcp_allow_private: Optional[bool] = None


class AgentContactSheetRequest(BaseModel):
    asset_ids: List[int]
    tile_px: int = 360


class AgentPlanRequest(BaseModel):
    op_type: str
    payload: Dict[str, Any]


class AgentCommitRequest(BaseModel):
    plan_id: str


class AgentUndoRequest(BaseModel):
    txn_id: str


@app.get("/api/auth/status")
def api_auth_status(request: Request) -> Dict[str, Any]:
    client_host = request.client.host if request.client else ""
    raw_tok = extract_token_from_headers_and_cookies(
        request.headers.get("authorization", ""),
        request.cookies.get(AUTH_COOKIE_NAME, ""),
    )
    dev = verify_token(get_conn(), raw_tok) if raw_tok else None
    return {
        "auth_mode": APP_CFG.get("auth_mode", "write_only"),
        "is_localhost": is_localhost_client(client_host),
        "authenticated": bool(is_localhost_client(client_host) or dev),
        "device": dev,
    }


@app.post("/api/auth/mode")
def api_auth_set_mode(req: AuthModeRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    mode = req.auth_mode.strip().lower()
    if mode not in ("off", "write_only", "all"):
        raise HTTPException(status_code=400, detail="auth_mode must be 'off', 'write_only', or 'all'")
    APP_CFG["auth_mode"] = mode
    save_config(APP_CFG)
    return {"ok": True, "auth_mode": mode}


@app.post("/api/auth/pair/create")
def api_auth_pair_create(req: PairCreateRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    res = create_pair_code(get_conn(), device_hint=req.device_hint, scope=req.scope)
    lan_ip = get_lan_ip()
    res["lan_pair_url"] = f"http://{lan_ip}:{SERVER_PORT}/?pair={res['code']}"
    res["p2p_pair_url"] = f"http://{P2P_VIRTUAL_IP}:{SERVER_PORT}/?pair={res['code']}" if P2P_VIRTUAL_IP else ""
    res["qr_url"] = f"/api/auth/pair/qr?code={res['code']}"
    return res


@app.get("/api/auth/pair/qr")
def api_auth_pair_qr(request: Request, code: str = Query(...), mode: str = Query(default="lan")) -> Response:
    _require_localhost(request)
    host = P2P_VIRTUAL_IP if (mode == "p2p" and P2P_VIRTUAL_IP) else get_lan_ip()
    url = f"http://{host}:{SERVER_PORT}/?pair={code.strip()}"
    img = qrcode.make(url)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return Response(content=buf.getvalue(), media_type="image/png", headers={"Cache-Control": "no-store"})


@app.post("/api/auth/pair/redeem")
def api_auth_pair_redeem(req: PairRedeemRequest, response: Response) -> Dict[str, Any]:
    res, err = redeem_pair_code(get_conn(), req.code, device_name=req.device_name)
    if err or not res:
        raise HTTPException(status_code=400, detail=err or "Pairing failed")
    response.set_cookie(
        key=AUTH_COOKIE_NAME,
        value=res["token"],
        max_age=365 * 86400,
        httponly=True,
        samesite="lax",
        path="/",
    )
    return {"ok": True, **res}


@app.post("/api/auth/token/create")
def api_auth_direct_token(req: DirectTokenRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    return create_direct_token(get_conn(), device_name=req.device_name, scope=req.scope)


@app.get("/api/auth/devices")
def api_auth_devices(request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    return {"auth_mode": APP_CFG.get("auth_mode", "write_only"), "devices": list_devices(get_conn())}


@app.post("/api/auth/devices/{token_id}/revoke")
def api_auth_revoke_device(token_id: str, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    ok = revoke_device(get_conn(), token_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Device token not found")
    return {"ok": True, "token_id": token_id}


# ---- Persistent Volumes & Ephemeral Import Pipeline ----

@app.get("/api/volumes")
def api_volumes_list() -> Dict[str, Any]:
    return {"volumes": list_volumes(get_conn())}


@app.post("/api/volumes")
def api_volumes_add(req: AddVolumeRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    try:
        res = add_extra_volume(
            get_conn(),
            APP_CFG,
            label=req.label,
            root_path=req.root_path,
            space=req.space,
            kind=req.kind,
            read_only=req.read_only,
        )
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    reload_runtime_config(recompute_db_spaces=False)
    if req.trigger_scan:
        rp = Path(res["volume"]["root_path"])
        if rp.exists():
            def _bg_vol_scan() -> None:
                try:
                    scan_directory(rp, write_xmp=True, make_thumbs=True)
                    recompute_stack_for_dirs(get_conn(), [str(rp)])
                    invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)
                except Exception:
                    pass
            threading.Thread(target=_bg_vol_scan, daemon=True).start()
    return {"ok": True, **res}


@app.delete("/api/volumes/{volume_id}")
def api_volumes_remove(volume_id: str, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    try:
        vols = remove_extra_volume(get_conn(), APP_CFG, volume_id)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    reload_runtime_config(recompute_db_spaces=False)
    return {"ok": True, "volumes": vols}


@app.get("/api/ingest/sources")
def api_ingest_sources() -> Dict[str, Any]:
    return {
        "sources": detect_import_sources(),
        "default_template": APP_CFG.get("ingest_template", ""),
        "include_sony_video": bool(APP_CFG.get("ingest_include_sony_video", True)),
    }


@app.post("/api/ingest/scan")
def api_ingest_scan(req: IngestScanRequest) -> Dict[str, Any]:
    try:
        return scan_ingest_source(
            get_conn(),
            source_root=req.source_root,
            cfg=APP_CFG,
            dest_root=req.dest_root,
            event_name=req.event_name,
            device_override=req.device_override,
            include_sony_video=req.include_sony_video,
        )
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))


@app.post("/api/ingest/execute")
def api_ingest_execute(req: IngestExecuteRequest) -> Dict[str, Any]:
    conn = get_conn()

    def _index_one(p: Path) -> Optional[int]:
        item = fs_mod._index_any_file_to_db(conn, p)
        return int(item["id"]) if item and item.get("id") else None

    try:
        res = execute_ingest_session(conn, req.session_id, index_single_fn=_index_one)
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    if res.get("copied_count", 0) > 0:
        invalidate_caches(spaces_only=False, clear_disk_subdirs=True)
    return res


@app.post("/api/volumes/match")
def api_volumes_match_local(
    filename: str = Form(default=""),
    size_bytes: int = Form(default=0),
    capture_time: str = Form(default=""),
    orig_filename: str = Form(default=""),
    space: str = Form(default="shoot"),
    sample: Optional[UploadFile] = File(default=None),
) -> Dict[str, Any]:
    sample_bytes = sample.file.read(512 * 1024) if sample is not None else None
    clean_space = _resolve_space_id(space)
    matches = match_client_local_to_library(
        get_conn(),
        filename=filename,
        size_bytes=size_bytes,
        capture_time=capture_time,
        orig_filename=orig_filename,
        sample_jpeg_bytes=sample_bytes,
        space=clean_space,
    )
    for m in matches:
        aid = m["id"]
        tname = m.get("thumb_name")
        m["thumb_url"] = f"/thumb/{tname}" if tname else f"/thumb/asset/{aid}"
        m["preview_url"] = f"/preview/{aid}"
        m["file_url"] = f"/file/{aid}"
    return {"matches": matches}


@app.post("/api/stacks/repair")
def api_stacks_repair() -> Dict[str, Any]:
    conn = get_conn()
    hidden = repair_all_stacks(conn)
    b_cnt = int(conn.execute("SELECT COUNT(DISTINCT burst_group_id) FROM assets WHERE burst_group_id != ''").fetchone()[0])
    b_hid = int(conn.execute("SELECT COUNT(*) FROM assets WHERE burst_hidden = 1").fetchone()[0])
    invalidate_caches(spaces_only=True)
    return {"ok": True, "stacked_raw_hidden": hidden, "burst_groups": b_cnt, "burst_hidden": b_hid}


@app.get("/api/stacks/pair/{asset_id}")
def api_get_pair_members(asset_id: int) -> Dict[str, Any]:
    """Return expanded RAW+JPG pair members for an asset with full lightbox-compatible fields."""
    conn = get_conn()
    row = conn.execute(
        """
        SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes,
               capture_time, time_calibrated, rating, thumb_name, tags_json, stack_hidden
        FROM assets WHERE id = ?
        """,
        (asset_id,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Asset not found")
    partners = get_stack_partners(conn, asset_id)
    ids = [int(row[0])] + [int(p["id"]) for p in partners]
    ph = ",".join("?" for _ in ids)
    all_rows = conn.execute(
        f"""
        SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes,
               capture_time, time_calibrated, rating, thumb_name, tags_json, stack_hidden
        FROM assets WHERE id IN ({ph})
        ORDER BY stack_hidden ASC, id ASC
        """,
        ids,
    ).fetchall()
    items: List[Dict[str, Any]] = []
    for r in all_rows:
        aid = int(r[0])
        tname = r[10]
        pkind = r[5]
        ext_low = (r[4] or "").lower()
        turl = f"/thumb/{tname}" if tname else f"/thumb/asset/{aid}"
        items.append(
            {
                "id": aid,
                "path": r[1],
                "filename": r[2],
                "dir_path": r[3],
                "ext": r[4],
                "primary_kind": pkind,
                "size_bytes": r[6],
                "size_mb": round((r[6] or 0) / 1048576.0, 2),
                "capture_time": r[7],
                "time_calibrated": bool(r[8]),
                "rating": int(r[9] or 0),
                "thumb_url": turl,
                "preview_url": f"/preview/{aid}" if pkind == "photo" else turl,
                "file_url": f"/file/{aid}",
                "tags": json.loads(r[11] or "[]"),
                "is_raw": ext_low in RAW_EXTS,
                "is_primary": int(r[12] or 0) == 0,
            }
        )
    return {"asset_id": asset_id, "count": len(items), "items": items}


@app.get("/api/stacks/burst/{group_id}")
def api_get_burst_members(group_id: str) -> Dict[str, Any]:
    items = get_burst_members(get_conn(), group_id)
    if not items:
        raise HTTPException(status_code=404, detail="Burst stack not found")
    return {"burst_group_id": group_id, "count": len(items), "items": items}


class BurstCoverRequest(BaseModel):
    asset_id: int
    pin: bool = True


class ManualStackCreateRequest(BaseModel):
    asset_ids: List[int]


class ManualUnstackRequest(BaseModel):
    group_id: str = ""
    asset_ids: List[int] = []


class ScraperConfigRequest(BaseModel):
    mode: Optional[str] = None
    hot_interval_sec: Optional[int] = None
    warm_interval_sec: Optional[int] = None
    idle_sleep_min: Optional[int] = None
    daily_patrol_hour: Optional[int] = None
    daily_patrol_minute: Optional[int] = None


class ScraperPatrolRequest(BaseModel):
    full_depth: bool = True


@app.post("/api/stacks/burst/{group_id}/cover")
def api_set_burst_cover(group_id: str, req: BurstCoverRequest) -> Dict[str, Any]:
    try:
        res = set_burst_cover(get_conn(), group_id, req.asset_id, pin=req.pin)
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    invalidate_caches(spaces_only=True)
    return res


@app.post("/api/stacks/manual/create")
def api_manual_stack_create(req: ManualStackCreateRequest) -> Dict[str, Any]:
    try:
        res = manual_create_stack(get_conn(), req.asset_ids)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    invalidate_caches(spaces_only=True)
    return res


@app.post("/api/stacks/manual/unstack")
def api_manual_unstack(req: ManualUnstackRequest) -> Dict[str, Any]:
    try:
        res = manual_unstack(get_conn(), group_id=req.group_id, asset_ids=req.asset_ids)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    invalidate_caches(spaces_only=True)
    return res


@app.get("/api/scraper/status")
def api_scraper_status() -> Dict[str, Any]:
    return SMART_SCRAPER.get_status()


@app.post("/api/scraper/config")
def api_scraper_config(req: ScraperConfigRequest) -> Dict[str, Any]:
    raw_d = req.model_dump() if hasattr(req, "model_dump") else req.dict()
    patch = {k: v for k, v in raw_d.items() if v is not None}
    updated = SMART_SCRAPER.update_config(patch)
    APP_CFG["smart_scraper"] = updated
    save_config(APP_CFG)
    return {"ok": True, "config": updated, "status": SMART_SCRAPER.get_status()}


@app.post("/api/scraper/patrol")
def api_scraper_patrol(req: ScraperPatrolRequest) -> Dict[str, Any]:
    return SMART_SCRAPER.trigger_patrol_now(full_depth=req.full_depth)


@app.get("/api/scraper/stream")
async def api_scraper_stream(request: Request) -> StreamingResponse:
    """Real-time SSE event stream for zero-perception background scraping deltas."""
    q = SMART_SCRAPER.subscribe_sse()

    async def _gen():
        try:
            init_payload = json.dumps(SMART_SCRAPER.get_status(), ensure_ascii=False)
            yield f"event: scraper_status\ndata: {init_payload}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.to_thread(q.get, True, 20.0)
                    ev_type = str(msg.get("type") or "library_delta")
                    yield f"event: {ev_type}\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n"
                except std_queue.Empty:
                    yield ": keepalive\n\n"
        finally:
            SMART_SCRAPER.unsubscribe_sse(q)

    return StreamingResponse(
        _gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


# ---- Wireless Camera FTP Field Ingest & SSE Live Tether Deck ----

def _on_tether_file_received(dest_path: Path, quick_hash: str) -> Optional[Dict[str, Any]]:
    try:
        conn = get_conn()
        item = fs_mod._index_any_file_to_db(conn, dest_path)
        if item and item.get("id"):
            conn.execute("UPDATE assets SET quick_hash = ? WHERE id = ?", (quick_hash, int(item["id"])))
            conn.commit()
        recompute_stack_for_dirs(conn, [str(dest_path.parent)])
        invalidate_caches(spaces_only=False, clear_disk_subdirs=True)
        return item
    except Exception:
        return None


TETHER_MANAGER.set_ingest_callback(_on_tether_file_received)


@app.get("/api/tether/status")
def api_tether_status() -> Dict[str, Any]:
    return TETHER_MANAGER.status()


@app.post("/api/tether/ftp/start")
def api_tether_ftp_start(req: TetherFtpStartRequest) -> Dict[str, Any]:
    dest_dir = req.dest_dir.strip()
    if not dest_dir:
        base = SHOOT_PREFIX or (get_configured_roots(APP_CFG)[0] if get_configured_roots(APP_CFG) else str(DB_PATH.parent / "tether"))
        now = time.localtime()
        year = time.strftime("%Y", now)
        ym = time.strftime("%Y%m", now)
        md = time.strftime("%m%d", now)
        safe_ev = re.sub(r'[\\/:*?"<>|]+', "_", (req.event_name or "Live").strip()) or "Live"
        safe_dev = re.sub(r'[\\/:*?"<>|]+', "_", (req.device_label or "sony").strip()) or "sony"
        dest_dir = str(Path(base) / year / f"{year}_PIC" / ym / f"{md}-{safe_ev}" / safe_dev / "DCIM" / "FTP_LIVE")
    try:
        return TETHER_MANAGER.start_ftp(
            dest_dir=dest_dir,
            port=req.port or int(APP_CFG.get("tether_ftp_port", 2121)),
            passive_start=req.passive_start or int(APP_CFG.get("tether_passive_start", 50000)),
            passive_end=req.passive_end or int(APP_CFG.get("tether_passive_end", 50020)),
            bind_ip=req.bind_ip,
            username=req.username,
            password=req.password,
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/tether/ftp/stop")
def api_tether_ftp_stop() -> Dict[str, Any]:
    return TETHER_MANAGER.stop_ftp()


@app.get("/api/tether/stream")
async def api_tether_stream(request: Request) -> StreamingResponse:
    """Real-time SSE event stream (excluded from GZipMiddleware via SelectiveGZipMiddleware)."""
    q = TETHER_MANAGER.subscribe_sse()

    async def _gen():
        try:
            init_payload = json.dumps(TETHER_MANAGER.status(), ensure_ascii=False)
            yield f"event: tether_status\ndata: {init_payload}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.to_thread(q.get, True, 15.0)
                    yield f"event: {msg['event']}\ndata: {json.dumps(msg['data'], ensure_ascii=False)}\n\n"
                except std_queue.Empty:
                    yield ": keepalive\n\n"
        finally:
            TETHER_MANAGER.unsubscribe_sse(q)

    return StreamingResponse(
        _gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


# ---- Server-Side Single-Writer Agent / MCP Bridge Endpoints (P0-1, P0-3, P0-7) ----

def _require_mcp_enabled(request: Request) -> str:
    if not APP_CFG.get("mcp_enabled", False):
        raise HTTPException(
            status_code=403,
            detail="MCP interface is currently disabled (`mcp_enabled=false`). Enable it in Settings (🔐) on localhost.",
        )
    actor = (request.headers.get("x-hikawa-actor") or "mcp_agent").strip()[:64]
    return actor


def _check_mcp_space(space: str) -> str:
    clean = _resolve_space_id(space)
    priv_ids = get_private_space_ids(APP_CFG)
    if clean in priv_ids and not APP_CFG.get("mcp_allow_private", False):
        raise HTTPException(
            status_code=403,
            detail="Private space is blocked for MCP by default (`mcp_allow_private=false`).",
        )
    return clean


@app.post("/api/mcp/config")
def api_mcp_config(req: McpConfigRequest, request: Request) -> Dict[str, Any]:
    _require_localhost(request)
    if req.mcp_enabled is not None:
        APP_CFG["mcp_enabled"] = bool(req.mcp_enabled)
    if req.mcp_allow_private is not None:
        APP_CFG["mcp_allow_private"] = bool(req.mcp_allow_private)
    save_config(APP_CFG)
    return {
        "ok": True,
        "mcp_enabled": bool(APP_CFG["mcp_enabled"]),
        "mcp_allow_private": bool(APP_CFG["mcp_allow_private"]),
    }


@app.get("/api/agent/overview")
def api_agent_overview(request: Request) -> Dict[str, Any]:
    actor = _require_mcp_enabled(request)
    conn = get_conn()
    counts = _compute_info_counts()
    allow_priv = bool(APP_CFG.get("mcp_allow_private", False))
    priv_ids = get_private_space_ids(APP_CFG)
    vols = [v for v in list_volumes(conn) if allow_priv or v["space"] not in priv_ids]
    default_sp = _resolve_space_id("shoot")
    tags_shoot = _compute_tags(default_sp, [])
    ns_summary = {k: len(v) for k, v in tags_shoot.get("namespaces", {}).items()}
    log_mcp_audit(conn, actor, "mh_library_overview", default_sp, {"volumes": len(vols)})
    visible_counts = {
        lib["id"]: (counts.get(lib["id"], 0) if (allow_priv or not lib.get("is_private")) else None)
        for lib in _get_libraries()
    }
    return {
        "version": "1.2.0",
        "policy": {
            "default_space": default_sp,
            "private_allowed": allow_priv,
            "private_contact_sheet_allowed": False,
            "permanent_delete_allowed": False,
        },
        "counts": visible_counts,
        "libraries": [l for l in _enrich_libraries_payload(counts) if allow_priv or not l.get("is_private")],
        "volumes": vols,
        "shoot_tag_namespaces": ns_summary,
        "tether_running": bool(TETHER_MANAGER.status().get("running", False)),
    }


@app.get("/api/agent/search")
def api_agent_search(
    request: Request,
    q: str = Query(default=""),
    space: str = Query(default="shoot"),
    include: str = Query(default=""),
    exclude: str = Query(default=""),
    folders: str = Query(default=""),
    min_rating: int = Query(default=0),
    sort: str = Query(default="time_desc"),
    stack_pairs: bool = Query(default=True),
    limit: int = Query(default=40, le=100),
) -> Response:
    _require_mcp_enabled(request)
    clean_space = _check_mcp_space(space)
    inc_list = [x.strip() for x in include.split(",") if x.strip()]
    exc_list = [x.strip() for x in exclude.split(",") if x.strip()]
    f_list = [x.strip() for x in folders.split(",") if x.strip()]
    return api_assets(
        request=request,
        space=clean_space,
        folders=f_list,
        include=inc_list,
        exclude=exc_list,
        q=q,
        min_rating=min_rating,
        sort=sort,
        limit=min(100, max(1, limit)),
        offset=0,
        cursor="",
        stack_pairs=stack_pairs,
        volume_id="",
    )


@app.get("/api/agent/browse")
def api_agent_browse(
    request: Request,
    path: str = Query(default=""),
    space: str = Query(default="shoot"),
    recursive: bool = Query(default=False),
    kind: str = Query(default=""),
    stack_pairs: bool = Query(default=True),
    limit: int = Query(default=60, le=100),
) -> Response:
    _require_mcp_enabled(request)
    clean_space = _check_mcp_space(space)
    return api_browse(
        request=request,
        space=clean_space,
        dir=path,
        q="",
        recursive=recursive,
        kind=kind,
        min_rating=0,
        sort="time_desc",
        limit=min(100, max(1, limit)),
        offset=0,
        cursor="",
        stack_pairs=stack_pairs,
    )


@app.get("/api/agent/asset/{asset_id}")
def api_agent_asset_detail(asset_id: int, request: Request) -> Dict[str, Any]:
    _require_mcp_enabled(request)
    conn = get_conn()
    row = conn.execute(
        "SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, capture_time, rating, tags_json, space, film_sim, lens_model FROM assets WHERE id = ?",
        (asset_id,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Asset not found")
    _check_mcp_space(str(row[10] or "private"))
    partners = get_stack_partners(conn, asset_id)
    return {
        "id": row[0],
        "path": row[1],
        "filename": row[2],
        "dir_path": row[3],
        "ext": row[4],
        "primary_kind": row[5],
        "size_mb": round((row[6] or 0) / 1048576.0, 2),
        "capture_time": row[7],
        "rating": row[8],
        "tags": json.loads(row[9] or "[]"),
        "space": row[10],
        "film_sim": row[11] or "",
        "lens_model": row[12] or "",
        "has_xmp": Path(f"{row[1]}.xmp").exists(),
        "stack_partners": partners,
    }


@app.post("/api/agent/contact_sheet")
def api_agent_contact_sheet(req: AgentContactSheetRequest, request: Request) -> Dict[str, Any]:
    actor = _require_mcp_enabled(request)
    try:
        return render_contact_sheet_b64(
            get_conn(),
            asset_ids=req.asset_ids,
            thumbs_dir=THUMB_DIR,
            previews_dir=PREVIEW_DIR,
            tile_px=req.tile_px,
            actor=actor,
            private_spaces=get_private_space_ids(APP_CFG),
        )
    except PermissionError as pe:
        raise HTTPException(status_code=403, detail=str(pe))
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))


@app.post("/api/agent/ingest_preview")
def api_agent_ingest_preview(req: IngestScanRequest, request: Request) -> Dict[str, Any]:
    actor = _require_mcp_enabled(request)
    conn = get_conn()
    try:
        res = scan_ingest_source(
            conn,
            source_root=req.source_root,
            cfg=APP_CFG,
            dest_root=req.dest_root,
            event_name=req.event_name,
            device_override=req.device_override,
            include_sony_video=req.include_sony_video,
        )
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    log_mcp_audit(conn, actor, "mh_ingest_preview", "shoot", {"source_root": req.source_root, "total": res["summary"]["total"]})
    return res


@app.post("/api/agent/plan")
def api_agent_plan(req: AgentPlanRequest, request: Request) -> Dict[str, Any]:
    actor = _require_mcp_enabled(request)
    try:
        return create_agent_plan(
            get_conn(),
            op_type=req.op_type,
            payload=req.payload,
            allow_private=bool(APP_CFG.get("mcp_allow_private", False)),
            actor=actor,
            private_spaces=get_private_space_ids(APP_CFG),
        )
    except PermissionError as pe:
        raise HTTPException(status_code=403, detail=str(pe))
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))


@app.post("/api/agent/commit")
def api_agent_commit(req: AgentCommitRequest, request: Request) -> Dict[str, Any]:
    _require_mcp_enabled(request)
    allowed = get_configured_roots(APP_CFG)

    class _BoundFs:
        @staticmethod
        def rename_entry(conn, *, target_type, asset_id, folder_path, new_name):
            return fs_rename_entry(
                conn, target_type, new_name, allowed,
                asset_id=asset_id, folder_path=folder_path,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=True,
            )

        @staticmethod
        def transfer_entries(conn, *, mode, dest_dir, asset_ids, folder_paths, conflict):
            return fs_transfer_entries(
                conn, mode, dest_dir, asset_ids, folder_paths, conflict, allowed,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=True,
            )

        @staticmethod
        def delete_entries(conn, *, asset_ids, folder_paths, permanent):
            return fs_delete_entries(
                conn, asset_ids, folder_paths, False, allowed,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=True,
            )

        @staticmethod
        def restore_trash_entry(conn, *, trash_id):
            return fs_restore_trash_entry(conn, trash_id, allowed)

    try:
        res = commit_agent_plan(
            get_conn(),
            plan_id=req.plan_id,
            fs_mod=_BoundFs,
            apply_tag_fn=lambda aids, add_t, rem_t, rat: _apply_tag_update_internal(aids, add_t, rem_t, rat, sync_pair=True),
            cfg=APP_CFG,
        )
    except RuntimeError as re_err:
        if str(re_err).startswith("CONFLICT_ABORT:"):
            raise HTTPException(status_code=409, detail=str(re_err))
        raise HTTPException(status_code=500, detail=str(re_err))
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))

    invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)
    return res


@app.get("/api/agent/transactions")
def api_agent_transactions(request: Request, limit: int = Query(default=20, le=100)) -> Dict[str, Any]:
    _require_mcp_enabled(request)
    return {"transactions": list_agent_transactions(get_conn(), limit=limit)}


@app.post("/api/agent/undo")
def api_agent_undo(req: AgentUndoRequest, request: Request) -> Dict[str, Any]:
    _require_mcp_enabled(request)
    allowed = get_configured_roots(APP_CFG)

    class _BoundFs:
        @staticmethod
        def rename_entry(conn, *, target_type, asset_id, folder_path, new_name):
            return fs_rename_entry(
                conn, target_type, new_name, allowed,
                asset_id=asset_id, folder_path=folder_path,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=False,
            )

        @staticmethod
        def transfer_entries(conn, *, mode, dest_dir, asset_ids, folder_paths, conflict):
            return fs_transfer_entries(
                conn, mode, dest_dir, asset_ids, folder_paths, conflict, allowed,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=False,
            )

        @staticmethod
        def delete_entries(conn, *, asset_ids, folder_paths, permanent):
            return fs_delete_entries(
                conn, asset_ids, folder_paths, False, allowed,
                bookmarks_io=(_load_bookmarks_file, _save_bookmarks_file),
                sync_pair=False,
            )

        @staticmethod
        def restore_trash_entry(conn, *, trash_id):
            return fs_restore_trash_entry(conn, trash_id, allowed)

    try:
        res = undo_agent_transaction(get_conn(), txn_id=req.txn_id, fs_mod=_BoundFs)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))

    invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)
    return res


_INDEX_HTML_PATH = Path(__file__).resolve().parent / "web" / "index.html"
_INDEX_HTML_CACHE: tuple[float, str] = (0.0, "")


@app.get("/", response_class=HTMLResponse)
def index_page() -> str:
    global _INDEX_HTML_CACHE
    st_mtime = _INDEX_HTML_PATH.stat().st_mtime
    if _INDEX_HTML_CACHE[0] != st_mtime or not _INDEX_HTML_CACHE[1]:
        _INDEX_HTML_CACHE = (st_mtime, _INDEX_HTML_PATH.read_bytes().decode("utf-8"))
    return _INDEX_HTML_CACHE[1]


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
    print(f"Hikawa MediaHub v1.2.0 listening on http://{lan_ip}:{SERVER_PORT} (local: http://127.0.0.1:{SERVER_PORT})")
    uvicorn.run(app, host=APP_CFG.get("host", "0.0.0.0"), port=SERVER_PORT, log_level="warning", use_colors=False)
