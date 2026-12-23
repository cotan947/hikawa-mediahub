#!/usr/bin/env python3
"""
Folder View File & Folder CRUD Manager for Hikawa MediaHub v1.1.0.

Provides atomic, security-hardened filesystem operations synchronized with
SQLite (assets + asset_tags + assets_fts), XMP sidecars, and bookmarks:
  - Create folder & create text/markdown note file
  - Streaming multi-file upload with conflict handling & instant indexing
  - Rename file or folder (with .xmp sidecar & descendant DB path rewrite)
  - Move / Copy mixed files and folders (with fast DB metadata cloning)
  - Safe Trash delete with 1-click Undo restore (or explicit permanent delete)
  - Fast cached os.scandir() empty-folder discovery & entry property stats
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, BinaryIO, Callable, Dict, List, Optional, Tuple

from fastapi import HTTPException

from config_manager import normalize_win_path
from media_tag_engine import (
    ALL_SUPPORTED_EXTS,
    IGNORED_DIR_NAMES,
    classify_file,
    index_single_file,
    upsert_asset,
)
from stack_manager import get_stack_partners, recompute_stack_for_dirs

TRASH_DIR_NAME = ".mediahub_trash"


def _expand_ids_with_partners(conn: sqlite3.Connection, asset_ids: List[int], sync_pair: bool) -> List[int]:
    if not sync_pair or not asset_ids:
        return list(asset_ids)
    out: List[int] = []
    seen = set()
    for aid in asset_ids:
        iaid = int(aid)
        if iaid not in seen:
            seen.add(iaid)
            out.append(iaid)
        for p in get_stack_partners(conn, iaid):
            pid = int(p["id"])
            if pid not in seen:
                seen.add(pid)
                out.append(pid)
    return out

_INVALID_NAME_RE = re.compile(r'[\\/:*?"<>|\x00-\x1f]')
_RESERVED_WIN_NAMES = {
    "con", "prn", "aux", "nul",
    "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8", "com9",
    "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
}

# Short-TTL cache for immediate disk subdirectories so empty folders appear fast
_DISK_SUBDIR_LOCK = threading.Lock()
_DISK_SUBDIR_CACHE: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
_DISK_SUBDIR_TTL_SEC = 15.0


def norm_path_key(path_str: str) -> str:
    return path_str.strip().replace("/", "\\").rstrip("\\").lower()


def _canonical_str(path_str: str) -> str:
    cleaned = normalize_win_path(path_str)
    if not cleaned:
        return ""
    try:
        return os.path.normpath(os.path.abspath(cleaned))
    except Exception:
        return cleaned


def is_same_or_descendant(candidate: str, ancestor: str) -> bool:
    """Return True if candidate equals ancestor or is strictly inside ancestor."""
    c = norm_path_key(_canonical_str(candidate))
    a = norm_path_key(_canonical_str(ancestor))
    if not c or not a:
        return False
    return c == a or c.startswith(a + "\\")


def validate_entry_name(name: str) -> str:
    """Validate a single file or folder name against traversal and Windows constraints."""
    clean = name.strip()
    if not clean or clean in (".", ".."):
        raise HTTPException(status_code=400, detail="Name cannot be empty or relative ('.', '..')")
    if _INVALID_NAME_RE.search(clean):
        raise HTTPException(status_code=400, detail="Name contains illegal path characters")
    if clean.endswith(".") or clean.endswith(" "):
        raise HTTPException(status_code=400, detail="Name cannot end with a trailing dot or space")
    stem_low = clean.split(".", 1)[0].lower()
    if stem_low in _RESERVED_WIN_NAMES:
        raise HTTPException(status_code=400, detail=f"Reserved filename not allowed: {clean}")
    if len(clean) > 220:
        raise HTTPException(status_code=400, detail="Name is too long (max 220 characters)")
    return clean


def find_owning_root(path_str: str, allowed_roots: List[str]) -> Optional[str]:
    """Return the deepest configured library root that contains path_str, or None."""
    if not allowed_roots:
        return None
    best: Optional[str] = None
    best_len = -1
    for r in allowed_roots:
        if not r.strip():
            continue
        if is_same_or_descendant(path_str, r):
            r_norm = _canonical_str(r)
            if len(r_norm) > best_len:
                best = r_norm
                best_len = len(r_norm)
    return best


def validate_managed_path(
    path_str: str,
    allowed_roots: List[str],
    *,
    allow_root: bool = True,
    must_exist: bool = False,
) -> Path:
    """Ensure target path is strictly within configured library roots and safe against traversal."""
    if not path_str or not path_str.strip():
        raise HTTPException(status_code=400, detail="Path cannot be empty")
    raw = path_str.strip()
    # Reject explicit parent-traversal segments before resolution
    parts = re.split(r"[\\/]+", raw)
    if ".." in parts:
        raise HTTPException(status_code=400, detail="Path traversal ('..') is not allowed")

    if not allowed_roots:
        raise HTTPException(status_code=400, detail="No storage library roots configured")

    canon = _canonical_str(raw)
    owning_root = find_owning_root(canon, allowed_roots)
    if not owning_root:
        raise HTTPException(status_code=403, detail="Target path is outside configured storage roots")

    # Never allow mutating the hidden trash folder directly
    if TRASH_DIR_NAME in [p.lower() for p in Path(canon).parts]:
        raise HTTPException(status_code=403, detail="Direct access to internal trash directory is forbidden")

    if not allow_root and norm_path_key(canon) == norm_path_key(owning_root):
        raise HTTPException(status_code=403, detail="Cannot rename, move, or delete a configured library root")

    p = Path(canon)
    if must_exist and not p.exists():
        raise HTTPException(status_code=404, detail=f"Path not found on disk: {p.name}")
    return p


def invalidate_disk_subdir_cache(dir_path: Optional[str] = None) -> None:
    with _DISK_SUBDIR_LOCK:
        if dir_path is None:
            _DISK_SUBDIR_CACHE.clear()
        else:
            key = norm_path_key(dir_path)
            _DISK_SUBDIR_CACHE.pop(key, None)


def list_disk_subdirs(dir_path: str, allowed_roots: List[str]) -> List[Dict[str, Any]]:
    """
    Fast cached immediate subdirectory discovery via os.scandir().
    Makes newly created empty folders visible immediately in Folder View.
    """
    if not dir_path or not find_owning_root(dir_path, allowed_roots):
        return []
    key = norm_path_key(dir_path)
    now = time.monotonic()
    with _DISK_SUBDIR_LOCK:
        cached = _DISK_SUBDIR_CACHE.get(key)
        if cached is not None and (now - cached[0]) < _DISK_SUBDIR_TTL_SEC:
            return cached[1]

    result: List[Dict[str, Any]] = []
    p = Path(dir_path)
    if p.exists() and p.is_dir():
        try:
            with os.scandir(p) as it:
                for entry in it:
                    name = entry.name
                    if name.startswith(".") or name.lower() in IGNORED_DIR_NAMES:
                        continue
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            full = normalize_win_path(entry.path)
                            result.append(
                                {
                                    "path": full,
                                    "name": name,
                                    "count": 0,
                                    "direct_count": 0,
                                    "total_bytes": 0,
                                    "cover_url": None,
                                    "is_empty": True,
                                }
                            )
                    except OSError:
                        continue
        except OSError:
            pass

    with _DISK_SUBDIR_LOCK:
        if len(_DISK_SUBDIR_CACHE) > 512:
            _DISK_SUBDIR_CACHE.clear()
        _DISK_SUBDIR_CACHE[key] = (now, result)
    return result


def safe_unique_dest(dest_dir: Path, filename: str) -> Path:
    cand = dest_dir / filename
    if not cand.exists():
        return cand
    stem = cand.stem
    suf = cand.suffix
    for i in range(1, 10000):
        c2 = dest_dir / f"{stem}_{i}{suf}"
        if not c2.exists():
            return c2
    return dest_dir / f"{stem}_{uuid.uuid4().hex[:6]}{suf}"


def _safe_unique_dir(dest_parent: Path, dirname: str) -> Path:
    cand = dest_parent / dirname
    if not cand.exists():
        return cand
    for i in range(1, 10000):
        c2 = dest_parent / f"{dirname}_{i}"
        if not c2.exists():
            return c2
    return dest_parent / f"{dirname}_{uuid.uuid4().hex[:6]}"


def _replace_path_prefix(full_path: str, old_prefix: str, new_prefix: str) -> str:
    """Case-insensitive Windows path prefix rewrite preserving trailing subpaths."""
    clean_full = full_path.replace("/", "\\")
    clean_old = old_prefix.replace("/", "\\").rstrip("\\")
    clean_new = new_prefix.replace("/", "\\").rstrip("\\")
    if clean_full.lower() == clean_old.lower():
        return clean_new
    if clean_full.lower().startswith(clean_old.lower() + "\\"):
        return clean_new + clean_full[len(clean_old):]
    return clean_full


def _sync_bookmarks_prefix(
    bookmarks_io: Optional[Tuple[Callable[[], List[Dict[str, Any]]], Callable[[List[Dict[str, Any]]], None]]],
    old_prefix: str,
    new_prefix: Optional[str],
) -> None:
    """Update or prune bookmarks when a folder is renamed, moved, or deleted."""
    if not bookmarks_io:
        return
    load_fn, save_fn = bookmarks_io
    items = load_fn()
    changed = False
    new_items: List[Dict[str, Any]] = []
    old_norm = norm_path_key(old_prefix)
    for bm in items:
        folders = list(bm.get("folders", []))
        updated_folders: List[str] = []
        for f in folders:
            fn = norm_path_key(f)
            if fn == old_norm or fn.startswith(old_norm + "\\"):
                changed = True
                if new_prefix is not None:
                    updated_folders.append(_replace_path_prefix(f, old_prefix, new_prefix))
            else:
                updated_folders.append(f)
        if updated_folders:
            bm_copy = dict(bm)
            bm_copy["folders"] = updated_folders
            new_items.append(bm_copy)
        else:
            changed = True
    if changed:
        save_fn(new_items)


def _index_any_file_to_db(conn: sqlite3.Connection, fpath: Path) -> Dict[str, Any]:
    """
    Index a newly created/uploaded file into SQLite.
    Uses full MediaTagEngine pipeline for supported media/docs, and falls back to
    a lightweight generic asset insert for arbitrary extensions so every uploaded
    file appears immediately in Folder View.
    """
    ext = fpath.suffix.lower()
    if ext in ALL_SUPPORTED_EXTS:
        res = index_single_file(conn, fpath, write_xmp=True, make_thumbs=True)
        if res and res.get("id"):
            recompute_stack_for_dirs(conn, [str(fpath.parent)])
            row = conn.execute(
                "SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, capture_time, rating, thumb_name, tags_json "
                "FROM assets WHERE id = ?",
                (res["id"],),
            ).fetchone()
            if row:
                return _row_to_item(row)

    st = fpath.stat()
    now_dt = datetime.fromtimestamp(st.st_mtime)
    tags, primary_kind = classify_file(fpath, {})
    tags.add(f"Time/{now_dt.strftime('%Y')}/{now_dt.strftime('%Y-%m')}")
    upsert_asset(
        conn,
        fpath,
        primary_kind,
        st.st_size,
        st.st_mtime,
        now_dt,
        False,
        tags,
        None,
    )
    row = conn.execute(
        "SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, capture_time, rating, thumb_name, tags_json "
        "FROM assets WHERE path = ?",
        (str(fpath),),
    ).fetchone()
    recompute_stack_for_dirs(conn, [str(fpath.parent)])
    return _row_to_item(row) if row else {"id": 0, "path": str(fpath), "filename": fpath.name}


def _row_to_item(r: sqlite3.Row) -> Dict[str, Any]:
    thumb_url = f"/thumb/{r['thumb_name']}" if r["thumb_name"] else f"/thumb/asset/{r['id']}"
    return {
        "id": r["id"],
        "path": r["path"],
        "filename": r["filename"],
        "dir_path": r["dir_path"],
        "ext": r["ext"],
        "primary_kind": r["primary_kind"],
        "size_mb": round(r["size_bytes"] / (1024 * 1024), 2),
        "capture_time": r["capture_time"],
        "time_calibrated": False,
        "rating": r["rating"],
        "thumb_url": thumb_url,
        "preview_url": f"/preview/{r['id']}" if r["primary_kind"] == "photo" else thumb_url,
        "file_url": f"/file/{r['id']}",
        "tags": json.loads(r["tags_json"]),
    }


def _clone_asset_row_in_db(conn: sqlite3.Connection, src_row: sqlite3.Row, dest_path: Path) -> int:
    """Fast O(1) SQLite metadata + tags clone for copied files without re-decoding media."""
    st = dest_path.stat()
    dest_dir_str = str(dest_path.parent)
    cur = conn.execute(
        """
        INSERT INTO assets (
            path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
            capture_time, time_calibrated, rating, thumb_name, tags_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(path) DO UPDATE SET
            filename=excluded.filename,
            dir_path=excluded.dir_path,
            size_bytes=excluded.size_bytes,
            mtime=excluded.mtime,
            rating=excluded.rating,
            thumb_name=excluded.thumb_name,
            tags_json=excluded.tags_json
        """,
        (
            str(dest_path),
            dest_path.name,
            dest_dir_str,
            dest_path.suffix.lower(),
            src_row["primary_kind"],
            st.st_size,
            st.st_mtime,
            src_row["capture_time"],
            src_row["time_calibrated"],
            src_row["rating"],
            src_row["thumb_name"],
            src_row["tags_json"],
        ),
    )
    new_id = int(
        conn.execute("SELECT id FROM assets WHERE path = ?", (str(dest_path),)).fetchone()[0]
    )
    conn.execute("DELETE FROM asset_tags WHERE asset_id = ?", (new_id,))
    tag_rows = conn.execute(
        "SELECT tag FROM asset_tags WHERE asset_id = ?", (src_row["id"],)
    ).fetchall()
    if tag_rows:
        conn.executemany(
            "INSERT OR IGNORE INTO asset_tags (asset_id, tag) VALUES (?, ?)",
            [(new_id, tr[0]) for tr in tag_rows],
        )
    return new_id


def create_folder(parent_dir: str, name: str, allowed_roots: List[str]) -> Dict[str, Any]:
    parent = validate_managed_path(parent_dir, allowed_roots, allow_root=True, must_exist=True)
    if not parent.is_dir():
        raise HTTPException(status_code=400, detail="Parent path is not a directory")
    clean_name = validate_entry_name(name)
    target = parent / clean_name
    if target.exists():
        raise HTTPException(status_code=409, detail=f"Folder already exists: {clean_name}")
    try:
        target.mkdir(parents=False, exist_ok=False)
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"Failed to create folder: {exc}") from exc

    invalidate_disk_subdir_cache(str(parent))
    full_str = normalize_win_path(str(target))
    return {
        "ok": True,
        "folder": {
            "path": full_str,
            "name": clean_name,
            "count": 0,
            "direct_count": 0,
            "total_bytes": 0,
            "cover_url": None,
            "is_empty": True,
        },
    }


def create_text_file(
    conn: sqlite3.Connection,
    parent_dir: str,
    filename: str,
    content: str,
    allowed_roots: List[str],
    overwrite: bool = False,
) -> Dict[str, Any]:
    parent = validate_managed_path(parent_dir, allowed_roots, allow_root=True, must_exist=True)
    if not parent.is_dir():
        raise HTTPException(status_code=400, detail="Parent path is not a directory")
    clean_name = validate_entry_name(filename)
    if "." not in clean_name:
        clean_name += ".md"
    target = parent / clean_name
    if target.exists() and not overwrite:
        raise HTTPException(status_code=409, detail=f"File already exists: {clean_name}")
    try:
        target.write_text(content, encoding="utf-8")
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"Failed to write file: {exc}") from exc

    item = _index_any_file_to_db(conn, target)
    conn.commit()
    return {"ok": True, "item": item}


def save_uploaded_stream(
    conn: sqlite3.Connection,
    target_dir: str,
    original_filename: str,
    stream: BinaryIO,
    conflict: str,
    allowed_roots: List[str],
) -> Dict[str, Any]:
    parent = validate_managed_path(target_dir, allowed_roots, allow_root=True, must_exist=True)
    if not parent.is_dir():
        raise HTTPException(status_code=400, detail="Target path is not a directory")

    base_name = Path(original_filename.replace("\\", "/")).name
    clean_name = validate_entry_name(base_name)
    dest = parent / clean_name

    if dest.exists():
        if conflict == "skip":
            return {"status": "skipped", "filename": clean_name}
        if conflict == "rename":
            dest = safe_unique_dest(parent, clean_name)
        elif conflict != "overwrite":
            dest = safe_unique_dest(parent, clean_name)

    # Atomic temp write + replace so partial uploads never leave corrupted files
    tmp_path = parent / f".mh_upload_{uuid.uuid4().hex[:10]}.tmp"
    bytes_written = 0
    try:
        with open(tmp_path, "wb") as out:
            while True:
                chunk = stream.read(1024 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                bytes_written += len(chunk)
        os.replace(tmp_path, dest)
    except Exception as exc:
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception:
            pass
        raise HTTPException(status_code=500, detail=f"Upload failed for {clean_name}: {exc}") from exc

    item = _index_any_file_to_db(conn, dest)
    conn.commit()
    return {"status": "uploaded", "bytes": bytes_written, "item": item}


def rename_entry(
    conn: sqlite3.Connection,
    target_type: str,
    new_name: str,
    allowed_roots: List[str],
    *,
    asset_id: Optional[int] = None,
    folder_path: str = "",
    bookmarks_io: Optional[Tuple[Callable[[], List[Dict[str, Any]]], Callable[[List[Dict[str, Any]]], None]]] = None,
    sync_pair: bool = False,
) -> Dict[str, Any]:
    clean_new = validate_entry_name(new_name)

    if target_type == "file":
        if asset_id is None:
            raise HTTPException(status_code=400, detail="asset_id is required for file rename")
        row = conn.execute("SELECT id, path, filename, dir_path FROM assets WHERE id = ?", (asset_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="File asset not found")
        partners = get_stack_partners(conn, asset_id) if sync_pair else []
        src = validate_managed_path(row["path"], allowed_roots, allow_root=False, must_exist=True)
        dest = src.parent / clean_new
        if norm_path_key(str(src)) == norm_path_key(str(dest)):
            if src.name == clean_new:
                return {"ok": True, "target_type": "file", "id": asset_id, "path": str(src), "filename": src.name}
            # Case-only rename on Windows needs an intermediate name
            tmp = src.parent / f".mh_ren_{uuid.uuid4().hex[:8]}{src.suffix}"
            os.rename(src, tmp)
            os.rename(tmp, dest)
        else:
            if dest.exists():
                raise HTTPException(status_code=409, detail=f"A file named '{clean_new}' already exists")
            os.rename(src, dest)

        # Rename accompanying XMP sidecar if present
        src_xmp = Path(f"{src}.xmp")
        if src_xmp.exists():
            dest_xmp = Path(f"{dest}.xmp")
            try:
                if norm_path_key(str(src_xmp)) == norm_path_key(str(dest_xmp)):
                    tmp_x = src.parent / f".mh_xmp_{uuid.uuid4().hex[:8]}.xmp"
                    os.rename(src_xmp, tmp_x)
                    os.rename(tmp_x, dest_xmp)
                else:
                    shutil.move(str(src_xmp), str(dest_xmp))
            except OSError:
                pass

        conn.execute(
            "UPDATE assets SET path = ?, filename = ?, ext = ? WHERE id = ?",
            (str(dest), dest.name, dest.suffix.lower(), asset_id),
        )
        synced_partners: List[str] = []
        new_stem = dest.stem
        for pt in partners:
            try:
                psrc = validate_managed_path(pt["path"], allowed_roots, allow_root=False, must_exist=True)
                pdest = psrc.parent / f"{new_stem}{psrc.suffix}"
                if norm_path_key(str(psrc)) != norm_path_key(str(pdest)) and not pdest.exists():
                    os.rename(psrc, pdest)
                    psrc_xmp = Path(f"{psrc}.xmp")
                    if psrc_xmp.exists():
                        shutil.move(str(psrc_xmp), f"{pdest}.xmp")
                    conn.execute(
                        "UPDATE assets SET path = ?, filename = ?, ext = ? WHERE id = ?",
                        (str(pdest), pdest.name, pdest.suffix.lower(), int(pt["id"])),
                    )
                    synced_partners.append(pdest.name)
            except Exception:
                pass
        conn.commit()
        recompute_stack_for_dirs(conn, [str(src.parent)])
        return {
            "ok": True,
            "target_type": "file",
            "id": asset_id,
            "old_path": str(src),
            "path": str(dest),
            "new_path": str(dest),
            "filename": dest.name,
            "synced_partners": synced_partners,
        }

    if target_type == "folder":
        src_dir = validate_managed_path(folder_path, allowed_roots, allow_root=False, must_exist=True)
        if not src_dir.is_dir():
            raise HTTPException(status_code=400, detail="Target path is not a folder")
        dest_dir = src_dir.parent / clean_new
        if norm_path_key(str(src_dir)) == norm_path_key(str(dest_dir)):
            if src_dir.name == clean_new:
                return {"ok": True, "target_type": "folder", "old_path": str(src_dir), "path": str(src_dir), "name": src_dir.name, "updated_assets": 0}
            tmp = src_dir.parent / f".mh_dren_{uuid.uuid4().hex[:8]}"
            os.rename(src_dir, tmp)
            os.rename(tmp, dest_dir)
        else:
            if dest_dir.exists():
                raise HTTPException(status_code=409, detail=f"A folder named '{clean_new}' already exists")
            os.rename(src_dir, dest_dir)

        old_str = normalize_win_path(str(src_dir))
        new_str = normalize_win_path(str(dest_dir))
        old_norm = norm_path_key(old_str)
        prefix_lo = old_norm + "\\"
        prefix_hi = old_norm + "]"

        rows = conn.execute(
            "SELECT id, path, dir_path FROM assets WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)",
            (old_norm, prefix_lo, prefix_hi),
        ).fetchall()
        updates = []
        for r in rows:
            np = _replace_path_prefix(r["path"], old_str, new_str)
            nd = _replace_path_prefix(r["dir_path"], old_str, new_str)
            updates.append((np, nd, norm_path_key(nd), r["id"]))
        if updates:
            conn.executemany(
                "UPDATE assets SET path = ?, dir_path = ?, dir_norm = ? WHERE id = ?",
                updates,
            )
        conn.commit()
        if updates:
            recompute_stack_for_dirs(conn, {u[1] for u in updates})
        _sync_bookmarks_prefix(bookmarks_io, old_str, new_str)
        invalidate_disk_subdir_cache(str(src_dir.parent))
        invalidate_disk_subdir_cache(old_str)
        return {
            "ok": True,
            "target_type": "folder",
            "old_path": old_str,
            "path": new_str,
            "new_path": new_str,
            "name": dest_dir.name,
            "updated_assets": len(updates),
        }

    raise HTTPException(status_code=400, detail=f"Invalid target_type: {target_type}")


def transfer_entries(
    conn: sqlite3.Connection,
    mode: str,
    dest_dir: str,
    asset_ids: List[int],
    folder_paths: List[str],
    conflict: str,
    allowed_roots: List[str],
    bookmarks_io: Optional[Tuple[Callable[[], List[Dict[str, Any]]], Callable[[List[Dict[str, Any]]], None]]] = None,
    sync_pair: bool = False,
) -> Dict[str, Any]:
    """Move or copy mixed files and folders into dest_dir with full DB + XMP sync."""
    if mode not in ("move", "copy"):
        raise HTTPException(status_code=400, detail="mode must be 'move' or 'copy'")
    dest_root = validate_managed_path(dest_dir, allowed_roots, allow_root=True, must_exist=True)
    if not dest_root.is_dir():
        raise HTTPException(status_code=400, detail="Destination is not a directory")

    asset_ids = _expand_ids_with_partners(conn, asset_ids, sync_pair)
    moved_files = 0
    moved_folders = 0
    skipped = 0
    errors: List[str] = []
    affected_ids: List[int] = []
    created_paths: List[str] = []
    touched_dirs = {str(dest_root)}

    # 1. Process individual files
    if asset_ids:
        placeholders = ",".join("?" for _ in asset_ids)
        rows = conn.execute(
            f"""
            SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
                   capture_time, time_calibrated, rating, thumb_name, tags_json
            FROM assets WHERE id IN ({placeholders})
            """,
            asset_ids,
        ).fetchall()
        for r in rows:
            try:
                src = validate_managed_path(r["path"], allowed_roots, allow_root=False, must_exist=True)
                if mode == "move" and norm_path_key(str(src.parent)) == norm_path_key(str(dest_root)):
                    skipped += 1
                    continue
                target = dest_root / src.name
                if target.exists():
                    if conflict == "skip":
                        skipped += 1
                        continue
                    if conflict == "overwrite" and norm_path_key(str(target)) != norm_path_key(str(src)):
                        target.unlink(missing_ok=True)
                    else:
                        target = safe_unique_dest(dest_root, src.name)

                src_xmp = Path(f"{src}.xmp")
                dest_xmp = Path(f"{target}.xmp")
                if mode == "move":
                    touched_dirs.add(str(src.parent))
                    shutil.move(str(src), str(target))
                    if src_xmp.exists():
                        shutil.move(str(src_xmp), str(dest_xmp))
                    nd = normalize_win_path(str(dest_root))
                    conn.execute(
                        "UPDATE assets SET path = ?, filename = ?, dir_path = ?, dir_norm = ? WHERE id = ?",
                        (str(target), target.name, nd, norm_path_key(nd), r["id"]),
                    )
                    affected_ids.append(int(r["id"]))
                else:
                    shutil.copy2(str(src), str(target))
                    if src_xmp.exists():
                        shutil.copy2(str(src_xmp), str(dest_xmp))
                    new_id = _clone_asset_row_in_db(conn, r, target)
                    affected_ids.append(new_id)
                    created_paths.append(str(target))
                moved_files += 1
            except HTTPException as he:
                errors.append(f"{r['filename']}: {he.detail}")
            except Exception as exc:
                errors.append(f"{r['filename']}: {exc}")

    # 2. Process folders
    for raw_fp in folder_paths:
        if not raw_fp.strip():
            continue
        try:
            src_dir = validate_managed_path(raw_fp, allowed_roots, allow_root=False, must_exist=True)
            if not src_dir.is_dir():
                errors.append(f"{src_dir.name}: not a folder")
                continue
            if is_same_or_descendant(str(dest_root), str(src_dir)):
                errors.append(f"{src_dir.name}: cannot {mode} a folder into itself or its subfolder")
                continue
            if mode == "move" and norm_path_key(str(src_dir.parent)) == norm_path_key(str(dest_root)):
                skipped += 1
                continue

            target_dir = dest_root / src_dir.name
            if target_dir.exists():
                if conflict == "skip":
                    skipped += 1
                    continue
                target_dir = _safe_unique_dir(dest_root, src_dir.name)

            old_str = normalize_win_path(str(src_dir))
            new_str = normalize_win_path(str(target_dir))
            old_norm = norm_path_key(old_str)
            prefix_lo = old_norm + "\\"
            prefix_hi = old_norm + "]"

            desc_rows = conn.execute(
                """
                SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
                       capture_time, time_calibrated, rating, thumb_name, tags_json
                FROM assets
                WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)
                """,
                (old_norm, prefix_lo, prefix_hi),
            ).fetchall()

            if mode == "move":
                shutil.move(str(src_dir), str(target_dir))
                updates = []
                for dr in desc_rows:
                    np = _replace_path_prefix(dr["path"], old_str, new_str)
                    nd = _replace_path_prefix(dr["dir_path"], old_str, new_str)
                    updates.append((np, nd, norm_path_key(nd), dr["id"]))
                    affected_ids.append(int(dr["id"]))
                if updates:
                    conn.executemany(
                        "UPDATE assets SET path = ?, dir_path = ?, dir_norm = ? WHERE id = ?",
                        updates,
                    )
                _sync_bookmarks_prefix(bookmarks_io, old_str, new_str)
                invalidate_disk_subdir_cache(str(src_dir.parent))
                invalidate_disk_subdir_cache(old_str)
            else:
                shutil.copytree(str(src_dir), str(target_dir))
                for dr in desc_rows:
                    np = Path(_replace_path_prefix(dr["path"], old_str, new_str))
                    if np.exists():
                        new_id = _clone_asset_row_in_db(conn, dr, np)
                        affected_ids.append(new_id)

            invalidate_disk_subdir_cache(str(dest_root))
            moved_folders += 1
        except HTTPException as he:
            errors.append(f"{raw_fp}: {he.detail}")
        except Exception as exc:
            errors.append(f"{raw_fp}: {exc}")

    conn.commit()
    recompute_stack_for_dirs(conn, touched_dirs)
    return {
        "ok": True,
        "mode": mode,
        "dest_dir": normalize_win_path(str(dest_root)),
        "processed_files": moved_files,
        "processed_folders": moved_folders,
        "skipped": skipped,
        "affected_ids": affected_ids,
        "created_paths": created_paths,
        "errors": errors[:20],
    }


def _serialize_asset_with_tags(conn: sqlite3.Connection, row: sqlite3.Row) -> Dict[str, Any]:
    tags = [r[0] for r in conn.execute("SELECT tag FROM asset_tags WHERE asset_id = ?", (row["id"],)).fetchall()]
    return {
        "path": row["path"],
        "filename": row["filename"],
        "dir_path": row["dir_path"],
        "ext": row["ext"],
        "primary_kind": row["primary_kind"],
        "size_bytes": row["size_bytes"],
        "mtime": row["mtime"],
        "capture_time": row["capture_time"],
        "time_calibrated": row["time_calibrated"],
        "rating": row["rating"],
        "thumb_name": row["thumb_name"],
        "tags_json": row["tags_json"],
        "expanded_tags": tags,
    }


def delete_entries(
    conn: sqlite3.Connection,
    asset_ids: List[int],
    folder_paths: List[str],
    permanent: bool,
    allowed_roots: List[str],
    bookmarks_io: Optional[Tuple[Callable[[], List[Dict[str, Any]]], Callable[[List[Dict[str, Any]]], None]]] = None,
    sync_pair: bool = False,
) -> Dict[str, Any]:
    """
    Delete selected files and/or folders.
    When permanent=False (default), moves targets into <library_root>/.mediahub_trash/<trash_id>/
    with a full manifest for instant 1-click Undo restore via restore_trash_entry().
    """
    asset_ids = _expand_ids_with_partners(conn, asset_ids, sync_pair)
    trash_id = f"{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
    deleted_files = 0
    deleted_folders = 0
    removed_ids: List[int] = []
    errors: List[str] = []
    trash_manifests: Dict[str, Dict[str, Any]] = {}
    touched_dirs = set()

    def _get_trash_bucket(owning_root: str) -> Tuple[Path, Dict[str, Any]]:
        if owning_root not in trash_manifests:
            tdir = Path(owning_root) / TRASH_DIR_NAME / trash_id
            tdir.mkdir(parents=True, exist_ok=True)
            trash_manifests[owning_root] = {
                "trash_id": trash_id,
                "created_at": datetime.now().isoformat(timespec="seconds"),
                "root": owning_root,
                "entries": [],
                "assets": [],
                "_dir": tdir,
            }
        m = trash_manifests[owning_root]
        return m["_dir"], m

    # Pre-validate all folder paths fail-fast so security violations (403/400) raise immediately
    for raw_fp in folder_paths:
        if raw_fp.strip():
            validate_managed_path(raw_fp, allowed_roots, allow_root=False, must_exist=False)

    # 1. Delete files
    if asset_ids:
        placeholders = ",".join("?" for _ in asset_ids)
        rows = conn.execute(
            f"""
            SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
                   capture_time, time_calibrated, rating, thumb_name, tags_json
            FROM assets WHERE id IN ({placeholders})
            """,
            asset_ids,
        ).fetchall()
        for r in rows:
            try:
                src = validate_managed_path(r["path"], allowed_roots, allow_root=False, must_exist=False)
                owning = find_owning_root(str(src), allowed_roots)
                src_xmp = Path(f"{src}.xmp")
                if src.exists():
                    if permanent:
                        src.unlink(missing_ok=True)
                        if src_xmp.exists():
                            src_xmp.unlink(missing_ok=True)
                    else:
                        tdir, manifest = _get_trash_bucket(owning or str(src.parent))
                        stored_name = f"f_{len(manifest['entries'])}_{src.name}"
                        shutil.move(str(src), str(tdir / stored_name))
                        xmp_stored = None
                        if src_xmp.exists():
                            xmp_stored = f"{stored_name}.xmp"
                            shutil.move(str(src_xmp), str(tdir / xmp_stored))
                        manifest["entries"].append(
                            {
                                "kind": "file",
                                "orig_path": str(src),
                                "stored_name": stored_name,
                                "xmp_stored": xmp_stored,
                            }
                        )
                        manifest["assets"].append(_serialize_asset_with_tags(conn, r))
                conn.execute("DELETE FROM assets WHERE id = ?", (r["id"],))
                touched_dirs.add(str(src.parent))
                removed_ids.append(int(r["id"]))
                deleted_files += 1
            except HTTPException as he:
                errors.append(f"{r['filename']}: {he.detail}")
            except Exception as exc:
                errors.append(f"{r['filename']}: {exc}")

    # 2. Delete folders
    for raw_fp in folder_paths:
        if not raw_fp.strip():
            continue
        try:
            src_dir = validate_managed_path(raw_fp, allowed_roots, allow_root=False, must_exist=False)
            owning = find_owning_root(str(src_dir), allowed_roots)
            old_str = normalize_win_path(str(src_dir))
            old_norm = norm_path_key(old_str)
            prefix_lo = old_norm + "\\"
            prefix_hi = old_norm + "]"

            desc_rows = conn.execute(
                """
                SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
                       capture_time, time_calibrated, rating, thumb_name, tags_json
                FROM assets
                WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)
                """,
                (old_norm, prefix_lo, prefix_hi),
            ).fetchall()

            if src_dir.exists():
                if not src_dir.is_dir():
                    errors.append(f"{src_dir.name}: not a directory")
                    continue
                if permanent:
                    shutil.rmtree(str(src_dir))
                else:
                    tdir, manifest = _get_trash_bucket(owning or str(src_dir.parent))
                    stored_name = f"d_{len(manifest['entries'])}_{src_dir.name}"
                    shutil.move(str(src_dir), str(tdir / stored_name))
                    manifest["entries"].append(
                        {
                            "kind": "folder",
                            "orig_path": old_str,
                            "stored_name": stored_name,
                        }
                    )
                    for dr in desc_rows:
                        manifest["assets"].append(_serialize_asset_with_tags(conn, dr))

            if desc_rows:
                ids_to_del = [int(dr["id"]) for dr in desc_rows]
                ph = ",".join("?" for _ in ids_to_del)
                conn.execute(f"DELETE FROM assets WHERE id IN ({ph})", ids_to_del)
                removed_ids.extend(ids_to_del)

            _sync_bookmarks_prefix(bookmarks_io, old_str, None)
            invalidate_disk_subdir_cache(str(src_dir.parent))
            invalidate_disk_subdir_cache(old_str)
            deleted_folders += 1
        except HTTPException as he:
            errors.append(f"{raw_fp}: {he.detail}")
        except Exception as exc:
            errors.append(f"{raw_fp}: {exc}")

    # Persist trash manifests
    saved_trash_id: Optional[str] = None
    for owning_root, m in trash_manifests.items():
        tdir: Path = m.pop("_dir")
        (tdir / "manifest.json").write_text(json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
        saved_trash_id = trash_id

    conn.commit()
    if touched_dirs:
        recompute_stack_for_dirs(conn, touched_dirs)
    return {
        "ok": True,
        "permanent": permanent,
        "deleted_files": deleted_files,
        "deleted_folders": deleted_folders,
        "removed_ids": removed_ids,
        "trash_id": saved_trash_id,
        "errors": errors[:20],
    }


def restore_trash_entry(
    conn: sqlite3.Connection,
    trash_id: str,
    allowed_roots: List[str],
) -> Dict[str, Any]:
    """Restore a previously trashed batch (1-click Undo) including files, folders, XMP, and DB rows."""
    clean_tid = validate_entry_name(trash_id)
    restored_files = 0
    restored_folders = 0
    found_any = False

    for root in allowed_roots:
        tdir = Path(root) / TRASH_DIR_NAME / clean_tid
        mfile = tdir / "manifest.json"
        if not mfile.exists():
            continue
        found_any = True
        manifest = json.loads(mfile.read_text(encoding="utf-8"))
        remapped_prefixes: List[Tuple[str, str]] = []

        for ent in manifest.get("entries", []):
            stored = tdir / ent["stored_name"]
            orig = Path(ent["orig_path"])
            if not stored.exists():
                continue
            orig.parent.mkdir(parents=True, exist_ok=True)
            dest = orig
            if ent["kind"] == "file":
                if dest.exists():
                    dest = safe_unique_dest(orig.parent, orig.name)
                shutil.move(str(stored), str(dest))
                if ent.get("xmp_stored"):
                    xs = tdir / ent["xmp_stored"]
                    if xs.exists():
                        shutil.move(str(xs), f"{dest}.xmp")
                if norm_path_key(str(dest)) != norm_path_key(str(orig)):
                    remapped_prefixes.append((str(orig), str(dest)))
                restored_files += 1
            elif ent["kind"] == "folder":
                if dest.exists():
                    dest = _safe_unique_dir(orig.parent, orig.name)
                shutil.move(str(stored), str(dest))
                if norm_path_key(str(dest)) != norm_path_key(str(orig)):
                    remapped_prefixes.append((str(orig), str(dest)))
                invalidate_disk_subdir_cache(str(orig.parent))
                restored_folders += 1

        restored_dirs = set()
        # Re-insert backed-up asset rows + tags
        for a in manifest.get("assets", []):
            ap = a["path"]
            ad = a["dir_path"]
            for old_p, new_p in remapped_prefixes:
                ap = _replace_path_prefix(ap, old_p, new_p)
                ad = _replace_path_prefix(ad, old_p, new_p)
            p_obj = Path(ap)
            if not p_obj.exists():
                continue
            restored_dirs.add(str(p_obj.parent))
            conn.execute(
                """
                INSERT OR REPLACE INTO assets (
                    path, filename, dir_path, ext, primary_kind, size_bytes, mtime,
                    capture_time, time_calibrated, rating, thumb_name, tags_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(p_obj),
                    p_obj.name,
                    str(p_obj.parent),
                    p_obj.suffix.lower(),
                    a["primary_kind"],
                    a["size_bytes"],
                    a["mtime"],
                    a["capture_time"],
                    a["time_calibrated"],
                    a["rating"],
                    a["thumb_name"],
                    a["tags_json"],
                ),
            )
            aid = int(conn.execute("SELECT id FROM assets WHERE path = ?", (str(p_obj),)).fetchone()[0])
            exp_tags = a.get("expanded_tags", [])
            if exp_tags:
                conn.executemany(
                    "INSERT OR IGNORE INTO asset_tags (asset_id, tag) VALUES (?, ?)",
                    [(aid, t) for t in exp_tags],
                )

        shutil.rmtree(str(tdir), ignore_errors=True)
        if restored_dirs:
            recompute_stack_for_dirs(conn, restored_dirs)

    if not found_any:
        raise HTTPException(status_code=404, detail="Trash entry not found or already restored")

    conn.commit()
    return {
        "ok": True,
        "trash_id": clean_tid,
        "restored_files": restored_files,
        "restored_folders": restored_folders,
    }


def stat_entry(
    conn: sqlite3.Connection,
    target_type: str,
    allowed_roots: List[str],
    *,
    asset_id: Optional[int] = None,
    folder_path: str = "",
) -> Dict[str, Any]:
    """Return detailed properties for a file or folder in Folder View."""
    if target_type == "file":
        if asset_id is None:
            raise HTTPException(status_code=400, detail="asset_id is required")
        row = conn.execute(
            "SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes, mtime, capture_time, time_calibrated, rating, tags_json "
            "FROM assets WHERE id = ?",
            (asset_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Asset not found")
        p = Path(row["path"])
        return {
            "target_type": "file",
            "id": row["id"],
            "name": row["filename"],
            "path": row["path"],
            "dir_path": row["dir_path"],
            "ext": row["ext"],
            "primary_kind": row["primary_kind"],
            "size_bytes": int(row["size_bytes"]),
            "size_mb": round(row["size_bytes"] / (1024 * 1024), 2),
            "capture_time": row["capture_time"],
            "time_calibrated": bool(row["time_calibrated"]),
            "rating": int(row["rating"]),
            "tags": json.loads(row["tags_json"]),
            "exists_on_disk": p.exists(),
            "has_xmp": Path(f"{p}.xmp").exists(),
        }

    if target_type == "folder":
        fdir = validate_managed_path(folder_path, allowed_roots, allow_root=True, must_exist=False)
        norm = norm_path_key(str(fdir))
        prefix_lo = norm + "\\"
        prefix_hi = norm + "]"
        agg = conn.execute(
            """
            SELECT
                COUNT(*) AS total_files,
                COALESCE(SUM(CASE WHEN dir_norm = ? THEN 1 ELSE 0 END), 0) AS direct_files,
                COALESCE(SUM(size_bytes), 0) AS total_bytes
            FROM assets
            WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)
            """,
            (norm, norm, prefix_lo, prefix_hi),
        ).fetchone()
        kinds = conn.execute(
            """
            SELECT primary_kind, COUNT(*) AS cnt
            FROM assets
            WHERE dir_norm = ? OR (dir_norm >= ? AND dir_norm < ?)
            GROUP BY primary_kind
            """,
            (norm, prefix_lo, prefix_hi),
        ).fetchall()
        sub_cnt = len(list_disk_subdirs(str(fdir), allowed_roots)) if fdir.exists() else 0
        return {
            "target_type": "folder",
            "name": fdir.name or str(fdir),
            "path": normalize_win_path(str(fdir)),
            "exists_on_disk": fdir.exists(),
            "direct_subfolders": sub_cnt,
            "direct_files": int(agg["direct_files"]),
            "total_files": int(agg["total_files"]),
            "total_bytes": int(agg["total_bytes"]),
            "total_mb": round(int(agg["total_bytes"]) / (1024 * 1024), 2),
            "by_kind": {k["primary_kind"]: int(k["cnt"]) for k in kinds},
        }

    raise HTTPException(status_code=400, detail=f"Invalid target_type: {target_type}")
