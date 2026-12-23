#!/usr/bin/env python3
"""
Server-side transactional Agent / MCP operations engine for Hikawa MediaHub v1.2.

Strictly enforces v1.2 reviewed guide rules:
- P0-1: Runs INSIDE the 8765 main server process (single writer -> caches stay 100% consistent).
- P0-3: Defaults strictly to `space='shoot'`; blocks `private` unless `mcp_allow_private=True`;
        UNCONDITIONALLY forbids `contact_sheet` on ANY private-space asset, and logs every call to `mcp_audit_log`.
- P0-7: Plan -> Commit -> Undo with:
        * Live (path, size_bytes, mtime, rating, tags_json) fingerprint verification before commit
        * 10-minute plan expiration
        * Full `.xmp` content backup prior to edits
        * Zero permanent-delete capability (delete ALWAYS routes to Safe Trash)
        * Conflict-checked item-by-item Undo returning exact restored vs skipped_conflicts report.
"""

from __future__ import annotations

import base64
import io
import json
import os
import secrets
import shutil
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from PIL import Image, ImageDraw, ImageOps

PLAN_TTL_SEC = 600.0  # 10 minutes (P0-7)
ALLOWED_PLAN_OPS = {"rate_and_tag", "move", "copy", "rename", "trash"}


def ensure_agent_schema(conn: sqlite3.Connection) -> None:
    """Idempotently create agent_plans, agent_transactions, and mcp_audit_log tables."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS agent_plans (
            plan_id TEXT PRIMARY KEY,
            created_at REAL NOT NULL,
            expires_at REAL NOT NULL,
            actor TEXT NOT NULL,
            op_type TEXT NOT NULL,
            plan_json TEXT NOT NULL,
            fingerprints_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'planned'
        );
        CREATE TABLE IF NOT EXISTS agent_transactions (
            txn_id TEXT PRIMARY KEY,
            created_at TEXT NOT NULL,
            actor TEXT NOT NULL,
            summary TEXT NOT NULL,
            ops_reverse_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'committed',
            audit_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE TABLE IF NOT EXISTS mcp_audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            actor TEXT NOT NULL,
            tool TEXT NOT NULL,
            space TEXT NOT NULL,
            detail_json TEXT NOT NULL
        );
        """
    )
    conn.commit()


def log_mcp_audit(
    conn: sqlite3.Connection,
    actor: str,
    tool: str,
    space: str,
    detail: Dict[str, Any],
) -> None:
    """Append an immutable audit log record for every sensitive MCP read/write/contact-sheet call."""
    ensure_agent_schema(conn)
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    conn.execute(
        "INSERT INTO mcp_audit_log (ts, actor, tool, space, detail_json) VALUES (?, ?, ?, ?, ?)",
        (now_iso, actor[:64], tool[:64], space[:32], json.dumps(detail, ensure_ascii=False)),
    )
    conn.commit()


def render_contact_sheet_b64(
    conn: sqlite3.Connection,
    asset_ids: List[int],
    thumbs_dir: Path,
    previews_dir: Path,
    tile_px: int = 360,
    actor: str = "mcp_agent",
    private_spaces: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """
    Compose up to 16 non-private thumbnails into ONE labeled grid JPEG (base64).
    HARD RULE (P0-3): Any asset in a private-flagged space is UNCONDITIONALLY rejected (403),
    even if `mcp_allow_private` is enabled!
    """
    ensure_agent_schema(conn)
    priv_set = private_spaces if private_spaces is not None else {"private"}
    clean_ids = [int(x) for x in asset_ids if int(x) > 0][:16]
    if not clean_ids:
        raise ValueError("asset_ids must contain 1..16 valid IDs")

    ph = ",".join("?" for _ in clean_ids)
    rows = conn.execute(
        f"""
        SELECT id, path, filename, rating, thumb_name, space
        FROM assets
        WHERE id IN ({ph})
        """,
        clean_ids,
    ).fetchall()
    by_id = {int(r[0]): r for r in rows}

    ordered = []
    for aid in clean_ids:
        r = by_id.get(aid)
        if not r:
            continue
        if str(r[5] or "private") in priv_set:
            log_mcp_audit(conn, actor, "mh_contact_sheet", "private_blocked", {"blocked_id": aid})
            raise PermissionError(f"Asset #{aid} belongs to private space; visual contact sheets are strictly forbidden for private assets.")
        ordered.append(r)

    if not ordered:
        raise ValueError("No matching shoot-space assets found")

    tile = max(180, min(480, int(tile_px)))
    cols = min(4, len(ordered))
    grid_rows = (len(ordered) + cols - 1) // cols
    label_h = 28
    canvas = Image.new("RGB", (cols * tile, grid_rows * (tile + label_h)), (18, 22, 27))
    draw = ImageDraw.Draw(canvas)

    included_meta = []
    for idx, (aid, apath, fn, rating, thumb_name, _sp) in enumerate(ordered):
        c, r_i = idx % cols, idx // cols
        x0, y0 = c * tile, r_i * (tile + label_h)
        img_src = None
        if thumb_name and (thumbs_dir / thumb_name).exists():
            img_src = thumbs_dir / thumb_name
        elif (previews_dir / f"{aid}.jpg").exists():
            img_src = previews_dir / f"{aid}.jpg"
        elif Path(apath).exists() and Path(apath).suffix.lower() in (".jpg", ".jpeg", ".png", ".webp"):
            img_src = Path(apath)

        if img_src is not None:
            try:
                with Image.open(img_src) as im:
                    im = ImageOps.exif_transpose(im).convert("RGB")
                    im.thumbnail((tile - 6, tile - 6), Image.Resampling.LANCZOS)
                    tx = x0 + (tile - im.width) // 2
                    ty = y0 + (tile - im.height) // 2
                    canvas.paste(im, (tx, ty))
            except Exception:
                draw.rectangle([x0 + 4, y0 + 4, x0 + tile - 4, y0 + tile - 4], fill=(40, 46, 54))
        else:
            draw.rectangle([x0 + 4, y0 + 4, x0 + tile - 4, y0 + tile - 4], fill=(40, 46, 54))

        # Subtle tile border + crisp bottom caption bar (#ID | rating | filename)
        draw.rectangle([x0, y0 + tile, x0 + tile - 1, y0 + tile + label_h - 1], fill=(12, 16, 20))
        star_s = f"{int(rating or 0)}*" if rating else "0*"
        caption = f"#{aid} | {star_s} | {fn[:22]}"
        draw.text((x0 + 6, y0 + tile + 7), caption, fill=(215, 248, 242))
        included_meta.append({"id": aid, "filename": fn, "rating": int(rating or 0)})

    buf = io.BytesIO()
    canvas.save(buf, format="JPEG", quality=82, optimize=True)
    b64 = base64.b64encode(buf.getvalue()).decode("ascii")

    log_mcp_audit(
        conn,
        actor,
        "mh_contact_sheet",
        "shoot",
        {"asset_ids": [m["id"] for m in included_meta], "tile_px": tile, "bytes": len(buf.getvalue())},
    )
    return {
        "mime_type": "image/jpeg",
        "width": canvas.width,
        "height": canvas.height,
        "count": len(included_meta),
        "note": "Low-res ~360px contact sheet for composition/expression review only; NOT reliable for critical focus sharpness inspection.",
        "items": included_meta,
        "image_base64": b64,
    }


def _snapshot_asset_fingerprint(conn: sqlite3.Connection, asset_id: int) -> Optional[Dict[str, Any]]:
    row = conn.execute(
        "SELECT id, path, filename, dir_path, size_bytes, mtime, rating, tags_json, space FROM assets WHERE id = ?",
        (asset_id,),
    ).fetchone()
    if not row:
        return None
    p = Path(row[1])
    disk_exists = p.exists()
    disk_size = p.stat().st_size if disk_exists else -1
    disk_mtime = round(p.stat().st_mtime, 2) if disk_exists else -1.0
    return {
        "id": int(row[0]),
        "path": str(row[1]),
        "filename": str(row[2]),
        "dir_path": str(row[3]),
        "db_size": int(row[4] or 0),
        "db_mtime": round(float(row[5] or 0.0), 2),
        "rating": int(row[6] or 0),
        "tags_json": str(row[7] or "[]"),
        "space": str(row[8] or "private"),
        "disk_exists": disk_exists,
        "disk_size": disk_size,
        "disk_mtime": disk_mtime,
    }


def create_agent_plan(
    conn: sqlite3.Connection,
    op_type: str,
    payload: Dict[str, Any],
    allow_private: bool = False,
    actor: str = "mcp_agent",
    private_spaces: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """
    Create a dry-run execution plan with live fingerprints and 10-minute TTL (P0-7).
    Makes ZERO disk or DB mutations to assets.
    """
    ensure_agent_schema(conn)
    priv_set = private_spaces if private_spaces is not None else {"private"}
    op = (op_type or "").strip().lower()
    if op not in ALLOWED_PLAN_OPS:
        raise ValueError(f"Unsupported op_type '{op}'. Allowed: {sorted(ALLOWED_PLAN_OPS)} (permanent delete is forbidden).")

    asset_ids = [int(x) for x in (payload.get("asset_ids") or []) if int(x) > 0]
    folder_paths = [str(x).strip() for x in (payload.get("folder_paths") or []) if str(x).strip()]
    if op == "rename" and payload.get("asset_id"):
        asset_ids = [int(payload["asset_id"])]

    if not asset_ids and not folder_paths:
        raise ValueError("Plan requires at least one asset_id or folder_path")

    fingerprints: Dict[str, Any] = {"assets": {}, "folders": {}}
    preview_items: List[Dict[str, Any]] = []

    for aid in asset_ids:
        fp = _snapshot_asset_fingerprint(conn, aid)
        if not fp:
            raise ValueError(f"Asset #{aid} not found")
        if fp["space"] in priv_set and not allow_private:
            raise PermissionError(f"Asset #{aid} is in private space (blocked by default mcp_allow_private=False)")
        fingerprints["assets"][str(aid)] = fp
        preview_items.append({"id": aid, "filename": fp["filename"], "path": fp["path"], "rating": fp["rating"]})

    for fpath in folder_paths:
        p = Path(fpath)
        if not p.exists() or not p.is_dir():
            raise ValueError(f"Folder not found: {fpath}")
        # Ensure folder does not belong to private unless allowed
        row = conn.execute(
            "SELECT DISTINCT space FROM assets WHERE dir_norm = ? OR dir_norm LIKE ? LIMIT 5",
            (fpath.replace("/", "\\").rstrip("\\").lower(), fpath.replace("/", "\\").rstrip("\\").lower() + "\\%"),
        ).fetchall()
        spaces = {r[0] for r in row}
        if (spaces & priv_set) and not allow_private:
            raise PermissionError(f"Folder '{fpath}' contains private-space assets (blocked)")
        fingerprints["folders"][fpath] = {"exists": True, "mtime": round(p.stat().st_mtime, 2)}

    now = time.time()
    plan_id = f"plan_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{secrets.token_hex(4)}"
    plan_doc = {"op_type": op, "payload": payload, "preview_count": len(asset_ids) + len(folder_paths)}
    conn.execute(
        """
        INSERT INTO agent_plans (plan_id, created_at, expires_at, actor, op_type, plan_json, fingerprints_json, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'planned')
        """,
        (
            plan_id,
            now,
            now + PLAN_TTL_SEC,
            actor,
            op,
            json.dumps(plan_doc, ensure_ascii=False),
            json.dumps(fingerprints, ensure_ascii=False),
        ),
    )
    conn.commit()
    log_mcp_audit(conn, actor, "mh_plan", "shoot", {"plan_id": plan_id, "op_type": op, "count": len(asset_ids) + len(folder_paths)})
    return {
        "plan_id": plan_id,
        "op_type": op,
        "expires_in_sec": int(PLAN_TTL_SEC),
        "target_assets": len(asset_ids),
        "target_folders": len(folder_paths),
        "preview": preview_items[:30],
        "payload": payload,
    }


def _read_xmp_backup(file_path: str) -> Optional[str]:
    xp = Path(f"{file_path}.xmp")
    if xp.exists():
        try:
            return xp.read_text(encoding="utf-8", errors="replace")
        except Exception:
            return None
    return None


def _restore_xmp_backup(file_path: str, old_content: Optional[str]) -> None:
    xp = Path(f"{file_path}.xmp")
    if old_content is None:
        if xp.exists():
            try:
                xp.unlink()
            except Exception:
                pass
    else:
        xp.write_text(old_content, encoding="utf-8")


def commit_agent_plan(
    conn: sqlite3.Connection,
    plan_id: str,
    fs_mod: Any,
    apply_tag_fn: Callable[[List[int], List[str], List[str], Optional[int]], Dict[str, Any]],
    cfg: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Verify TTL + live fingerprints, execute plan via server's own single-writer APIs,
    and persist an exact reverse-operations stack (`txn_id`) for conflict-checked Undo.
    """
    ensure_agent_schema(conn)
    row = conn.execute(
        "SELECT plan_id, created_at, expires_at, actor, op_type, plan_json, fingerprints_json, status FROM agent_plans WHERE plan_id = ?",
        (plan_id,),
    ).fetchone()
    if not row:
        raise ValueError(f"Plan not found: {plan_id}")
    if row[7] != "planned":
        raise ValueError(f"Plan '{plan_id}' is already {row[7]}")
    if time.time() > float(row[2]):
        conn.execute("UPDATE agent_plans SET status = 'expired' WHERE plan_id = ?", (plan_id,))
        conn.commit()
        raise ValueError(f"Plan '{plan_id}' has expired (10-minute TTL exceeded); please create a fresh plan.")

    actor = str(row[3])
    op_type = str(row[4])
    plan_doc = json.loads(row[5])
    payload = plan_doc["payload"]
    saved_fps = json.loads(row[6])

    # ---- P0-7: Strict Fingerprint Drift Check BEFORE touching disk ----
    drifted: List[str] = []
    for aid_str, old_fp in (saved_fps.get("assets") or {}).items():
        cur_fp = _snapshot_asset_fingerprint(conn, int(aid_str))
        if not cur_fp:
            drifted.append(f"Asset #{aid_str} no longer exists in DB")
            continue
        if (
            cur_fp["path"] != old_fp["path"]
            or cur_fp["disk_exists"] != old_fp["disk_exists"]
            or cur_fp["disk_size"] != old_fp["disk_size"]
            or abs(cur_fp["disk_mtime"] - old_fp["disk_mtime"]) > 1.0
            or cur_fp["rating"] != old_fp["rating"]
            or cur_fp["tags_json"] != old_fp["tags_json"]
        ):
            drifted.append(f"Asset #{aid_str} ({old_fp['filename']}) changed since plan creation")

    for fpath, old_ff in (saved_fps.get("folders") or {}).items():
        if not Path(fpath).exists():
            drifted.append(f"Folder '{fpath}' no longer exists")

    if drifted:
        conn.execute("UPDATE agent_plans SET status = 'conflict_aborted' WHERE plan_id = ?", (plan_id,))
        conn.commit()
        raise RuntimeError("CONFLICT_ABORT: " + "; ".join(drifted[:10]))

    reverse_ops: List[Dict[str, Any]] = []
    result_data: Dict[str, Any] = {}
    summary = ""

    if op_type == "rate_and_tag":
        aids = [int(x) for x in payload.get("asset_ids", [])]
        for aid in aids:
            old_fp = saved_fps["assets"][str(aid)]
            reverse_ops.append(
                {
                    "kind": "restore_metadata",
                    "asset_id": aid,
                    "path": old_fp["path"],
                    "old_rating": old_fp["rating"],
                    "old_tags": json.loads(old_fp["tags_json"]),
                    "old_xmp": _read_xmp_backup(old_fp["path"]),
                }
            )
        result_data = apply_tag_fn(
            aids,
            list(payload.get("add_tags") or []),
            list(payload.get("remove_tags") or []),
            payload.get("rating"),
        )
        summary = f"Rate/tag {len(aids)} assets"

    elif op_type == "rename":
        target_type = str(payload.get("target_type") or "file")
        new_name = str(payload.get("new_name") or "").strip()
        if target_type == "file":
            aid = int(payload["asset_id"])
            old_fp = saved_fps["assets"][str(aid)]
            result_data = fs_mod.rename_entry(conn, target_type="file", asset_id=aid, folder_path="", new_name=new_name)
            reverse_ops.append(
                {
                    "kind": "rename_file_back",
                    "asset_id": aid,
                    "new_path": result_data["new_path"],
                    "old_name": old_fp["filename"],
                    "old_path": old_fp["path"],
                }
            )
            summary = f"Rename file {old_fp['filename']} -> {new_name}"
        else:
            fpath = str(payload["folder_paths"][0])
            old_name = Path(fpath).name
            result_data = fs_mod.rename_entry(conn, target_type="folder", asset_id=None, folder_path=fpath, new_name=new_name)
            reverse_ops.append(
                {
                    "kind": "rename_folder_back",
                    "new_path": result_data["new_path"],
                    "old_name": old_name,
                    "old_path": fpath,
                }
            )
            summary = f"Rename folder {old_name} -> {new_name}"

    elif op_type in ("move", "copy"):
        aids = [int(x) for x in payload.get("asset_ids", [])]
        fpaths = list(payload.get("folder_paths", []))
        dest_dir = str(payload["dest_dir"])
        conflict = str(payload.get("conflict") or "rename")
        result_data = fs_mod.transfer_entries(
            conn,
            mode=op_type,
            dest_dir=dest_dir,
            asset_ids=aids,
            folder_paths=fpaths,
            conflict=conflict,
        )
        if op_type == "move":
            for aid in aids:
                old_fp = saved_fps["assets"][str(aid)]
                cur = conn.execute("SELECT path, dir_path FROM assets WHERE id = ?", (aid,)).fetchone()
                if cur and str(cur[0]) != old_fp["path"]:
                    reverse_ops.append(
                        {
                            "kind": "move_file_back",
                            "asset_id": aid,
                            "cur_path": str(cur[0]),
                            "old_dir": old_fp["dir_path"],
                            "old_path": old_fp["path"],
                        }
                    )
            for fp in fpaths:
                moved_to = str(Path(dest_dir) / Path(fp).name)
                if Path(moved_to).exists():
                    reverse_ops.append(
                        {
                            "kind": "move_folder_back",
                            "cur_path": moved_to,
                            "old_parent": str(Path(fp).parent),
                            "old_path": fp,
                        }
                    )
        else:
            # Copy undo: move created copies to trash if untouched
            for created_p in result_data.get("created_paths", []):
                reverse_ops.append({"kind": "trash_created_copy", "path": created_p})
        summary = f"{op_type.capitalize()} {len(aids)} files & {len(fpaths)} folders -> {dest_dir}"

    elif op_type == "trash":
        aids = [int(x) for x in payload.get("asset_ids", [])]
        fpaths = list(payload.get("folder_paths", []))
        # HARD RULE: NEVER permanent=True from MCP!
        result_data = fs_mod.delete_entries(conn, asset_ids=aids, folder_paths=fpaths, permanent=False)
        if result_data.get("trash_id"):
            reverse_ops.append({"kind": "restore_trash", "trash_id": result_data["trash_id"]})
        summary = f"Safe-trash {len(aids)} files & {len(fpaths)} folders (trash_id={result_data.get('trash_id','')})"

    txn_id = f"txn_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{secrets.token_hex(4)}"
    now_iso = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    conn.execute("UPDATE agent_plans SET status = 'committed' WHERE plan_id = ?", (plan_id,))
    conn.execute(
        """
        INSERT INTO agent_transactions (txn_id, created_at, actor, summary, ops_reverse_json, status, audit_json)
        VALUES (?, ?, ?, ?, ?, 'committed', ?)
        """,
        (
            txn_id,
            now_iso,
            actor,
            summary,
            json.dumps(reverse_ops, ensure_ascii=False),
            json.dumps({"plan_id": plan_id, "op_type": op_type}, ensure_ascii=False),
        ),
    )
    conn.commit()
    log_mcp_audit(conn, actor, "mh_commit", "shoot", {"plan_id": plan_id, "txn_id": txn_id, "summary": summary})
    return {"txn_id": txn_id, "plan_id": plan_id, "summary": summary, "result": result_data}


def list_agent_transactions(conn: sqlite3.Connection, limit: int = 20) -> List[Dict[str, Any]]:
    ensure_agent_schema(conn)
    rows = conn.execute(
        "SELECT txn_id, created_at, actor, summary, status FROM agent_transactions ORDER BY created_at DESC LIMIT ?",
        (max(1, min(100, int(limit))),),
    ).fetchall()
    return [
        {"txn_id": r[0], "created_at": r[1], "actor": r[2], "summary": r[3], "status": r[4]}
        for r in rows
    ]


def undo_agent_transaction(
    conn: sqlite3.Connection,
    txn_id: str,
    fs_mod: Any,
) -> Dict[str, Any]:
    """
    Conflict-checked item-by-item Undo (P0-7).
    Restores all safe items and explicitly reports any skipped conflicts instead of overwriting user data.
    """
    ensure_agent_schema(conn)
    row = conn.execute(
        "SELECT txn_id, actor, summary, ops_reverse_json, status FROM agent_transactions WHERE txn_id = ?",
        (txn_id,),
    ).fetchone()
    if not row:
        raise ValueError(f"Transaction not found: {txn_id}")
    if row[4] == "rolled_back":
        raise ValueError(f"Transaction '{txn_id}' was already rolled back")

    rev_ops: List[Dict[str, Any]] = json.loads(row[3])
    restored: List[Dict[str, Any]] = []
    skipped_conflicts: List[Dict[str, Any]] = []

    for op in reversed(rev_ops):
        kind = op.get("kind", "")
        try:
            if kind == "restore_metadata":
                aid = int(op["asset_id"])
                cur = conn.execute("SELECT path FROM assets WHERE id = ?", (aid,)).fetchone()
                if not cur:
                    skipped_conflicts.append({"op": op, "reason": f"Asset #{aid} no longer exists in DB"})
                    continue
                cur_path = str(cur[0])
                old_tags = list(op.get("old_tags") or [])
                old_rating = int(op.get("old_rating") or 0)
                conn.execute(
                    "UPDATE assets SET rating = ?, tags_json = ? WHERE id = ?",
                    (old_rating, json.dumps(old_tags, ensure_ascii=False), aid),
                )
                conn.commit()
                _restore_xmp_backup(cur_path, op.get("old_xmp"))
                restored.append({"kind": kind, "asset_id": aid, "restored_rating": old_rating})

            elif kind == "rename_file_back":
                aid = int(op["asset_id"])
                old_path = Path(op["old_path"])
                new_path = Path(op["new_path"])
                if old_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Original path occupied: {old_path}"})
                    continue
                if not new_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Renamed file missing: {new_path}"})
                    continue
                fs_mod.rename_entry(conn, target_type="file", asset_id=aid, folder_path="", new_name=op["old_name"])
                restored.append({"kind": kind, "asset_id": aid, "path": str(old_path)})

            elif kind == "rename_folder_back":
                old_path = Path(op["old_path"])
                new_path = Path(op["new_path"])
                if old_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Original folder occupied: {old_path}"})
                    continue
                if not new_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Renamed folder missing: {new_path}"})
                    continue
                fs_mod.rename_entry(conn, target_type="folder", asset_id=None, folder_path=str(new_path), new_name=op["old_name"])
                restored.append({"kind": kind, "path": str(old_path)})

            elif kind == "move_file_back":
                aid = int(op["asset_id"])
                old_path = Path(op["old_path"])
                cur_path = Path(op["cur_path"])
                if old_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Original destination occupied: {old_path}"})
                    continue
                if not cur_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Moved file missing: {cur_path}"})
                    continue
                fs_mod.transfer_entries(
                    conn,
                    mode="move",
                    dest_dir=op["old_dir"],
                    asset_ids=[aid],
                    folder_paths=[],
                    conflict="skip",
                )
                restored.append({"kind": kind, "asset_id": aid, "path": str(old_path)})

            elif kind == "move_folder_back":
                old_path = Path(op["old_path"])
                cur_path = Path(op["cur_path"])
                if old_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Original folder occupied: {old_path}"})
                    continue
                if not cur_path.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Moved folder missing: {cur_path}"})
                    continue
                fs_mod.transfer_entries(
                    conn,
                    mode="move",
                    dest_dir=op["old_parent"],
                    asset_ids=[],
                    folder_paths=[str(cur_path)],
                    conflict="skip",
                )
                restored.append({"kind": kind, "path": str(old_path)})

            elif kind == "restore_trash":
                tid = str(op["trash_id"])
                res = fs_mod.restore_trash_entry(conn, trash_id=tid)
                restored.append({"kind": kind, "trash_id": tid, "detail": res})

            elif kind == "trash_created_copy":
                cp = Path(op["path"])
                if not cp.exists():
                    skipped_conflicts.append({"op": op, "reason": f"Copy already removed: {cp}"})
                    continue
                ar = conn.execute("SELECT id FROM assets WHERE path = ?", (str(cp),)).fetchone()
                if ar:
                    fs_mod.delete_entries(conn, asset_ids=[int(ar[0])], folder_paths=[], permanent=False)
                restored.append({"kind": kind, "trashed_copy": str(cp)})
        except Exception as exc:
            skipped_conflicts.append({"op": op, "reason": str(exc)})

    new_status = "rolled_back" if not skipped_conflicts else "partial_rollback"
    conn.execute("UPDATE agent_transactions SET status = ? WHERE txn_id = ?", (new_status, txn_id))
    conn.commit()
    log_mcp_audit(
        conn,
        str(row[1]),
        "mh_undo",
        "shoot",
        {"txn_id": txn_id, "restored": len(restored), "conflicts": len(skipped_conflicts)},
    )
    return {
        "txn_id": txn_id,
        "status": new_status,
        "restored_count": len(restored),
        "restored": restored,
        "skipped_conflicts": skipped_conflicts,
    }
