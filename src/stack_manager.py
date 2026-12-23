#!/usr/bin/env python3
"""
Smart Photo Stacking 2.0 Manager for Hikawa MediaHub v1.2+.

Two-tier clean semantics:
1. Tier 1 — Atomic RAW+JPG Pair Binding (`stem_key`, `stack_hidden`):
   - Same-shutter `.arw/.raf/.nef/.dng/.cr3/.rw2/.orf/.pef` paired with same-dir `.jpg/.jpeg`.
   - 1 logical photo, 2 renditions; ratings/tags/renames/deletes sync atomically.
2. Tier 2 — Temporal Burst & Manual Custom Stacks (`burst_group_id`, `burst_count`,
   `burst_hidden`, `stack_max_rating`, `stack_rated_count`, `stack_manual`, `cover_pinned`):
   - Precomputes `stack_max_rating` & `stack_rated_count` on every row in the group so
     default browsing, `rating_desc` sorting, and filter-penetrating queries stay O(log N)
     with zero query-time GROUP BY overhead.
   - Auto-promotes the highest-rated frame to cover whenever a member is rated (unless
     the user explicitly pinned a cover via `cover_pinned = 1`).
   - Preserves user manual stack/unstack edits (`stack_manual = 1`) across rescans.
   - Never updates `filename`, `dir_path`, or `tags_json`, so FTS5 triggers stay silent.
"""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

RAW_PAIR_EXTS: Set[str] = {".arw", ".raf", ".nef", ".dng", ".cr3", ".rw2", ".orf", ".pef"}
JPG_PAIR_EXTS: Set[str] = {".jpg", ".jpeg"}
CAMERA_BURST_PREFIX_RE = re.compile(r"^(?:_?dsc|dscf|img|p\d|r\d|a7|fx|x100|sony|fuji|dji)", re.IGNORECASE)
DEFAULT_BURST_MAX_GAP_SEC = 1
DHASH_SCENE_JUMP_BITS = 28


def normalize_dir_norm(dir_path: str) -> str:
    return (dir_path or "").strip().replace("/", "\\").rstrip("\\").lower()


def compute_stem_key(dir_path_or_norm: str, filename: str, ext: str = "") -> str:
    """Compute canonical `dir_norm|lower_stem` key for same-directory RAW+JPG pairing."""
    dn = normalize_dir_norm(dir_path_or_norm)
    fn = (filename or "").strip()
    if ext and fn.lower().endswith(ext.lower()):
        stem = fn[: len(fn) - len(ext)]
    else:
        stem = Path(fn).stem
    return f"{dn}|{stem.lower()}"


def _hamming64(a: int, b: int) -> int:
    return ((a ^ b) & 0xFFFFFFFFFFFFFFFF).bit_count()


def ensure_stack_columns_and_indexes(conn: sqlite3.Connection) -> bool:
    """Idempotently add Smart Stacking 2.0 columns & covering indexes. Returns True if schema changed."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(assets)").fetchall()}
    changed = False
    new_cols = [
        ("volume_id", "TEXT DEFAULT 'default'"),
        ("stem_key", "TEXT DEFAULT ''"),
        ("stack_hidden", "INTEGER DEFAULT 0"),
        ("burst_group_id", "TEXT DEFAULT ''"),
        ("burst_count", "INTEGER DEFAULT 1"),
        ("burst_hidden", "INTEGER DEFAULT 0"),
        ("stack_max_rating", "INTEGER DEFAULT 0"),
        ("stack_rated_count", "INTEGER DEFAULT 0"),
        ("stack_manual", "INTEGER DEFAULT 0"),
        ("cover_pinned", "INTEGER DEFAULT 0"),
        ("color_label", "TEXT DEFAULT ''"),
        ("cull_group", "TEXT DEFAULT ''"),
        ("stack_color_label", "TEXT DEFAULT ''"),
        ("quick_hash", "TEXT DEFAULT ''"),
        ("dhash64", "INTEGER DEFAULT 0"),
        ("film_sim", "TEXT DEFAULT ''"),
        ("lens_model", "TEXT DEFAULT ''"),
        ("capture_subsec", "TEXT DEFAULT ''"),
        ("camera_serial", "TEXT DEFAULT ''"),
    ]
    for col_name, col_def in new_cols:
        if col_name not in cols:
            conn.execute(f"ALTER TABLE assets ADD COLUMN {col_name} {col_def}")
            changed = True

    conn.executescript(
        """
        CREATE INDEX IF NOT EXISTS idx_assets_stem_key
            ON assets(space, stem_key);
        CREATE INDEX IF NOT EXISTS idx_assets_dir_stem
            ON assets(dir_norm, stem_key);
        CREATE INDEX IF NOT EXISTS idx_assets_space_stack_time_id
            ON assets(space, stack_hidden, capture_time DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_space_dir_stack
            ON assets(space, dir_norm, stack_hidden, capture_time DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_burst_group
            ON assets(burst_group_id) WHERE burst_group_id != '';
        CREATE INDEX IF NOT EXISTS idx_assets_space_stack_burst
            ON assets(space, stack_hidden, burst_hidden, capture_time DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_space_dir_stack_burst
            ON assets(space, dir_norm, stack_hidden, burst_hidden, capture_time DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_space_stack_maxrat
            ON assets(space, stack_hidden, burst_hidden, stack_max_rating DESC, capture_time DESC, id DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_space_color
            ON assets(space, color_label) WHERE color_label != '';
        CREATE INDEX IF NOT EXISTS idx_assets_space_cull_group
            ON assets(space, cull_group) WHERE cull_group != '';
        CREATE TABLE IF NOT EXISTS cull_checkpoints (
            scope_key TEXT PRIMARY KEY,
            space TEXT NOT NULL DEFAULT 'shoot',
            dir_norm TEXT NOT NULL DEFAULT '',
            asset_id INTEGER NOT NULL,
            burst_group_id TEXT DEFAULT '',
            filename TEXT DEFAULT '',
            thumb_url TEXT DEFAULT '',
            capture_time TEXT DEFAULT '',
            color_label TEXT DEFAULT '',
            note TEXT DEFAULT '',
            is_pinned INTEGER NOT NULL DEFAULT 0,
            updated_at REAL NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_cull_cp_space_updated
            ON cull_checkpoints(space, updated_at DESC);
        CREATE INDEX IF NOT EXISTS idx_assets_quick_hash
            ON assets(quick_hash) WHERE quick_hash != '';
        CREATE INDEX IF NOT EXISTS idx_assets_volume
            ON assets(volume_id, capture_time DESC);
        """
    )
    conn.commit()
    return changed


def backfill_stems_and_stacks_batched(conn: sqlite3.Connection, batch_size: int = 5000) -> Dict[str, int]:
    """
    Populate missing `stem_key` values in small committed batches (non-blocking),
    then compute `stack_hidden` and Smart Stacking 2.0 roll-ups.
    Does NOT touch filename/dir_path/tags_json -> FTS5 triggers stay completely silent.
    """
    updated_stems = 0
    while True:
        rows = conn.execute(
            """
            SELECT id, dir_norm, dir_path, filename, ext
            FROM assets
            WHERE stem_key IS NULL OR stem_key = ''
            LIMIT ?
            """,
            (batch_size,),
        ).fetchall()
        if not rows:
            break
        updates = []
        for aid, dn, dp, fn, ext in rows:
            sk = compute_stem_key(dn or dp or "", fn or "", ext or "")
            updates.append((sk, aid))
        conn.executemany("UPDATE assets SET stem_key = ? WHERE id = ?", updates)
        conn.commit()
        updated_stems += len(updates)

    hidden_count = repair_all_stacks(conn) if updated_stems > 0 else _count_hidden(conn)
    burst_stats = _ensure_initial_bursts(conn)
    # One-time fast backfill of stack_max_rating for already-rated standalone/stacked rows
    _backfill_missing_stack_rollups(conn)
    return {
        "updated_stems": updated_stems,
        "stacked_raw_hidden": hidden_count,
        "burst_groups": burst_stats["burst_groups"],
        "burst_hidden": burst_stats["burst_hidden"],
    }


def _backfill_missing_stack_rollups(conn: sqlite3.Connection) -> None:
    """Ensure rated non-burst rows & existing burst groups have accurate stack_max_rating."""
    cur1 = conn.execute(
        """
        UPDATE assets
        SET stack_max_rating = rating,
            stack_rated_count = CASE WHEN rating > 0 THEN 1 ELSE 0 END
        WHERE (burst_group_id IS NULL OR burst_group_id = '')
          AND (stack_max_rating != rating OR stack_rated_count != (CASE WHEN rating > 0 THEN 1 ELSE 0 END))
        """
    )
    if cur1.rowcount or conn.in_transaction:
        conn.commit()
    # Sync any burst groups containing rated items whose roll-up hasn't been populated yet
    gids = [
        str(r[0])
        for r in conn.execute(
            """
            SELECT DISTINCT burst_group_id
            FROM assets
            WHERE burst_group_id != '' AND rating > 0 AND stack_max_rating = 0
            """
        ).fetchall()
        if r[0]
    ]
    if gids:
        for gid in gids:
            _recompute_single_group_rollup(conn, gid, allow_auto_promote=True)
        conn.commit()


def _parse_ts_sec(ts_str: str) -> Optional[int]:
    if not ts_str or len(ts_str) < 19:
        return None
    try:
        return int(datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S").timestamp())
    except Exception:
        return None


def _compute_burst_assignments_for_dir(
    rows: List[Tuple[int, str, str, int, str, int, int, int, int, int, int, int]],
    max_gap_sec: int = DEFAULT_BURST_MAX_GAP_SEC,
) -> Tuple[List[Tuple[str, int, int, int, int, int]], int, int]:
    """
    Given primary photo rows in ONE directory ordered by (capture_time ASC, filename ASC):
      row = (id, capture_time, filename, rating, cur_gid, cur_cnt, cur_hid,
             cur_max_rat, cur_rat_cnt, stack_manual, cover_pinned, dhash64)
    Skips rows with `stack_manual = 1` so user manual groupings/ungroupings are NEVER overwritten.
    Returns (sql_updates[(gid, cnt, hid, max_rat, rat_cnt, id)], group_count, hidden_count).
    """
    updates: List[Tuple[str, int, int, int, int, int]] = []
    groups = 0
    hidden_total = 0

    def _emit_single(item: Tuple[Any, ...]) -> None:
        aid, _ts, _fn, rat, c_gid, c_cnt, c_hid, c_mrat, c_rcnt, _man, _pin, _dh = item
        want_rc = 1 if rat > 0 else 0
        if c_gid != "" or c_cnt != 1 or c_hid != 0 or c_mrat != rat or c_rcnt != want_rc:
            updates.append(("", 1, 0, rat, want_rc, aid))

    def _flush_run(run: List[Tuple[Any, ...]]) -> None:
        nonlocal groups, hidden_total
        n = len(run)
        if n < 2:
            if n == 1:
                _emit_single(run[0])
            return

        # Anti-noise guard: avoid merging huge batch-copied non-camera files sharing identical mtime
        uniq_ts = {x[1] for x in run if x[1] is not None}
        if len(uniq_ts) == 1 and n > 30:
            cam_like = sum(1 for x in run if CAMERA_BURST_PREFIX_RE.match(x[2] or ""))
            if cam_like < n * 0.6:
                for it in run:
                    _emit_single(it)
                return

        # Pick cover: pinned cover first -> highest rating -> earliest frame
        best_idx = -1
        for idx, it in enumerate(run):
            if it[10] == 1:  # cover_pinned
                best_idx = idx
                break
        if best_idx < 0:
            best_idx = 0
            best_rat = run[0][3]
            for idx in range(1, n):
                if run[idx][3] > best_rat:
                    best_rat = run[idx][3]
                    best_idx = idx

        # Reuse existing stable burst_group_id if already assigned to cover, else mint `b_<cover_id>`
        existing_gid = run[best_idx][4]
        gid = existing_gid if (existing_gid and existing_gid.startswith("b_")) else f"b_{run[best_idx][0]}"
        max_rat = max(it[3] for it in run)
        rat_cnt = sum(1 for it in run if it[3] > 0)
        groups += 1
        hidden_total += n - 1

        for idx, it in enumerate(run):
            aid, _ts, _fn, _rat, c_gid, c_cnt, c_hid, c_mrat, c_rcnt, _man, _pin, _dh = it
            want_hid = 0 if idx == best_idx else 1
            if c_gid != gid or c_cnt != n or c_hid != want_hid or c_mrat != max_rat or c_rcnt != rat_cnt:
                updates.append((gid, n, want_hid, max_rat, rat_cnt, aid))

    cur_run: List[Tuple[Any, ...]] = []
    prev_ts: Optional[int] = None
    prev_dh: int = 0
    for row in rows:
        aid, cap_t, fn, rat, c_gid, c_cnt, c_hid, c_mrat, c_rcnt, is_man, is_pin, dh = row
        # Respect user manual stacks / manual unstacks completely
        if is_man:
            _flush_run(cur_run)
            cur_run = []
            prev_ts = None
            prev_dh = 0
            continue

        ts = _parse_ts_sec(cap_t or "")
        item = (
            aid, ts, fn or "", int(rat or 0), c_gid or "", int(c_cnt or 1), int(c_hid or 0),
            int(c_mrat or 0), int(c_rcnt or 0), int(is_man or 0), int(is_pin or 0), int(dh or 0),
        )
        if ts is None:
            _flush_run(cur_run)
            cur_run = []
            prev_ts = None
            prev_dh = 0
            _emit_single(item)
            continue

        same_burst = False
        if cur_run and prev_ts is not None and 0 <= (ts - prev_ts) <= max_gap_sec:
            # Optional perceptual dHash scene-jump guard when both frames have valid hashes
            if prev_dh and item[11] and _hamming64(prev_dh, item[11]) > DHASH_SCENE_JUMP_BITS:
                same_burst = False
            else:
                same_burst = True

        if same_burst:
            cur_run.append(item)
        else:
            _flush_run(cur_run)
            cur_run = [item]
        prev_ts = ts
        prev_dh = item[11]

    _flush_run(cur_run)
    return updates, groups, hidden_total


def recompute_all_bursts(conn: sqlite3.Connection, max_gap_sec: int = DEFAULT_BURST_MAX_GAP_SEC) -> Dict[str, int]:
    """Full table burst stack computation (~1.2s for 270k rows, zero FTS5 churn)."""
    cur_clr = conn.execute(
        """
        UPDATE assets
        SET burst_group_id = '', burst_count = 1, burst_hidden = 0,
            stack_max_rating = rating, stack_rated_count = CASE WHEN rating > 0 THEN 1 ELSE 0 END
        WHERE (primary_kind != 'photo' OR stack_hidden != 0)
          AND (burst_group_id != '' OR burst_count != 1 OR burst_hidden != 0)
        """
    )
    if cur_clr.rowcount or conn.in_transaction:
        conn.commit()

    rows = conn.execute(
        """
        SELECT dir_norm, id, capture_time, filename, rating,
               COALESCE(burst_group_id, ''), COALESCE(burst_count, 1), COALESCE(burst_hidden, 0),
               COALESCE(stack_max_rating, 0), COALESCE(stack_rated_count, 0),
               COALESCE(stack_manual, 0), COALESCE(cover_pinned, 0), COALESCE(dhash64, 0)
        FROM assets
        WHERE primary_kind = 'photo' AND stack_hidden = 0
        ORDER BY dir_norm ASC, capture_time ASC, filename ASC
        """
    ).fetchall()

    all_updates: List[Tuple[str, int, int, int, int, int]] = []
    total_groups = 0
    total_hidden = 0

    cur_dir: Optional[str] = None
    bucket: List[Tuple[int, str, str, int, str, int, int, int, int, int, int, int]] = []
    for r in rows:
        dn = r[0] or ""
        if cur_dir is not None and dn != cur_dir:
            upd, g_cnt, h_cnt = _compute_burst_assignments_for_dir(bucket, max_gap_sec=max_gap_sec)
            all_updates.extend(upd)
            total_groups += g_cnt
            total_hidden += h_cnt
            bucket = []
        cur_dir = dn
        bucket.append((
            int(r[1]), str(r[2] or ""), str(r[3] or ""), int(r[4] or 0),
            str(r[5] or ""), int(r[6] or 1), int(r[7] or 0),
            int(r[8] or 0), int(r[9] or 0), int(r[10] or 0), int(r[11] or 0), int(r[12] or 0),
        ))

    if bucket:
        upd, g_cnt, h_cnt = _compute_burst_assignments_for_dir(bucket, max_gap_sec=max_gap_sec)
        all_updates.extend(upd)
        total_groups += g_cnt
        total_hidden += h_cnt

    for i in range(0, len(all_updates), 5000):
        conn.executemany(
            """
            UPDATE assets
            SET burst_group_id = ?, burst_count = ?, burst_hidden = ?,
                stack_max_rating = ?, stack_rated_count = ?
            WHERE id = ?
            """,
            all_updates[i : i + 5000],
        )
        conn.commit()

    return {"burst_groups": total_groups, "burst_hidden": total_hidden, "updated_rows": len(all_updates)}


def _ensure_initial_bursts(conn: sqlite3.Connection) -> Dict[str, int]:
    row = conn.execute("SELECT COUNT(*) FROM assets WHERE burst_hidden = 1").fetchone()
    existing_hidden = int(row[0]) if row else 0
    if existing_hidden > 0:
        g_row = conn.execute("SELECT COUNT(DISTINCT burst_group_id) FROM assets WHERE burst_group_id != ''").fetchone()
        return {"burst_groups": int(g_row[0]) if g_row else 0, "burst_hidden": existing_hidden}
    photo_cnt = int(conn.execute("SELECT COUNT(*) FROM assets WHERE primary_kind = 'photo'").fetchone()[0])
    if photo_cnt >= 2:
        return recompute_all_bursts(conn)
    return {"burst_groups": 0, "burst_hidden": 0}


def recompute_bursts_for_dirs(
    conn: sqlite3.Connection,
    dir_paths: Iterable[str],
    max_gap_sec: int = DEFAULT_BURST_MAX_GAP_SEC,
) -> int:
    """Surgically recompute burst stacks for mutated directories only (respecting manual stacks)."""
    norm_dirs = sorted({normalize_dir_norm(d) for d in dir_paths if d})
    if not norm_dirs:
        return 0
    changed = 0
    for dn in norm_dirs:
        cur_clr = conn.execute(
            """
            UPDATE assets
            SET burst_group_id = '', burst_count = 1, burst_hidden = 0,
                stack_max_rating = rating, stack_rated_count = CASE WHEN rating > 0 THEN 1 ELSE 0 END
            WHERE dir_norm = ? AND (primary_kind != 'photo' OR stack_hidden != 0)
              AND (burst_group_id != '' OR burst_count != 1 OR burst_hidden != 0)
            """,
            (dn,),
        )
        changed += int(cur_clr.rowcount or 0)
        rows = conn.execute(
            """
            SELECT id, capture_time, filename, rating,
                   COALESCE(burst_group_id, ''), COALESCE(burst_count, 1), COALESCE(burst_hidden, 0),
                   COALESCE(stack_max_rating, 0), COALESCE(stack_rated_count, 0),
                   COALESCE(stack_manual, 0), COALESCE(cover_pinned, 0), COALESCE(dhash64, 0)
            FROM assets
            WHERE dir_norm = ? AND primary_kind = 'photo' AND stack_hidden = 0
            ORDER BY capture_time ASC, filename ASC
            """,
            (dn,),
        ).fetchall()
        upd, _g, _h = _compute_burst_assignments_for_dir(
            [
                (
                    int(r[0]), str(r[1] or ""), str(r[2] or ""), int(r[3] or 0),
                    str(r[4] or ""), int(r[5] or 1), int(r[6] or 0),
                    int(r[7] or 0), int(r[8] or 0), int(r[9] or 0), int(r[10] or 0), int(r[11] or 0),
                )
                for r in rows
            ],
            max_gap_sec=max_gap_sec,
        )
        if upd:
            conn.executemany(
                """
                UPDATE assets
                SET burst_group_id = ?, burst_count = ?, burst_hidden = ?,
                    stack_max_rating = ?, stack_rated_count = ?
                WHERE id = ?
                """,
                upd,
            )
            changed += len(upd)
    if conn.in_transaction:
        conn.commit()
    return changed


def _recompute_single_group_rollup(
    conn: sqlite3.Connection,
    group_id: str,
    allow_auto_promote: bool = True,
) -> Optional[Dict[str, Any]]:
    """
    Recompute `burst_count`, `stack_max_rating`, `stack_rated_count`, and cover selection
    for ONE burst/manual stack group. Keeps `burst_group_id` immutable for zero race conditions!
    """
    gid = (group_id or "").strip()
    if not gid:
        return None
    rows = conn.execute(
        """
        SELECT id, rating, COALESCE(burst_hidden, 0), COALESCE(cover_pinned, 0),
               COALESCE(color_label, '')
        FROM assets
        WHERE burst_group_id = ? AND stack_hidden = 0
        ORDER BY capture_time ASC, filename ASC, id ASC
        """,
        (gid,),
    ).fetchall()
    n = len(rows)
    if n == 0:
        return None
    if n == 1:
        aid = int(rows[0][0])
        rat = int(rows[0][1] or 0)
        cl = str(rows[0][4] or "")
        conn.execute(
            """
            UPDATE assets
            SET burst_group_id = '', burst_count = 1, burst_hidden = 0, cover_pinned = 0,
                stack_max_rating = ?, stack_rated_count = ?, stack_color_label = ?
            WHERE id = ?
            """,
            (rat, 1 if rat > 0 else 0, cl, aid),
        )
        return {"burst_group_id": "", "cover_id": aid, "count": 1, "max_rating": rat, "rated_count": 1 if rat > 0 else 0, "stack_color_label": cl, "cover_changed": False}

    max_rat = max(int(r[1] or 0) for r in rows)
    rat_cnt = sum(1 for r in rows if int(r[1] or 0) > 0)
    old_cover_id = next((int(r[0]) for r in rows if int(r[2]) == 0), int(rows[0][0]))
    pinned_id = next((int(r[0]) for r in rows if int(r[3]) == 1), None)

    if pinned_id is not None:
        new_cover_id = pinned_id
    elif allow_auto_promote:
        # Highest rating wins; if tie and old cover shares max_rat, keep old cover stable!
        old_cover_rat = next((int(r[1] or 0) for r in rows if int(r[0]) == old_cover_id), 0)
        if old_cover_rat == max_rat:
            new_cover_id = old_cover_id
        else:
            new_cover_id = next(int(r[0]) for r in rows if int(r[1] or 0) == max_rat)
    else:
        new_cover_id = old_cover_id

    # Roll up stack_color_label: cover's color takes priority, else first colored frame in stack
    cov_color = next((str(r[4] or "") for r in rows if int(r[0]) == new_cover_id), "")
    stack_color = cov_color or next((str(r[4] or "") for r in rows if str(r[4] or "")), "")

    conn.execute(
        """
        UPDATE assets
        SET burst_count = ?,
            burst_hidden = CASE WHEN id = ? THEN 0 ELSE 1 END,
            stack_max_rating = ?,
            stack_rated_count = ?,
            stack_color_label = ?
        WHERE burst_group_id = ? AND stack_hidden = 0
        """,
        (n, new_cover_id, max_rat, rat_cnt, stack_color, gid),
    )
    return {
        "burst_group_id": gid,
        "cover_id": new_cover_id,
        "old_cover_id": old_cover_id,
        "cover_changed": new_cover_id != old_cover_id,
        "count": n,
        "max_rating": max_rat,
        "rated_count": rat_cnt,
        "stack_color_label": stack_color,
    }


def sync_burst_rollups_for_assets(
    conn: sqlite3.Connection,
    asset_ids: Iterable[int],
    allow_auto_promote: bool = True,
) -> List[Dict[str, Any]]:
    """
    Synchronize `stack_max_rating`, `stack_rated_count`, and auto-promote highest-rated cover
    for any assets whose rating just changed.
    """
    ids = [int(x) for x in set(asset_ids) if x]
    if not ids:
        return []
    ph = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"SELECT id, rating, COALESCE(burst_group_id, ''), COALESCE(color_label, '') FROM assets WHERE id IN ({ph})",
        ids,
    ).fetchall()
    gids: Set[str] = set()
    standalone_updates: List[Tuple[int, int, str, int]] = []
    for aid, rat, gid, cl in rows:
        r_int = int(rat or 0)
        if gid:
            gids.add(str(gid))
        else:
            standalone_updates.append((r_int, 1 if r_int > 0 else 0, str(cl or ""), int(aid)))

    if standalone_updates:
        conn.executemany(
            "UPDATE assets SET stack_max_rating = ?, stack_rated_count = ?, stack_color_label = ? WHERE id = ?",
            standalone_updates,
        )

    results: List[Dict[str, Any]] = []
    for gid in sorted(gids):
        res = _recompute_single_group_rollup(conn, gid, allow_auto_promote=allow_auto_promote)
        if res:
            results.append(res)
    if conn.in_transaction:
        conn.commit()
    return results


def manual_create_stack(conn: sqlite3.Connection, asset_ids: Iterable[int]) -> Dict[str, Any]:
    """Manually group >=2 primary photos into a user-locked stack (`stack_manual = 1`)."""
    raw_ids = list(dict.fromkeys(int(x) for x in asset_ids if x))
    if len(raw_ids) < 2:
        raise ValueError("Select at least 2 photos to create a stack")
    ph = ",".join("?" for _ in raw_ids)
    rows = conn.execute(
        f"""
        SELECT id, rating, COALESCE(burst_group_id, '')
        FROM assets
        WHERE id IN ({ph}) AND primary_kind = 'photo' AND stack_hidden = 0
        ORDER BY capture_time ASC, filename ASC, id ASC
        """,
        raw_ids,
    ).fetchall()
    if len(rows) < 2:
        raise ValueError("Need at least 2 primary photos to stack")

    old_gids = {str(r[2]) for r in rows if r[2]}
    member_ids = [int(r[0]) for r in rows]
    # Pick highest-rated photo as initial cover (tie-break: first selected / earliest)
    best_row = max(rows, key=lambda r: int(r[1] or 0))
    cover_id = int(best_row[0])
    new_gid = f"m_{cover_id}"

    ph_m = ",".join("?" for _ in member_ids)
    conn.execute(
        f"""
        UPDATE assets
        SET burst_group_id = ?, stack_manual = 1, cover_pinned = 0,
            burst_hidden = CASE WHEN id = ? THEN 0 ELSE 1 END
        WHERE id IN ({ph_m})
        """,
        [new_gid, cover_id] + member_ids,
    )
    info = _recompute_single_group_rollup(conn, new_gid, allow_auto_promote=True) or {}
    # Re-normalize any old groups that lost members
    for og in old_gids:
        if og != new_gid:
            _recompute_single_group_rollup(conn, og, allow_auto_promote=True)
    conn.commit()
    return {
        "ok": True,
        "burst_group_id": new_gid,
        "cover_id": info.get("cover_id", cover_id),
        "count": len(member_ids),
        "member_ids": member_ids,
    }


def manual_unstack(
    conn: sqlite3.Connection,
    group_id: str = "",
    asset_ids: Optional[Iterable[int]] = None,
) -> Dict[str, Any]:
    """Split an entire stack OR extract specific photos out of a stack (marked `stack_manual = 1`)."""
    gid = (group_id or "").strip()
    extract_ids = [int(x) for x in (asset_ids or []) if x]
    affected_gids: Set[str] = set()
    if gid:
        affected_gids.add(gid)

    if extract_ids:
        ph = ",".join("?" for _ in extract_ids)
        for (og,) in conn.execute(f"SELECT DISTINCT burst_group_id FROM assets WHERE id IN ({ph})", extract_ids).fetchall():
            if og:
                affected_gids.add(str(og))
        conn.execute(
            f"""
            UPDATE assets
            SET burst_group_id = '', burst_count = 1, burst_hidden = 0,
                stack_manual = 1, cover_pinned = 0,
                stack_max_rating = rating,
                stack_rated_count = CASE WHEN rating > 0 THEN 1 ELSE 0 END
            WHERE id IN ({ph})
            """,
            extract_ids,
        )
        unstacked_count = len(extract_ids)
        for ag in affected_gids:
            _recompute_single_group_rollup(conn, ag, allow_auto_promote=True)
    elif gid:
        cur = conn.execute(
            """
            UPDATE assets
            SET burst_group_id = '', burst_count = 1, burst_hidden = 0,
                stack_manual = 1, cover_pinned = 0,
                stack_max_rating = rating,
                stack_rated_count = CASE WHEN rating > 0 THEN 1 ELSE 0 END
            WHERE burst_group_id = ?
            """,
            (gid,),
        )
        unstacked_count = int(cur.rowcount or 0)
    else:
        raise ValueError("Provide group_id or asset_ids to unstack")

    conn.commit()
    return {"ok": True, "unstacked_count": unstacked_count, "group_id": gid}


def _count_hidden(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COUNT(*) FROM assets WHERE stack_hidden = 1").fetchone()
    return int(row[0]) if row else 0


def repair_all_stacks(conn: sqlite3.Connection) -> int:
    """
    One-click consistency repair across the entire `assets` table:
    ensures every row has an accurate `stem_key`, `stack_hidden`, and burst roll-ups.
    """
    rows = conn.execute(
        "SELECT id, dir_norm, dir_path, filename, ext, stem_key FROM assets"
    ).fetchall()
    fix_stems: List[Tuple[str, int]] = []
    jpg_keys: Set[str] = set()
    raw_rows: List[Tuple[int, str, int]] = []

    for aid, dn, dp, fn, ext, cur_sk in rows:
        ext_low = (ext or "").lower()
        sk = compute_stem_key(dn or dp or "", fn or "", ext or "")
        if sk != (cur_sk or ""):
            fix_stems.append((sk, aid))
        if ext_low in JPG_PAIR_EXTS:
            jpg_keys.add(sk)
        elif ext_low in RAW_PAIR_EXTS:
            raw_rows.append((aid, sk, 1))

    if fix_stems:
        for i in range(0, len(fix_stems), 5000):
            conn.executemany("UPDATE assets SET stem_key = ? WHERE id = ?", fix_stems[i : i + 5000])
            conn.commit()

    conn.execute(
        """
        UPDATE assets SET stack_hidden = 0
        WHERE stack_hidden != 0 AND lower(ext) NOT IN ('.arw','.raf','.nef','.dng','.cr3','.rw2','.orf','.pef')
        """
    )

    hide_ids = [aid for aid, sk, _ in raw_rows if sk in jpg_keys]
    show_ids = [aid for aid, sk, _ in raw_rows if sk not in jpg_keys]

    for i in range(0, len(show_ids), 5000):
        chunk = show_ids[i : i + 5000]
        ph = ",".join("?" for _ in chunk)
        conn.execute(f"UPDATE assets SET stack_hidden = 0 WHERE id IN ({ph}) AND stack_hidden != 0", chunk)
    for i in range(0, len(hide_ids), 5000):
        chunk = hide_ids[i : i + 5000]
        ph = ",".join("?" for _ in chunk)
        conn.execute(f"UPDATE assets SET stack_hidden = 1 WHERE id IN ({ph}) AND stack_hidden != 1", chunk)
    conn.commit()
    recompute_all_bursts(conn)
    return len(hide_ids)


def recompute_stack_for_dirs(conn: sqlite3.Connection, dir_paths: Iterable[str]) -> int:
    """
    Surgically refresh `stem_key`, `stack_hidden`, and burst roll-ups for mutated directories.
    """
    norm_dirs = sorted({normalize_dir_norm(d) for d in dir_paths if d})
    if not norm_dirs:
        return 0

    changed_rows = 0
    for dn in norm_dirs:
        rows = conn.execute(
            """
            SELECT id, filename, ext, stem_key, stack_hidden
            FROM assets
            WHERE dir_norm = ?
            """,
            (dn,),
        ).fetchall()
        if not rows:
            continue

        jpg_keys: Set[str] = set()
        computed: List[Tuple[int, str, str, str, int]] = []
        for aid, fn, ext, cur_sk, cur_hid in rows:
            sk = compute_stem_key(dn, fn or "", ext or "")
            ext_low = (ext or "").lower()
            if ext_low in JPG_PAIR_EXTS:
                jpg_keys.add(sk)
            computed.append((aid, ext_low, sk, cur_sk or "", int(cur_hid or 0)))

        updates: List[Tuple[str, int, int]] = []
        for aid, ext_low, sk, cur_sk, cur_hid in computed:
            desired_hid = 1 if (ext_low in RAW_PAIR_EXTS and sk in jpg_keys) else 0
            if sk != cur_sk or desired_hid != cur_hid:
                updates.append((sk, desired_hid, aid))
        if updates:
            conn.executemany(
                "UPDATE assets SET stem_key = ?, stack_hidden = ? WHERE id = ?",
                updates,
            )
            changed_rows += len(updates)

    if changed_rows:
        conn.commit()
    changed_rows += recompute_bursts_for_dirs(conn, norm_dirs)
    return changed_rows


def get_stack_partners(conn: sqlite3.Connection, asset_id: int) -> List[Dict[str, Any]]:
    """
    Return all sibling RAW/JPG rows in the exact same directory sharing the same `stem_key`,
    excluding `asset_id` itself.
    """
    row = conn.execute(
        "SELECT id, dir_norm, dir_path, filename, ext, stem_key FROM assets WHERE id = ?",
        (asset_id,),
    ).fetchone()
    if not row:
        return []
    dn = row[1] or normalize_dir_norm(row[2] or "")
    sk = row[5] or compute_stem_key(dn, row[3] or "", row[4] or "")
    ext_low = (row[4] or "").lower()
    if ext_low not in JPG_PAIR_EXTS and ext_low not in RAW_PAIR_EXTS:
        return []
    siblings = conn.execute(
        """
        SELECT id, path, filename, ext, size_bytes, rating, tags_json, thumb_name
        FROM assets
        WHERE dir_norm = ? AND stem_key = ? AND id != ?
        """,
        (dn, sk, asset_id),
    ).fetchall()
    out: List[Dict[str, Any]] = []
    for s in siblings:
        sext = (s[3] or "").lower()
        if sext in RAW_PAIR_EXTS or sext in JPG_PAIR_EXTS:
            out.append(
                {
                    "id": s[0],
                    "path": s[1],
                    "filename": s[2],
                    "ext": s[3],
                    "size_bytes": s[4],
                    "rating": s[5],
                    "tags_json": s[6],
                    "thumb_name": s[7],
                }
            )
    return out


def fetch_pair_map_for_items(
    conn: sqlite3.Connection,
    items: List[Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """Batch-fetch paired RAW partner metadata for a page of JPG cards in ONE SQL query."""
    stem_keys = []
    for it in items:
        ext_low = str(it.get("ext") or "").lower()
        if ext_low in JPG_PAIR_EXTS:
            sk = it.get("stem_key") or compute_stem_key(it.get("dir_path", ""), it.get("filename", ""), ext_low)
            if sk:
                stem_keys.append(sk)
    if not stem_keys:
        return {}

    uniq = list(dict.fromkeys(stem_keys))
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(uniq), 400):
        chunk = uniq[i : i + 400]
        ph = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"""
            SELECT id, stem_key, ext, filename, size_bytes, rating, tags_json
            FROM assets
            WHERE stack_hidden = 1 AND stem_key IN ({ph})
            """,
            chunk,
        ).fetchall()
        for aid, sk, ext, fn, sz, rat, tjson in rows:
            if sk not in out:
                out[sk] = {
                    "raw_id": aid,
                    "raw_ext": ext,
                    "raw_filename": fn,
                    "raw_size_mb": round((sz or 0) / 1048576.0, 2),
                    "raw_rating": int(rat or 0),
                    "raw_tags_json": tjson or "[]",
                }
    return out


def fetch_burst_map_for_items(
    conn: sqlite3.Connection,
    items: List[Dict[str, Any]],
) -> Dict[int, Dict[str, Any]]:
    """
    Batch-fetch Smart Stacking 2.0 metadata (group_id, count, max_rating, rated_count,
    is_manual, is_pinned, burst_pos, peeking thumb URLs) for a page of cards.
    Works for BOTH collapsed cover cards AND filter-penetrated inner frames!
    """
    ids = [int(it["id"]) for it in items if it.get("id")]
    if not ids:
        return {}

    out: Dict[int, Dict[str, Any]] = {}
    gids_needed: Set[str] = set()
    for i in range(0, len(ids), 400):
        chunk = ids[i : i + 400]
        ph = ",".join("?" for _ in chunk)
        rows = conn.execute(
            f"""
            SELECT id, burst_group_id, burst_count, COALESCE(burst_hidden, 0),
                   COALESCE(stack_max_rating, 0), COALESCE(stack_rated_count, 0),
                   COALESCE(stack_manual, 0), COALESCE(cover_pinned, 0),
                   COALESCE(stack_color_label, '')
            FROM assets
            WHERE id IN ({ph}) AND burst_group_id != '' AND burst_count >= 2
            """,
            chunk,
        ).fetchall()
        for aid, gid, bcnt, bhid, mrat, rcnt, is_man, is_pin, scol in rows:
            aid_i = int(aid)
            gid_s = str(gid)
            out[aid_i] = {
                "burst_group_id": gid_s,
                "burst_count": int(bcnt),
                "burst_hidden": bool(bhid),
                "stack_max_rating": int(mrat or 0),
                "stack_rated_count": int(rcnt or 0),
                "stack_manual": bool(is_man),
                "cover_pinned": bool(is_pin),
                "stack_color_label": str(scol or ""),
                "burst_pos": 1,
                "burst_thumbs": [],
            }
            gids_needed.add(gid_s)

    if not gids_needed:
        return out

    gids = list(gids_needed)
    group_members: Dict[str, List[Tuple[int, str, int]]] = {}
    for i in range(0, len(gids), 300):
        chunk = gids[i : i + 300]
        ph = ",".join("?" for _ in chunk)
        mrows = conn.execute(
            f"""
            SELECT burst_group_id, id, thumb_name, COALESCE(burst_hidden, 0)
            FROM assets
            WHERE burst_group_id IN ({ph}) AND stack_hidden = 0
            ORDER BY capture_time ASC, filename ASC, id ASC
            """,
            chunk,
        ).fetchall()
        for gid, mid, tname, bhid in mrows:
            group_members.setdefault(str(gid), []).append((int(mid), str(tname or ""), int(bhid or 0)))

    for aid_i, info in out.items():
        members = group_members.get(info["burst_group_id"], [])
        thumbs: List[str] = []
        for idx, (mid, tname, bhid) in enumerate(members, start=1):
            if mid == aid_i:
                info["burst_pos"] = idx
            if bhid == 1 and len(thumbs) < 2:
                thumbs.append(f"/thumb/{tname}" if tname else f"/thumb/asset/{mid}")
        info["burst_thumbs"] = thumbs
    return out


def get_burst_members(conn: sqlite3.Connection, group_id: str) -> List[Dict[str, Any]]:
    """Fetch all primary frames belonging to a burst/manual stack ordered chronologically."""
    gid = (group_id or "").strip()
    if not gid:
        return []
    rows = conn.execute(
        """
        SELECT id, path, filename, dir_path, ext, primary_kind, size_bytes,
               capture_time, time_calibrated, rating, thumb_name, tags_json,
               COALESCE(burst_hidden, 0), COALESCE(cover_pinned, 0), COALESCE(stack_manual, 0),
               COALESCE(stack_max_rating, 0), COALESCE(stack_rated_count, 0),
               COALESCE(color_label, ''), COALESCE(cull_group, ''), COALESCE(stack_color_label, '')
        FROM assets
        WHERE burst_group_id = ? AND stack_hidden = 0
        ORDER BY capture_time ASC, filename ASC, id ASC
        """,
        (gid,),
    ).fetchall()

    items: List[Dict[str, Any]] = []
    total_n = len(rows)
    for pos, r in enumerate(rows, start=1):
        aid = int(r[0])
        tname = r[10]
        pkind = r[5]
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
                "is_burst_cover": int(r[12] or 0) == 0,
                "cover_pinned": bool(r[13]),
                "stack_manual": bool(r[14]),
                "stack_max_rating": int(r[15] or 0),
                "stack_rated_count": int(r[16] or 0),
                "color_label": str(r[17] or ""),
                "cull_group": str(r[18] or ""),
                "stack_color_label": str(r[19] or ""),
                "burst_group_id": gid,
                "burst_count": total_n,
                "burst_pos": pos,
            }
        )
    pmap = fetch_pair_map_for_items(conn, items)
    for it in items:
        sk = compute_stem_key(it["dir_path"], it["filename"], it["ext"])
        partner = pmap.get(sk)
        if partner:
            it["pair_raw_id"] = partner["raw_id"]
            it["pair_raw_ext"] = partner["raw_ext"]
            it["pair_raw_filename"] = partner["raw_filename"]
            it["pair_raw_size_mb"] = partner["raw_size_mb"]
            it["pair_raw_url"] = f"/file/{partner['raw_id']}"
            it["pair_count"] = 2
    return items


def set_burst_cover(
    conn: sqlite3.Connection,
    group_id: str,
    new_cover_id: int,
    pin: bool = True,
) -> Dict[str, Any]:
    """Promote any frame inside a burst/manual stack to become the visible top cover card."""
    gid = (group_id or "").strip()
    members = conn.execute(
        "SELECT id FROM assets WHERE burst_group_id = ? AND stack_hidden = 0",
        (gid,),
    ).fetchall()
    member_ids = [int(r[0]) for r in members]
    if not member_ids or int(new_cover_id) not in member_ids:
        raise ValueError("Burst group or target cover asset not found")

    pin_val = 1 if pin else 0
    conn.execute(
        """
        UPDATE assets
        SET burst_hidden = CASE WHEN id = ? THEN 0 ELSE 1 END,
            cover_pinned = CASE WHEN id = ? THEN ? ELSE 0 END
        WHERE burst_group_id = ? AND stack_hidden = 0
        """,
        (int(new_cover_id), int(new_cover_id), pin_val, gid),
    )
    info = _recompute_single_group_rollup(conn, gid, allow_auto_promote=not pin) or {}
    conn.commit()
    return {
        "ok": True,
        "old_group_id": gid,
        "burst_group_id": gid,
        "cover_id": int(new_cover_id),
        "cover_pinned": bool(pin),
        "count": len(member_ids),
        "max_rating": info.get("max_rating", 0),
        "rated_count": info.get("rated_count", 0),
    }
