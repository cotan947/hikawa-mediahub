#!/usr/bin/env python3
"""
Hikawa MediaHub Smart Stacking 2.0 & Zero-Perception Smart Scraper Test Suite.

Verifies:
  1. Auto-cover promotion on higher member rating + pinned cover protection.
  2. Filter-penetrating query engine (`stack_mode`: smart vs strict vs flat) for
     min_rating, Rating/* tags, search q, and rating_desc stack-max sorting.
  3. Logical photo tag counts (RAW+JPG pair counts as 1, not 2).
  4. Manual stack create & unstack surviving `recompute_stack_for_dirs`.
  5. SmartScraperEngine: L0 viewport mtime detection, temp-file filtering,
     self-write echo suppression, quick_hash Move/Rename Survival (reusing
     thumb_name + rating + tags), and scraper status/config/patrol APIs.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import urlencode

from PIL import Image

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
sys.path.insert(0, str(SRC_DIR))


class _MiniResp:
    def __init__(self, status_code: int, headers: dict[str, str], body: bytes) -> None:
        self.status_code = status_code
        self.headers = headers
        self.content = body

    def json(self):
        return json.loads(self.content.decode("utf-8"))


_LOOP = asyncio.SelectorEventLoop()


class _MiniAsgiClient:
    def __init__(self, app, client=("127.0.0.1", 50000)) -> None:
        self.app = app
        self.client = client
        self.cookies: dict[str, str] = {}

    def request(self, method: str, path: str, *, params=None, json_body=None, headers=None) -> _MiniResp:
        qs = urlencode(params or {}, doseq=True).encode("utf-8")
        req_headers = {"host": "testserver", "accept-encoding": "gzip"}
        if headers:
            for k, v in headers.items():
                req_headers[k.lower()] = v
        if self.cookies and "cookie" not in req_headers:
            req_headers["cookie"] = "; ".join(f"{k}={v}" for k, v in self.cookies.items())
        body_bytes = b""
        if json_body is not None:
            body_bytes = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
            req_headers["content-type"] = "application/json"
            req_headers["content-length"] = str(len(body_bytes))

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method.upper(),
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("utf-8"),
            "query_string": qs,
            "headers": [(k.encode("latin-1"), v.encode("latin-1")) for k, v in req_headers.items()],
            "client": self.client,
            "server": ("127.0.0.1", 8765),
        }
        status_holder = [500]
        resp_headers: dict[str, str] = {}
        chunks: list[bytes] = []
        sent = [False]

        async def receive():
            if not sent[0]:
                sent[0] = True
                return {"type": "http.request", "body": body_bytes, "more_body": False}
            return {"type": "http.disconnect"}

        async def send(msg):
            if msg["type"] == "http.response.start":
                status_holder[0] = int(msg["status"])
                for hk, hv in msg.get("headers", []):
                    ks, vs = hk.decode("latin-1").lower(), hv.decode("latin-1")
                    if ks == "set-cookie":
                        c = SimpleCookie()
                        c.load(vs)
                        for ck, m in c.items():
                            self.cookies[ck] = m.value
                    resp_headers[ks] = vs
            elif msg["type"] == "http.response.body":
                chunks.append(msg.get("body", b""))

        _LOOP.run_until_complete(self.app(scope, receive, send))
        raw = b"".join(chunks)
        if resp_headers.get("content-encoding") == "gzip" and raw:
            raw = gzip.decompress(raw)
        return _MiniResp(status_holder[0], resp_headers, raw)

    def get(self, path: str, **kw) -> _MiniResp:
        return self.request("GET", path, **kw)

    def post(self, path: str, *, json=None, **kw) -> _MiniResp:
        return self.request("POST", path, json_body=json, **kw)


def _make_jpeg(path: Path, color: tuple[int, int, int], size: tuple[int, int] = (320, 240)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    im = Image.new("RGB", size, color)
    px = im.load()
    for y in range(size[1]):
        for x in range(size[0]):
            if (x + y) % 32 < 16:
                px[x, y] = (min(255, color[0] + 35), max(0, color[1] - 30), min(255, color[2] + 20))
    im.save(path, format="JPEG", quality=90)


class TestSmartStackAndScraper(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory(prefix="hikawa_smart2_test_")
        base = Path(cls._tmp.name)
        cls.data_dir = base / "data"
        cls.shoot_root = base / "nas_shoot"
        cls.data_dir.mkdir(parents=True, exist_ok=True)
        cls.shoot_root.mkdir(parents=True, exist_ok=True)

        (cls.data_dir / "config.json").write_text(
            json.dumps(
                {
                    "shoot_root": str(cls.shoot_root),
                    "default_shoot_folder": str(cls.shoot_root),
                    "private_roots": [],
                    "auth_mode": "write_only",
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        os.environ["HIKAWA_DATA_DIR"] = str(cls.data_dir)
        os.environ["HIKAWA_DISABLE_BG_SCRAPER"] = "1"

        import mediahub_server as srv
        from stack_manager import recompute_stack_for_dirs

        cls.srv = srv
        cls.recompute_stack_for_dirs = staticmethod(recompute_stack_for_dirs)
        cls.client = _MiniAsgiClient(srv.app)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.srv.SMART_SCRAPER.stop()
        except Exception:
            pass
        try:
            cls.srv.POOL.close_all()
        except Exception:
            pass
        cls._tmp.cleanup()

    def test_01_auto_cover_promotion_pin_and_filter_penetration(self) -> None:
        """Smart Stacking 2.0: auto-promote highest rated frame, respect pin, penetrate filters!"""
        bdir = self.shoot_root / "2026" / "202612" / "BurstTest"
        conn = self.srv.get_conn()
        ids: list[int] = []
        base_ts = "2026-12-22 14:00:0"
        for i in range(4):
            fp = bdir / f"DSC0100{i + 1}.JPG"
            _make_jpeg(fp, (40 + i * 25, 190, 175))
            item = self.srv.fs_mod._index_any_file_to_db(conn, fp)
            aid = int(item["id"])
            conn.execute("UPDATE assets SET capture_time = ? WHERE id = ?", (f"{base_ts}{i}", aid))
            ids.append(aid)

        # Standalone photo rated 3★ (taken later, so time_desc puts it first, rating_desc should put 5★ burst above it!)
        solo = bdir / "DSC09999.JPG"
        _make_jpeg(solo, (220, 120, 90))
        solo_id = int(self.srv.fs_mod._index_any_file_to_db(conn, solo)["id"])
        conn.execute("UPDATE assets SET capture_time = '2026-12-22 15:00:00' WHERE id = ?", (solo_id,))
        conn.commit()
        self.recompute_stack_for_dirs(conn, [str(bdir)])
        self.srv.invalidate_caches(spaces_only=False)

        # Rate standalone to 3★
        r_solo = self.client.post("/api/assets/tag", json={"asset_ids": [solo_id], "rating": 3})
        self.assertEqual(r_solo.status_code, 200)

        # Initially frame #1 (ids[0]) is burst cover
        r_init = self.client.get(
            "/api/assets",
            params={"space": "shoot", "folders": [str(bdir)], "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "smart"},
        )
        self.assertEqual(r_init.status_code, 200)
        items_init = r_init.json()["items"]
        self.assertEqual(len(items_init), 2)
        burst_cov = next(x for x in items_init if x.get("burst_group_id"))
        gid = burst_cov["burst_group_id"]
        self.assertEqual(burst_cov["id"], ids[0])
        self.assertEqual(burst_cov["burst_count"], 4)

        # 1) Rate hidden frame #3 (ids[2]) to 5★ -> MUST AUTO-PROMOTE to cover!
        r_rate3 = self.client.post("/api/assets/tag", json={"asset_ids": [ids[2]], "rating": 5})
        self.assertEqual(r_rate3.status_code, 200)
        su = r_rate3.json()["stack_updates"]
        self.assertEqual(len(su), 1)
        self.assertEqual(su[0]["burst_group_id"], gid)
        self.assertEqual(su[0]["cover_id"], ids[2])
        self.assertTrue(su[0]["cover_changed"])
        self.assertEqual(su[0]["max_rating"], 5)
        self.assertEqual(su[0]["rated_count"], 1)

        # 2) Pin cover explicitly to frame #1 (ids[0]), then rate frame #4 (ids[3]) to 4★
        r_pin = self.client.post(f"/api/stacks/burst/{gid}/cover", json={"asset_id": ids[0], "pin": True})
        self.assertEqual(r_pin.status_code, 200)
        self.assertTrue(r_pin.json()["cover_pinned"])

        r_rate4 = self.client.post("/api/assets/tag", json={"asset_ids": [ids[3]], "rating": 4})
        self.assertEqual(r_rate4.status_code, 200)
        self.assertEqual(r_rate4.json()["stack_updates"][0]["cover_id"], ids[0])  # pin protected!
        self.assertEqual(r_rate4.json()["stack_updates"][0]["rated_count"], 2)

        # 3) Unfiltered rating_desc sort: burst (cover=0★, stack_max_rating=5) MUST sort ABOVE standalone 3★!
        r_sort = self.client.get(
            "/api/assets",
            params={
                "space": "shoot", "folders": [str(bdir)],
                "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "smart", "sort": "rating_desc",
            },
        )
        self.assertEqual(r_sort.status_code, 200)
        sorted_items = r_sort.json()["items"]
        self.assertEqual(sorted_items[0]["id"], ids[0])
        self.assertEqual(sorted_items[0]["stack_max_rating"], 5)
        self.assertEqual(sorted_items[0]["stack_rated_count"], 2)
        self.assertFalse(sorted_items[0]["burst_penetrated"])

        # 4) FILTER PENETRATION (stack_mode=smart, min_rating=4): MUST surface BOTH hidden rated frames #3 & #4!
        r_pen = self.client.get(
            "/api/assets",
            params={
                "space": "shoot", "folders": [str(bdir)],
                "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "smart", "min_rating": "4",
            },
        )
        self.assertEqual(r_pen.status_code, 200)
        pen_data = r_pen.json()
        self.assertTrue(pen_data["burst_penetrated"])
        pen_ids = {x["id"] for x in pen_data["items"]}
        self.assertEqual(pen_ids, {ids[2], ids[3]})
        for it in pen_data["items"]:
            self.assertTrue(it["burst_penetrated"])
            self.assertEqual(it["burst_group_id"], gid)
            self.assertIn(it["burst_pos"], (3, 4))

        # 5) Tag filter penetration (include=Rating/5星): surfaces hidden #3 directly!
        r_tag_pen = self.client.get(
            "/api/assets",
            params={
                "space": "shoot", "folders": [str(bdir)],
                "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "smart", "include": ["Rating/5星"],
            },
        )
        self.assertEqual([x["id"] for x in r_tag_pen.json()["items"]], [ids[2]])

        # 6) Strict mode (stack_mode=strict, min_rating=4): does NOT penetrate (pinned cover #1 is 0★ -> 0 matches)
        r_strict = self.client.get(
            "/api/assets",
            params={
                "space": "shoot", "folders": [str(bdir)],
                "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "strict", "min_rating": "4",
            },
        )
        self.assertEqual(len(r_strict.json()["items"]), 0)

    def test_02_logical_photo_tag_counts(self) -> None:
        """RAW+JPG pair counts as 1 logical photo in /api/tags?stack_pairs=1 (fixes 2x inflation)."""
        pdir = self.shoot_root / "2026" / "202612" / "PairTagCount"
        jpg = pdir / "DSC02001.JPG"
        arw = pdir / "DSC02001.ARW"
        _make_jpeg(jpg, (88, 205, 190))
        arw.write_bytes(b"FAKE_ARW_" + b"\x01\x02" * 2048)

        conn = self.srv.get_conn()
        jpg_id = int(self.srv.fs_mod._index_any_file_to_db(conn, jpg)["id"])
        self.srv.fs_mod._index_any_file_to_db(conn, arw)
        conn.commit()
        self.recompute_stack_for_dirs(conn, [str(pdir)])

        r_tag = self.client.post("/api/assets/tag", json={"asset_ids": [jpg_id], "rating": 5, "sync_pair": True})
        self.assertEqual(r_tag.status_code, 200)

        t_stacked = self.client.get("/api/tags", params={"space": "shoot", "folders": [str(pdir)], "stack_pairs": "1"}).json()
        r5_stacked = next(x["count"] for x in t_stacked["namespaces"]["Rating"] if x["tag"] == "Rating/5星")
        self.assertEqual(r5_stacked, 1)

        t_flat = self.client.get("/api/tags", params={"space": "shoot", "folders": [str(pdir)], "stack_pairs": "0"}).json()
        r5_flat = next(x["count"] for x in t_flat["namespaces"]["Rating"] if x["tag"] == "Rating/5星")
        self.assertEqual(r5_flat, 2)

    def test_03_manual_stack_and_unstack_survive_rescan(self) -> None:
        """Manual stack create & unstack stay locked (`stack_manual=1`) across `recompute_stack_for_dirs`."""
        mdir = self.shoot_root / "2026" / "202612" / "ManualStack"
        p1 = mdir / "IMG_A.JPG"
        p2 = mdir / "IMG_B.JPG"
        _make_jpeg(p1, (100, 160, 220))
        _make_jpeg(p2, (220, 160, 100))

        conn = self.srv.get_conn()
        id1 = int(self.srv.fs_mod._index_any_file_to_db(conn, p1)["id"])
        id2 = int(self.srv.fs_mod._index_any_file_to_db(conn, p2)["id"])
        conn.execute("UPDATE assets SET capture_time = '2026-12-22 10:00:00' WHERE id = ?", (id1,))
        conn.execute("UPDATE assets SET capture_time = '2026-12-22 18:00:00' WHERE id = ?", (id2,))
        conn.commit()

        r_mk = self.client.post("/api/stacks/manual/create", json={"asset_ids": [id1, id2]})
        self.assertEqual(r_mk.status_code, 200)
        mgid = r_mk.json()["burst_group_id"]
        self.assertTrue(mgid.startswith("m_"))

        # Rescan MUST preserve manual stack even though capture_time gap is 8 hours!
        self.recompute_stack_for_dirs(conn, [str(mdir)])
        row_cnt = conn.execute("SELECT COUNT(*) FROM assets WHERE burst_group_id = ?", (mgid,)).fetchone()[0]
        self.assertEqual(row_cnt, 2)

        # Unstack cleanly
        r_un = self.client.post("/api/stacks/manual/unstack", json={"group_id": mgid})
        self.assertEqual(r_un.status_code, 200)
        self.assertEqual(r_un.json()["unstacked_count"], 2)
        self.recompute_stack_for_dirs(conn, [str(mdir)])
        left = conn.execute("SELECT COUNT(*) FROM assets WHERE id IN (?, ?) AND burst_group_id != ''", (id1, id2)).fetchone()[0]
        self.assertEqual(left, 0)

    def test_04_smart_scraper_settle_gate_and_move_survival(self) -> None:
        """SmartScraperEngine: ignores temp files, indexes settled new files, survives folder move with thumb+rating!"""
        from smart_scraper import compute_quick_hash

        src_dir = self.shoot_root / "2026" / "202612" / "ScraperSrc"
        dst_dir = self.shoot_root / "2026" / "202612" / "ScraperDst"
        src_dir.mkdir(parents=True, exist_ok=True)
        dst_dir.mkdir(parents=True, exist_ok=True)

        # 1) Create a temp file (must be ignored) and a real settled photo (backdate mtime by 10s)
        tmp_file = src_dir / "copying.jpg.tmp"
        tmp_file.write_bytes(b"partial")
        photo = src_dir / "A7C2_MOVE_ME.JPG"
        _make_jpeg(photo, (64, 215, 195), (480, 360))
        old_t = time.time() - 12.0
        os.utime(photo, (old_t, old_t))

        scraper = self.srv.SMART_SCRAPER
        need_retry = scraper._sync_single_directory(str(src_dir), "shoot")
        self.assertFalse(need_retry)

        conn = self.srv.get_conn()
        # Temp file NOT indexed
        self.assertIsNone(conn.execute("SELECT id FROM assets WHERE path = ?", (str(tmp_file),)).fetchone())
        row = conn.execute("SELECT id, thumb_name, quick_hash FROM assets WHERE path = ?", (str(photo),)).fetchone()
        self.assertIsNotNone(row)
        orig_id, orig_thumb, orig_qh = int(row[0]), str(row[1]), str(row[2])
        self.assertTrue(orig_thumb)
        self.assertEqual(orig_qh, compute_quick_hash(photo))

        # Rate & tag original photo before external NAS folder move!
        r_tag = self.client.post("/api/assets/tag", json={"asset_ids": [orig_id], "rating": 5, "add_tags": ["Event/Live"]})
        self.assertEqual(r_tag.status_code, 200)

        # 2) Simulate user moving the file directly in Windows Explorer / NAS SMB to ScraperDst!
        moved_photo = dst_dir / "A7C2_RENAMED_AFTER_MOVE.JPG"
        shutil.move(str(photo), str(moved_photo))
        os.utime(moved_photo, (old_t, old_t))

        # Sync old dir (records orphan fingerprint) then sync new dir (matches fingerprint -> MOVE SURVIVAL!)
        scraper._sync_single_directory(str(src_dir), "shoot")
        scraper._sync_single_directory(str(dst_dir), "shoot")

        moved_row = conn.execute(
            "SELECT thumb_name, rating, tags_json, quick_hash FROM assets WHERE path = ?",
            (str(moved_photo),),
        ).fetchone()
        self.assertIsNotNone(moved_row)
        self.assertEqual(moved_row[0], orig_thumb)   # Reused existing thumbnail!
        self.assertEqual(int(moved_row[1]), 5)       # Rating survived!
        self.assertIn("Event/Live", json.loads(moved_row[2]))  # Tag survived!
        self.assertEqual(moved_row[3], orig_qh)
        self.assertGreaterEqual(scraper.today_moved, 1)

        # 3) Verify Scraper HTTP endpoints (status + config persistence)
        r_st = self.client.get("/api/scraper/status")
        self.assertEqual(r_st.status_code, 200)
        self.assertEqual(r_st.json()["daily_patrol_time"], "03:30")

        r_cfg = self.client.post("/api/scraper/config", json={"mode": "auto", "daily_patrol_hour": 4, "daily_patrol_minute": 15})
        self.assertEqual(r_cfg.status_code, 200)
        self.assertEqual(r_cfg.json()["status"]["daily_patrol_time"], "04:15")

    def test_05_color_labeling_custom_groups_xmp_and_stack_propagation(self) -> None:
        """Color labels & custom groups write XMP xmp:Label, propagate whole-stack, and penetrate filters."""
        cdir = self.shoot_root / "2026" / "202612" / "ColorGroupTest"
        conn = self.srv.get_conn()
        ids: list[int] = []
        for i in range(3):
            fp = cdir / f"DSC0500{i + 1}.JPG"
            _make_jpeg(fp, (90 + i * 30, 150, 210))
            aid = int(self.srv.fs_mod._index_any_file_to_db(conn, fp)["id"])
            conn.execute("UPDATE assets SET capture_time = ? WHERE id = ?", (f"2026-12-23 10:00:0{i}", aid))
            ids.append(aid)
        conn.commit()
        self.recompute_stack_for_dirs(conn, [str(cdir)])
        self.srv.invalidate_caches(spaces_only=False)

        # 1) Single-frame color on hidden burst frame #2 -> rolls up stack_color_label + penetrates color filter
        r_c1 = self.client.post(
            "/api/assets/tag",
            json={"asset_ids": [ids[1]], "color_label": "red", "apply_to_stack": False},
        )
        self.assertEqual(r_c1.status_code, 200)
        xmp_text = Path(f"{cdir / 'DSC05002.JPG'}.xmp").read_text(encoding="utf-8")
        self.assertIn('xmp:Label="Red"', xmp_text)
        self.assertIn("Color/Red", xmp_text)

        r_filt = self.client.get(
            "/api/assets",
            params={
                "space": "shoot", "folders": [str(cdir)],
                "stack_pairs": "1", "stack_bursts": "1", "stack_mode": "smart", "color": "red",
            },
        )
        self.assertEqual(r_filt.status_code, 200)
        self.assertTrue(r_filt.json()["burst_penetrated"])
        self.assertEqual([x["id"] for x in r_filt.json()["items"]], [ids[1]])

        # 2) Whole-stack color + custom group via cover card (`apply_to_stack=True`)
        r_c2 = self.client.post(
            "/api/assets/tag",
            json={"asset_ids": [ids[0]], "color_label": "green", "cull_group": "舞台A组", "apply_to_stack": True},
        )
        self.assertEqual(r_c2.status_code, 200)
        self.assertEqual(r_c2.json()["updated"], 3)
        for aid in ids:
            row = conn.execute("SELECT color_label, cull_group FROM assets WHERE id = ?", (aid,)).fetchone()
            self.assertEqual(row[0], "green")
            self.assertEqual(row[1], "舞台A组")

        r_grps = self.client.get("/api/cull/groups", params={"space": "shoot", "folders": [str(cdir)]})
        self.assertEqual(r_grps.status_code, 200)
        self.assertEqual(r_grps.json()["groups"], [{"name": "舞台A组", "count": 3}])

    def test_06_cull_progress_checkpoint_pin_protection(self) -> None:
        """Cull checkpoints save resume anchor, protect manual pins from auto overwrite, and delete cleanly."""
        cp_dir = self.shoot_root / "2026" / "202612" / "CheckpointTest"
        p1 = cp_dir / "CP_001.JPG"
        p2 = cp_dir / "CP_002.JPG"
        _make_jpeg(p1, (120, 200, 180))
        _make_jpeg(p2, (200, 120, 180))
        conn = self.srv.get_conn()
        id1 = int(self.srv.fs_mod._index_any_file_to_db(conn, p1)["id"])
        id2 = int(self.srv.fs_mod._index_any_file_to_db(conn, p2)["id"])
        conn.commit()

        # 1) Save auto checkpoint -> readable
        r1 = self.client.post(
            "/api/cull/checkpoint",
            json={"space": "shoot", "dir_path": str(cp_dir), "asset_id": id1, "is_pinned": False},
        )
        self.assertEqual(r1.status_code, 200)
        g1 = self.client.get("/api/cull/checkpoint", params={"space": "shoot", "dir": str(cp_dir)}).json()
        self.assertTrue(g1["found"])
        self.assertEqual(g1["checkpoint"]["asset_id"], id1)
        self.assertFalse(g1["checkpoint"]["is_pinned"])

        # 2) Pin manual checkpoint to id2 -> subsequent auto checkpoint on id1 MUST NOT overwrite pin!
        r2 = self.client.post(
            "/api/cull/checkpoint",
            json={"space": "shoot", "dir_path": str(cp_dir), "asset_id": id2, "note": "选到这里", "is_pinned": True},
        )
        self.assertEqual(r2.status_code, 200)
        r3 = self.client.post(
            "/api/cull/checkpoint",
            json={"space": "shoot", "dir_path": str(cp_dir), "asset_id": id1, "is_pinned": False},
        )
        self.assertTrue(r3.json().get("skipped_due_to_pin"))
        g2 = self.client.get("/api/cull/checkpoint", params={"space": "shoot", "dir": str(cp_dir)}).json()
        self.assertEqual(g2["checkpoint"]["asset_id"], id2)
        self.assertTrue(g2["checkpoint"]["is_pinned"])

        # 3) Clear checkpoint cleanly
        r_del = self.client.request("DELETE", "/api/cull/checkpoint", params={"space": "shoot", "dir": str(cp_dir)})
        self.assertEqual(r_del.status_code, 200)
        g3 = self.client.get("/api/cull/checkpoint", params={"space": "shoot", "dir": str(cp_dir)}).json()
        self.assertFalse(g3["found"])

    def test_07_binary_raw_preview_warm_pool_and_disk_lru_gc(self) -> None:
        """Pure-Python binary RAW extractor (RAF & TIFF/ARW), /api/preview/warm, and PreviewCacheGC LRU eviction."""
        import io
        import struct
        from preview_engine import PreviewCacheGC, build_raw_preview_fast, extract_raw_embedded_jpeg_fast

        raw_dir = self.shoot_root / "2026" / "202612" / "RawFastTest"
        raw_dir.mkdir(parents=True, exist_ok=True)

        # Build a valid >=32KB JPEG payload to embed inside synthetic Fuji .RAF & Sony .ARW files
        im = Image.new("RGB", (1200, 800), (65, 195, 185))
        px = im.load()
        for y in range(0, 800, 2):
            for x in range(0, 1200, 2):
                px[x, y] = ((x * 7) % 255, (y * 5) % 255, ((x ^ y) * 3) % 255)
        jbuf = io.BytesIO()
        im.save(jbuf, format="JPEG", quality=92)
        jpg_bytes = jbuf.getvalue()
        self.assertGreater(len(jpg_bytes), 30000)

        # 1) Synthetic Fuji .RAF: magic + offset/len at 0x54
        raf_path = raw_dir / "DSCF8888.RAF"
        raf_off = 256
        raf_hdr = bytearray(raf_off)
        raf_hdr[0:16] = b"FUJIFILMCCD-RAW "
        struct.pack_into(">II", raf_hdr, 0x54, raf_off, len(jpg_bytes))
        raf_path.write_bytes(bytes(raf_hdr) + jpg_bytes + b"\x00" * 1024)

        ext_raf, ori_raf = extract_raw_embedded_jpeg_fast(raf_path)
        self.assertEqual(ext_raf, jpg_bytes)
        self.assertEqual(ori_raf, 1)

        # 2) Synthetic Sony .ARW (TIFF little-endian with IFD0 0x0201 & 0x0202)
        arw_path = raw_dir / "DSC08888.ARW"
        arw_off = 512
        tiff_hdr = bytearray(arw_off)
        tiff_hdr[0:2] = b"II"
        struct.pack_into("<HI", tiff_hdr, 2, 42, 8)
        # IFD0 at offset 8: 2 entries (0x0201 offset, 0x0202 length) + 4-byte next_ifd=0
        struct.pack_into("<H", tiff_hdr, 8, 2)
        struct.pack_into("<HHII", tiff_hdr, 10, 0x0201, 4, 1, arw_off)
        struct.pack_into("<HHII", tiff_hdr, 22, 0x0202, 4, 1, len(jpg_bytes))
        struct.pack_into("<I", tiff_hdr, 34, 0)
        arw_path.write_bytes(bytes(tiff_hdr) + jpg_bytes + b"\x00" * 2048)

        ext_arw, _ = extract_raw_embedded_jpeg_fast(arw_path)
        self.assertEqual(ext_arw, jpg_bytes)

        # Verify build_raw_preview_fast works with exiftool_bin=None (zero subprocess!)
        out_jpg = raw_dir / "arw_out.jpg"
        ok, dh = build_raw_preview_fast(arw_path, out_jpg, exiftool_bin=None)
        self.assertTrue(ok)
        self.assertTrue(out_jpg.exists())
        self.assertEqual(out_jpg.read_bytes(), jpg_bytes)  # Zero-reencode pass-through!

        # 3) Test /api/preview/warm batch endpoint on real indexed photos
        conn = self.srv.get_conn()
        id_arw = int(self.srv.fs_mod._index_any_file_to_db(conn, arw_path)["id"])
        id_raf = int(self.srv.fs_mod._index_any_file_to_db(conn, raf_path)["id"])
        conn.commit()
        r_warm = self.client.get("/api/preview/warm", params={"ids": f"{id_arw},{id_raf}"})
        self.assertEqual(r_warm.status_code, 200)
        self.assertGreaterEqual(r_warm.json()["queued"] + r_warm.json()["already_cached"], 2)
        # Wait briefly for background warm pool to finish
        for _ in range(30):
            if self.srv.PREVIEW_WARMER.preview_dest_for_path(str(arw_path)).exists():
                break
            time.sleep(0.05)
        self.assertTrue(self.srv.PREVIEW_WARMER.preview_dest_for_path(str(arw_path)).exists())
        self.assertTrue(self.srv.PREVIEW_WARMER.preview_dest_for_path(str(raf_path)).exists())

        # 4) Test PreviewCacheGC bounded LRU eviction
        gc_dir = raw_dir / "gc_sim"
        gc_dir.mkdir(parents=True, exist_ok=True)
        now = time.time()
        for i in range(10):
            fp = gc_dir / f"p_{i:02d}.jpg"
            fp.write_bytes(b"X" * 4096)
            os.utime(fp, (now - (10 - i) * 60, now - (10 - i) * 60))
        gc = PreviewCacheGC(gc_dir, max_mb=128, max_files=6)
        gc.max_files = 6  # trigger >90% (5 files) -> evict down to 75% (4 files)
        st = gc.run_gc_now()
        self.assertEqual(st["evicted_files"], 6)
        self.assertEqual(st["current_files"], 4)
        # Oldest p_00..p_05 evicted, newest hot p_06..p_09 preserved!
        self.assertFalse((gc_dir / "p_00.jpg").exists())
        self.assertTrue((gc_dir / "p_09.jpg").exists())


if __name__ == "__main__":
    unittest.main()
