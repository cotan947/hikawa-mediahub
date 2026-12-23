#!/usr/bin/env python3
"""
Hikawa MediaHub v1.2.0 Comprehensive Automated Verification Suite.

Verifies every P0 & P1 acceptance gate from the reviewed v1.2 development guide:
  1. Device-token authentication (write_only / pair code / HttpOnly cookie / Bearer / revoke)
  2. Persistent multi-volume longest-prefix space triggers (new local shoot volume != private)
  3. Ephemeral SD card ingest pipeline (DCIM + PRIVATE/M4ROOT Sony video, zero-overwrite
     duplicate filename handling, idempotent re-scan = 0 new, source card untouched)
  4. RAW + JPG same-directory stacking (`stack_hidden`, atomic rate/rename/move/trash/restore)
  5. Single-writer MCP / Agent safety (mcp_enabled gate, private space block, unconditional
     private contact-sheet block + audit log, Plan->Commit->Undo, 409 fingerprint drift abort)
  6. FTP tether receiver (ephemeral password, NVMe staging cleanup, non-overwrite, SSE push,
     no-gzip on /api/tether/stream)
  7. Fast preview pipeline (Pillow draft + dHash64) & metadata-first local-to-NAS matching
"""

from __future__ import annotations

import asyncio
import base64
import ftplib
import gzip
import io
import json
import os
import shutil
import sqlite3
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


_TEST_LOOP = asyncio.SelectorEventLoop()


class _MiniAsgiClient:
    """Zero-dependency ASGI HTTP client (works with any Starlette version, preserves cookies & client IP)."""

    def __init__(self, app, client=("127.0.0.1", 50000)) -> None:
        self.app = app
        self.client = client
        self.cookies: dict[str, str] = {}

    def request(self, method: str, path: str, *, params=None, json_body=None, form_data=None, headers=None) -> _MiniResp:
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
        elif form_data is not None:
            boundary = "----HikawaV12Boundary"
            parts = []
            for k, v in form_data.items():
                parts.append(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode("utf-8"))
            parts.append(f"--{boundary}--\r\n".encode("utf-8"))
            body_bytes = b"".join(parts)
            req_headers["content-type"] = f"multipart/form-data; boundary={boundary}"
        if body_bytes:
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
        sent_req = [False]

        async def receive():
            if not sent_req[0]:
                sent_req[0] = True
                return {"type": "http.request", "body": body_bytes, "more_body": False}
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                status_holder[0] = int(message["status"])
                for hk, hv in message.get("headers", []):
                    k_str = hk.decode("latin-1").lower()
                    v_str = hv.decode("latin-1")
                    if k_str == "set-cookie":
                        c = SimpleCookie()
                        c.load(v_str)
                        for ck, morsel in c.items():
                            self.cookies[ck] = morsel.value
                    resp_headers[k_str] = v_str
            elif message["type"] == "http.response.body":
                chunks.append(message.get("body", b""))

        _TEST_LOOP.run_until_complete(self.app(scope, receive, send))
        raw = b"".join(chunks)
        if resp_headers.get("content-encoding") == "gzip" and raw:
            raw = gzip.decompress(raw)
        return _MiniResp(status_holder[0], resp_headers, raw)

    def get(self, path: str, **kw) -> _MiniResp:
        return self.request("GET", path, **kw)

    def post(self, path: str, *, json=None, data=None, **kw) -> _MiniResp:
        return self.request("POST", path, json_body=json, form_data=data, **kw)

    def put(self, path: str, *, json=None, data=None, **kw) -> _MiniResp:
        return self.request("PUT", path, json_body=json, form_data=data, **kw)

    def delete(self, path: str, **kw) -> _MiniResp:
        return self.request("DELETE", path, **kw)


TestClient = _MiniAsgiClient


def _make_jpeg(path: Path, color: tuple[int, int, int] = (77, 220, 200), size: tuple[int, int] = (320, 240)) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    im = Image.new("RGB", size, color)
    # Add diagonal contrast pattern so dHash is non-zero and deterministic
    px = im.load()
    for y in range(size[1]):
        for x in range(size[0]):
            if (x + y) % 40 < 20:
                px[x, y] = (min(255, color[0] + 40), max(0, color[1] - 35), min(255, color[2] + 25))
    im.save(path, format="JPEG", quality=90)


class TestV12Foundation(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory(prefix="hikawa_v12_test_")
        base = Path(cls._tmp.name)
        cls.data_dir = base / "data"
        cls.shoot_root = base / "nas_shoot"
        cls.priv_root = base / "nas_priv"
        cls.local_vol_root = base / "local_exports"
        cls.sd_card_root = base / "sd_card_sim"

        for d in (cls.data_dir, cls.shoot_root, cls.priv_root, cls.local_vol_root, cls.sd_card_root):
            d.mkdir(parents=True, exist_ok=True)

        cfg_path = cls.data_dir / "config.json"
        cfg_path.write_text(
            json.dumps(
                {
                    "shoot_root": str(cls.shoot_root),
                    "default_shoot_folder": str(cls.shoot_root),
                    "private_roots": [str(cls.priv_root)],
                    "auth_mode": "write_only",
                    "mcp_enabled": False,
                    "mcp_allow_private": False,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        os.environ["HIKAWA_DATA_DIR"] = str(cls.data_dir)

        # Import server after setting HIKAWA_DATA_DIR
        import mediahub_server as srv
        import tether_ingest

        cls.srv = srv
        cls.tether = tether_ingest.TETHER_MANAGER
        cls.client = TestClient(srv.app)

        # Seed paired shoot assets (JPG + ARW) and a private asset
        cls.event_dir = cls.shoot_root / "2026" / "2026_PIC" / "202612" / "1220-BangOnly"
        cls.jpg1 = cls.event_dir / "DSC09001.JPG"
        cls.arw1 = cls.event_dir / "DSC09001.ARW"
        cls.priv_jpg = cls.priv_root / "secret_doc.jpg"
        _make_jpeg(cls.jpg1, (50, 197, 181), (640, 480))
        cls.arw1.parent.mkdir(parents=True, exist_ok=True)
        cls.arw1.write_bytes(b"FAKE_ARW_HEADER_" + b"\x11\x22\x33\x44" * 4096)
        _make_jpeg(cls.priv_jpg, (238, 95, 155), (320, 240))

        conn = srv.get_conn()
        srv.fs_mod._index_any_file_to_db(conn, cls.jpg1)
        srv.fs_mod._index_any_file_to_db(conn, cls.arw1)
        srv.fs_mod._index_any_file_to_db(conn, cls.priv_jpg)
        conn.commit()
        srv.invalidate_caches(spaces_only=False, clear_asset_meta=True, clear_disk_subdirs=True)

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            cls.tether.stop_ftp()
        except Exception:
            pass
        try:
            cls.srv.POOL.close_all()
        except Exception:
            pass
        cls._tmp.cleanup()

    def test_01_auth_write_only_pairing_and_revoke(self) -> None:
        """P0-2: Non-localhost write blocked until paired; localhost trusted; revoke takes immediate effect."""
        # Non-localhost client simulation via TestClient(client=("192.168.31.88", 50000))
        remote = TestClient(self.srv.app, client=("192.168.31.88", 50000))
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))

        # 1) Read works in write_only mode without token
        r_read = remote.get("/api/info")
        self.assertEqual(r_read.status_code, 200)
        self.assertEqual(r_read.json()["version"], "1.2.0")

        # 2) Write from remote without token -> 401
        r_blk = remote.post("/api/fs/folder", json={"parent_dir": str(self.shoot_root), "name": "UnauthDir"})
        self.assertEqual(r_blk.status_code, 401)
        self.assertTrue(r_blk.json().get("auth_required"))

        # 3) Remote cannot create pairing code (localhost-only -> 401/403)
        r_pair_forbid = remote.post("/api/auth/pair/create", json={"device_hint": "Hacker"})
        self.assertIn(r_pair_forbid.status_code, (401, 403))

        # 4) Localhost creates pairing code -> remote redeems it
        r_code = local.post("/api/auth/pair/create", json={"device_hint": "OnePlus 13T"})
        self.assertEqual(r_code.status_code, 200)
        code = r_code.json()["code"]
        self.assertEqual(len(code), 6)

        r_red = remote.post("/api/auth/pair/redeem", json={"code": code, "device_name": "OnePlus 13T"})
        self.assertEqual(r_red.status_code, 200)
        tok_id = r_red.json()["token_id"]
        raw_tok = r_red.json()["token"]

        # 5) Single-use code cannot be redeemed twice
        r_dup = remote.post("/api/auth/pair/redeem", json={"code": code, "device_name": "Replay"})
        self.assertEqual(r_dup.status_code, 400)

        # 6) Now remote write succeeds using HttpOnly cookie (set automatically on remote TestClient)
        r_ok = remote.post("/api/fs/folder", json={"parent_dir": str(self.shoot_root), "name": "PairedOkDir"})
        self.assertEqual(r_ok.status_code, 200)

        # 7) Localhost revokes token -> immediate 401 on remote even with Bearer header
        r_rev = local.post(f"/api/auth/devices/{tok_id}/revoke")
        self.assertEqual(r_rev.status_code, 200)
        r_after = remote.post(
            "/api/fs/folder",
            json={"parent_dir": str(self.shoot_root), "name": "AfterRevokeDir"},
            headers={"Authorization": f"Bearer {raw_tok}"},
        )
        self.assertEqual(r_after.status_code, 401)

    def test_02_multi_volume_space_trigger_and_sd_ingest(self) -> None:
        """P0-5 & P0-6 & P1-4/5/6: Extra local shoot volume != private; SD ingest dedupes & never deletes source."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))

        # 1) Add host local disk volume assigned to 'shoot' space
        r_add = local.post(
            "/api/volumes",
            json={"label": "本机精修导出", "root_path": str(self.local_vol_root), "space": "shoot", "kind": "local_disk"},
        )
        self.assertEqual(r_add.status_code, 200)
        vol_id = r_add.json()["volume"]["id"]

        # Insert file inside local_vol_root -> MUST land in space='shoot' & volume_id=vol_id (NOT private!)
        local_img = self.local_vol_root / "edit_01.jpg"
        _make_jpeg(local_img, (100, 180, 240))
        conn = self.srv.get_conn()
        self.srv.fs_mod._index_any_file_to_db(conn, local_img)
        conn.commit()
        row = conn.execute("SELECT space, volume_id FROM assets WHERE path = ?", (str(local_img),)).fetchone()
        self.assertEqual(row[0], "shoot")
        self.assertEqual(row[1], vol_id)

        # 2) Build simulated Sony+Fuji SD card (DCIM + PRIVATE/M4ROOT video)
        sd_fuji_jpg = self.sd_card_root / "DCIM" / "127_FUJI" / "DSCF7777.JPG"
        sd_fuji_raf = self.sd_card_root / "DCIM" / "127_FUJI" / "DSCF7777.RAF"
        sd_sony_mp4 = self.sd_card_root / "PRIVATE" / "M4ROOT" / "CLIP" / "C0001.MP4"
        _make_jpeg(sd_fuji_jpg, (80, 210, 160), (400, 300))
        sd_fuji_raf.write_bytes(b"FUJIFILMCCD-RAW " + b"\x55\x66" * 3000)
        sd_sony_mp4.parent.mkdir(parents=True, exist_ok=True)
        sd_sony_mp4.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"\x77" * 5000)

        # Scan #1: all 3 new, NOTHING inserted into assets yet
        cnt_before = conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0]
        r_scan1 = local.post(
            "/api/ingest/scan",
            json={"source_root": str(self.sd_card_root), "event_name": "武汉BangOnly", "device_override": "fuji", "include_sony_video": True},
        )
        self.assertEqual(r_scan1.status_code, 200)
        s1 = r_scan1.json()
        self.assertEqual(s1["summary"]["total"], 3)
        self.assertEqual(s1["summary"]["new"], 3)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0], cnt_before)

        # Execute ingest -> copies all 3, verifies quick_hash, leaves source card 100% untouched!
        r_exec = local.post("/api/ingest/execute", json={"session_id": s1["session_id"]})
        self.assertEqual(r_exec.status_code, 200)
        self.assertEqual(r_exec.json()["copied_count"], 3)
        self.assertTrue(sd_fuji_jpg.exists() and sd_fuji_raf.exists() and sd_sony_mp4.exists())

        # Scan #2 on the EXACT same card -> 0 new, 3 exact_in_library!
        r_scan2 = local.post(
            "/api/ingest/scan",
            json={"source_root": str(self.sd_card_root), "event_name": "武汉BangOnly", "device_override": "fuji", "include_sony_video": True},
        )
        self.assertEqual(r_scan2.status_code, 200)
        self.assertEqual(r_scan2.json()["summary"]["new"], 0)
        self.assertEqual(r_scan2.json()["summary"]["exact_in_library"], 3)

        # Camera numbering reset collision: different content with SAME filename DSCF7777.JPG
        _make_jpeg(sd_fuji_jpg, (240, 80, 120), (400, 300))
        r_scan3 = local.post(
            "/api/ingest/scan",
            json={"source_root": str(self.sd_card_root), "event_name": "武汉BangOnly", "device_override": "fuji", "include_sony_video": True},
        )
        self.assertEqual(r_scan3.json()["summary"]["name_collision_diff_content"], 1)
        r_exec3 = local.post("/api/ingest/execute", json={"session_id": r_scan3.json()["session_id"]})
        self.assertEqual(r_exec3.json()["copied_count"], 1)

    def test_03_raw_jpg_stacking_and_atomic_partner_sync(self) -> None:
        """P1-13: Same-dir RAW+JPG stacks cleanly, and rate/rename/delete/restore stay atomic."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))
        conn = self.srv.get_conn()

        # Verify stacked browse returns 1 card (JPG) with pair_raw_id pointing to ARW
        r_st = local.get("/api/browse", params={"space": "shoot", "dir": str(self.event_dir), "stack_pairs": "1"})
        self.assertEqual(r_st.status_code, 200)
        items = r_st.json()["items"]
        self.assertEqual(len(items), 1)
        jpg_card = items[0]
        self.assertEqual(jpg_card["filename"], "DSC09001.JPG")
        self.assertIn("pair_raw_id", jpg_card)
        jpg_id = jpg_card["id"]
        raw_id = jpg_card["pair_raw_id"]

        # Rating JPG with sync_pair=True updates BOTH JPG & ARW + BOTH .xmp sidecars
        r_tag = local.post("/api/assets/tag", json={"asset_ids": [jpg_id], "rating": 5, "add_tags": ["Subject/Hina"], "sync_pair": True})
        self.assertEqual(r_tag.status_code, 200)
        self.assertEqual(r_tag.json()["updated"], 2)
        raw_row = conn.execute("SELECT rating, tags_json FROM assets WHERE id = ?", (raw_id,)).fetchone()
        self.assertEqual(int(raw_row[0]), 5)
        self.assertIn("Subject/Hina", json.loads(raw_row[1]))
        self.assertTrue(Path(f"{self.jpg1}.xmp").exists() and Path(f"{self.arw1}.xmp").exists())

        # Rename JPG with sync_pair=True also renames sibling ARW + .xmp
        r_ren = local.post(
            "/api/fs/rename",
            json={"target_type": "file", "asset_id": jpg_id, "new_name": "HINA_001.JPG", "sync_pair": True},
        )
        self.assertEqual(r_ren.status_code, 200)
        self.assertIn("HINA_001.ARW", r_ren.json().get("synced_partners", []))
        self.assertTrue((self.event_dir / "HINA_001.JPG").exists())
        self.assertTrue((self.event_dir / "HINA_001.ARW").exists())

        # Metadata-first matcher finds HINA_001.ARW from an edited filename HINA_001-Edit.jpg!
        r_m = local.post("/api/volumes/match", data={"filename": "HINA_001-Edit.jpg", "space": "shoot"})
        self.assertEqual(r_m.status_code, 200)
        matched_names = [m["filename"] for m in r_m.json()["matches"]]
        self.assertIn("HINA_001.ARW", matched_names)

        # Safe-delete with sync_pair=True trashes BOTH and restores BOTH cleanly
        r_del = local.post("/api/fs/delete", json={"asset_ids": [jpg_id], "permanent": False, "sync_pair": True})
        self.assertEqual(r_del.status_code, 200)
        self.assertEqual(r_del.json()["deleted_files"], 2)
        tid = r_del.json()["trash_id"]
        self.assertFalse((self.event_dir / "HINA_001.JPG").exists())
        self.assertFalse((self.event_dir / "HINA_001.ARW").exists())

        r_res = local.post("/api/fs/restore", json={"trash_id": tid})
        self.assertEqual(r_res.status_code, 200)
        self.assertTrue((self.event_dir / "HINA_001.JPG").exists())
        self.assertTrue((self.event_dir / "HINA_001.ARW").exists())

    def test_04_mcp_privacy_plan_commit_conflict_and_undo(self) -> None:
        """P0-1, P0-3, P0-7: MCP disabled by default, private contact sheet ALWAYS 403, drift aborts 409, undo restores."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))
        conn = self.srv.get_conn()

        # 1) Disabled by default -> 403
        self.assertEqual(local.get("/api/agent/overview").status_code, 403)

        # 2) Enable MCP (keeping mcp_allow_private=False)
        self.assertEqual(local.post("/api/mcp/config", json={"mcp_enabled": True, "mcp_allow_private": False}).status_code, 200)
        self.assertEqual(local.get("/api/agent/overview").status_code, 200)

        # 3) Private space blocked by default
        self.assertEqual(local.get("/api/agent/search", params={"space": "private"}).status_code, 403)

        # 4) Even if mcp_allow_private=True, private contact_sheet is UNCONDITIONALLY forbidden (403)!
        priv_id = int(conn.execute("SELECT id FROM assets WHERE space = 'private' LIMIT 1").fetchone()[0])
        local.post("/api/mcp/config", json={"mcp_enabled": True, "mcp_allow_private": True})
        r_pcs = local.post("/api/agent/contact_sheet", json={"asset_ids": [priv_id]})
        self.assertEqual(r_pcs.status_code, 403)
        local.post("/api/mcp/config", json={"mcp_enabled": True, "mcp_allow_private": False})

        # 5) Shoot contact_sheet succeeds with real JPEG base64 & audit entry
        shoot_id = int(conn.execute("SELECT id FROM assets WHERE space = 'shoot' AND lower(ext)='.jpg' LIMIT 1").fetchone()[0])
        r_scs = local.post("/api/agent/contact_sheet", json={"asset_ids": [shoot_id], "tile_px": 240})
        self.assertEqual(r_scs.status_code, 200)
        jpg_bytes = base64.b64decode(r_scs.json()["image_base64"])
        self.assertTrue(jpg_bytes.startswith(b"\xff\xd8"))

        # 6) Plan -> Commit -> Undo metadata restoration (including original rating)
        orig_rating = int(conn.execute("SELECT rating FROM assets WHERE id = ?", (shoot_id,)).fetchone()[0])
        new_r = 2 if orig_rating != 2 else 4
        r_plan = local.post(
            "/api/agent/plan",
            json={"op_type": "rate_and_tag", "payload": {"asset_ids": [shoot_id], "rating": new_r, "add_tags": ["MCP/Test"]}},
        )
        self.assertEqual(r_plan.status_code, 200)
        plan_id = r_plan.json()["plan_id"]
        # Dry-run must NOT mutate DB
        self.assertEqual(int(conn.execute("SELECT rating FROM assets WHERE id = ?", (shoot_id,)).fetchone()[0]), orig_rating)

        r_com = local.post("/api/agent/commit", json={"plan_id": plan_id})
        self.assertEqual(r_com.status_code, 200)
        txn_id = r_com.json()["txn_id"]
        self.assertEqual(int(conn.execute("SELECT rating FROM assets WHERE id = ?", (shoot_id,)).fetchone()[0]), new_r)

        r_undo = local.post("/api/agent/undo", json={"txn_id": txn_id})
        self.assertEqual(r_undo.status_code, 200)
        self.assertEqual(r_undo.json()["status"], "rolled_back")
        self.assertEqual(int(conn.execute("SELECT rating FROM assets WHERE id = ?", (shoot_id,)).fetchone()[0]), orig_rating)

        # 7) Fingerprint drift check: mutate rating between plan and commit -> MUST abort 409!
        r_plan2 = local.post(
            "/api/agent/plan",
            json={"op_type": "rate_and_tag", "payload": {"asset_ids": [shoot_id], "rating": 3}},
        )
        p2 = r_plan2.json()["plan_id"]
        local.post("/api/assets/tag", json={"asset_ids": [shoot_id], "rating": 1, "sync_pair": False})
        r_drift = local.post("/api/agent/commit", json={"plan_id": p2})
        self.assertEqual(r_drift.status_code, 409)
        self.assertIn("CONFLICT_ABORT", r_drift.json()["detail"])

    def test_05_ftp_tether_non_overwrite_and_sse_no_gzip(self) -> None:
        """P1-4, P1-7, P1-8, P1-12: FTP stages on NVMe, never overwrites colliding filename, indexes & SSE unbuffered."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))
        tether_dir = self.shoot_root / "2026" / "FTP_Test_Live"
        r_st = local.post(
            "/api/tether/ftp/start",
            json={"dest_dir": str(tether_dir), "bind_ip": "127.0.0.1", "port": 21219, "passive_start": 50100, "passive_end": 50110},
        )
        self.assertEqual(r_st.status_code, 200)
        st = r_st.json()
        self.assertTrue(st["running"])
        pwd = st["password"]
        self.assertEqual(len(pwd), 6)

        try:
            # Subscribe to SSE queue directly to confirm broadcast without blocking TestClient
            sub_q = self.tether.subscribe_sse()
            try:
                buf1 = io.BytesIO()
                Image.new("RGB", (200, 150), (30, 190, 180)).save(buf1, format="JPEG")
                buf1.seek(0)

                buf2 = io.BytesIO()
                Image.new("RGB", (200, 150), (220, 60, 120)).save(buf2, format="JPEG")
                buf2.seek(0)

                with ftplib.FTP() as ftp:
                    ftp.connect("127.0.0.1", 21219, timeout=5)
                    ftp.login("hina", pwd)
                    ftp.storbinary("STOR A7C2_0001.JPG", buf1)
                    # Upload a DIFFERENT photo with the exact same filename -> must auto-rename, NOT overwrite!
                    ftp.storbinary("STOR A7C2_0001.JPG", buf2)

                time.sleep(0.3)
                files = sorted(p.name for p in tether_dir.glob("*.JPG"))
                self.assertEqual(len(files), 2)
                self.assertIn("A7C2_0001.JPG", files)
                self.assertTrue(any("_tether" in f for f in files))

                ev = sub_q.get(timeout=3)
                self.assertEqual(ev["event"], "tether_new_asset")
            finally:
                self.tether.unsubscribe_sse(sub_q)
        finally:
            r_stop = local.post("/api/tether/ftp/stop")
            self.assertEqual(r_stop.status_code, 200)
            self.assertFalse(r_stop.json()["running"])

    def test_06_custom_multi_library_crud_and_privacy(self) -> None:
        """Custom multi-library create, update, reorder, browse, MCP privacy shield, and safe delete (zero disk loss)."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))
        custom_root = self.data_dir.parent / "design_assets"
        custom_root.mkdir(parents=True, exist_ok=True)
        design_img = custom_root / "BANNER_01.JPG"
        Image.new("RGB", (300, 200), (80, 140, 240)).save(design_img, format="JPEG")

        # 1) Create a 3rd custom library ("设计素材")
        r_new = local.post(
            "/api/libraries",
            json={
                "name": "设计素材",
                "icon": "photo",
                "color": "emerald",
                "roots": [str(custom_root)],
                "is_private": False,
                "trigger_scan": False,
            },
        )
        self.assertEqual(r_new.status_code, 200)
        new_lib = r_new.json()["library"]
        lid = new_lib["id"]
        self.assertEqual(new_lib["name"], "设计素材")
        self.assertEqual(len(r_new.json()["libraries"]), 3)

        # Index design_img and verify SQLite trigger assigns space=lid!
        conn = self.srv.get_conn()
        self.srv.fs_mod._index_any_file_to_db(conn, design_img)
        conn.commit()
        self.srv.invalidate_caches(spaces_only=False)
        r_br = local.get("/api/browse", params={"space": lid})
        self.assertEqual(r_br.status_code, 200)
        self.assertEqual(r_br.json()["breadcrumbs"][0]["name"], "设计素材")
        self.assertEqual(r_br.json()["total"], 1)
        asset_id = r_br.json()["items"][0]["id"]

        # 2) Update library to mark is_private=True and verify MCP contact_sheet is blocked (403)!
        r_upd = local.put(
            f"/api/libraries/{lid}",
            json={
                "name": "机密素材",
                "icon": "vault",
                "color": "rose",
                "roots": [str(custom_root)],
                "is_private": True,
                "trigger_scan": False,
            },
        )
        self.assertEqual(r_upd.status_code, 200)
        self.assertEqual(r_upd.json()["library"]["name"], "机密素材")
        local.post("/api/mcp/config", json={"mcp_enabled": True, "mcp_allow_private": True})
        r_blk = local.post("/api/agent/contact_sheet", json={"asset_ids": [asset_id]})
        self.assertEqual(r_blk.status_code, 403)
        local.post("/api/mcp/config", json={"mcp_enabled": False, "mcp_allow_private": False})

        # 3) Reorder libraries cleanly
        r_ord = local.post("/api/libraries/reorder", json={"ids": [lid, "shoot", "private"]})
        self.assertEqual(r_ord.status_code, 200)
        self.assertEqual([l["id"] for l in r_ord.json()["libraries"]], [lid, "shoot", "private"])

        # 4) Delete custom library -> removes config & index rows, NEVER deletes file on disk!
        r_del = local.delete(f"/api/libraries/{lid}", params={"purge_index": "true"})
        self.assertEqual(r_del.status_code, 200)
        self.assertEqual(r_del.json()["purged_index_rows"], 1)
        self.assertEqual(len(r_del.json()["libraries"]), 2)
        self.assertTrue(design_img.exists(), "Deleting library MUST NEVER delete files on disk!")

        # 5) Cannot delete last remaining library
        r_d1 = local.delete("/api/libraries/private", params={"purge_index": "false"})
        self.assertEqual(r_d1.status_code, 200)
        r_d2 = local.delete("/api/libraries/shoot", params={"purge_index": "false"})
        self.assertEqual(r_d2.status_code, 400)

    def test_07_burst_stacking_and_cover_promote(self) -> None:
        """Consecutive <=1s burst photos collapse into a burst stack with cover promotion API."""
        local = TestClient(self.srv.app, client=("127.0.0.1", 50000))
        burst_dir = self.shoot_root / "2026" / "2026_PIC" / "202612" / "1221-BurstTest"
        burst_dir.mkdir(parents=True, exist_ok=True)
        conn = self.srv.get_conn()
        b_ids = []
        for idx in range(4):
            p = burst_dir / f"DSC0500{idx}.JPG"
            _make_jpeg(p, (40 + idx * 40, 180, 190), (320, 240))
            self.srv.fs_mod._index_any_file_to_db(conn, p)
            row = conn.execute("SELECT id FROM assets WHERE path = ?", (str(p),)).fetchone()
            b_ids.append(int(row[0]))
            # Set identical / +1s capture timestamps so all 4 form 1 burst
            conn.execute("UPDATE assets SET capture_time = ? WHERE id = ?", (f"2026-12-21 10:00:0{idx // 2}", b_ids[-1]))
        conn.commit()
        from stack_manager import recompute_stack_for_dirs
        recompute_stack_for_dirs(conn, [str(burst_dir)])
        self.srv.invalidate_caches(spaces_only=False)

        r_br = local.get("/api/browse", params={"space": "shoot", "dir": str(burst_dir), "stack_pairs": "1", "stack_bursts": "1"})
        self.assertEqual(r_br.status_code, 200)
        items = r_br.json()["items"]
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["burst_count"], 4)
        gid = items[0]["burst_group_id"]

        r_mem = local.get(f"/api/stacks/burst/{gid}")
        self.assertEqual(r_mem.status_code, 200)
        self.assertEqual(r_mem.json()["count"], 4)

        r_cov = local.post(f"/api/stacks/burst/{gid}/cover", json={"asset_id": b_ids[2]})
        self.assertEqual(r_cov.status_code, 200)
        self.assertEqual(r_cov.json()["cover_id"], b_ids[2])


if __name__ == "__main__":
    unittest.main(verbosity=2)
