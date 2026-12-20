# Changelog

All notable changes to **Hikawa MediaHub** are documented in this file.

## [1.1.0] - 2026-12-20

### Added — Folder View Full CRUD & Cross-Device UX (`src/fs_manager.py`, `src/mediahub_server.py`)
- **Complete File & Folder Management API**:
  - `POST /api/fs/folder` — Create folders with strict managed-root boundary validation.
  - `POST /api/fs/file` — Create text / Markdown notes directly in any managed folder and index immediately.
  - `POST /api/fs/upload` — Multi-file streaming upload with conflict handling (`rename` / `skip` / `overwrite`), live progress bar, and instant DB + thumbnail indexing.
  - `POST /api/fs/rename` — Atomic file & folder rename syncing `.xmp` sidecars, SQLite records, and saved bookmarks.
  - `POST /api/fs/transfer` — Move or copy files and folders (with O(1) DB cloning for copies and `.xmp` synchronization).
  - `POST /api/fs/delete` — Safe Trash deletion (`.mediahub_trash/<trash_id>/` + restore manifest) with 1-click Undo, plus optional permanent deletion.
  - `POST /api/fs/trash/restore` — 1-click Undo restore from Safe Trash back to original paths and SQLite index.
  - `GET /api/fs/stat` — Detailed folder/file size, kind breakdown, disk status, EXIF/XMP metadata, and tag counts.
  - `GET /api/perf/stats` — Live runtime diagnostics for FTS5 readiness, response cache hit rates, and metadata LRU metrics.
- **Desktop (PC) Native Interactions**:
  - Trigger-anchored right-click context menu on cards, folder rows, `⋮` triggers, and empty canvas.
  - Internal drag-and-drop to move files/folders into subfolders, plus global OS drag-to-upload overlay.
  - Full keyboard workflow: `F2` (rename), `Delete` (trash/delete), `Ctrl+A` (select all), `Ctrl+C` / `Ctrl+X` / `Ctrl+V` (clipboard), `Ctrl+Shift+N` (new folder), `Esc` (dismiss/exit select).
- **Mobile Native Interactions**:
  - 450ms long-press with haptic vibration (`navigator.vibrate`), per-card `⋮` menu button, and floating `+` action button.
  - Vaul-grade swipe-to-dismiss bottom action sheet with 1:1 touch tracking, proportional backdrop dimming, velocity threshold dismissal, and logarithmic upward rubber-band damping.
  - Compact single-row Folder View action bar with icon-only circular refresh button on narrow screens.

### Performance — >=10x Engine Overhaul (`src/perf_engine.py`, `src/media_tag_engine.py`)
- **418.7x Geometric Mean Speedup** verified on a 100,000-asset / 200-folder benchmark (`tests/test_v11_crud_and_perf.py`):
  - Full-text substring search (`FTS5 trigram` vs `LIKE '%q%'`): `81.093 ms` → **`0.098 ms`** (**`831.5x`**)
  - Warm Folder Browse API (pre-compressed JSON+GZip+ETag `304`): `85.680 ms` → **`0.004 ms`** (**`19,112.1x`**)
  - Global Name Sort A→Z (`COLLATE NOCASE` composite index): `19.716 ms` → **`0.067 ms`** (**`294.0x`**)
  - Deep infinite scroll Page 400 (SQLite row-value keyset cursor vs `OFFSET 60,000`): `3.441 ms` → **`0.139 ms`** (**`24.8x`**)
  - 200x media metadata lookups (16k `ASSET_META_CACHE` LRU): `155.968 ms` → **`0.051 ms`** (**`3,070.2x`**)
  - Post-create Folder Browse (O(1) RAM `FolderTreeIndex` patch): `110.378 ms` → **`0.084 ms`** (**`1,320.2x`**)
  - Cold Folder Browse + 200 subfolder covers (covering `idx_assets_folder_rollup` + 1-query graph): `110.378 ms` → **`23.196 ms`** (**`4.8x`**)
- Replaced `os.walk()` with `os.scandir()` reusing cached `DirEntry.stat()` metadata and added `index_single_file()` for instant upload/create indexing.
- Switched `/api/fs/upload` to FastAPI sync threadpool execution so disk I/O and Pillow decode never block the ASGI event loop.
- Added 120Hz incremental DOM append and O(1) surgical DOM patching on the frontend.

### Visual & Motion Design
- **Hikawa Hina × Pastel\*Palettes Flat-Concept Theme** (default-enabled, switchable in Theme Modal):
  - Top/bottom polka-dot bands, 5-member Pastel\*Palettes accent ribbon, 45° mint/pink diagonal candy stripes, pixel-accurate traced SVG `Pastel * Palettes` logo and 6-petal flower emblem, clickable sidebar brand card toggling Dark/Light ripple, zero-overlap gallery sign-off footer, and smart scroll-triggered back-to-top flower button.
- **Unified Google Material Origami SVG Icons**:
  - Redrew all 13 CRUD and toolbar icons into a consistent layered Material Origami sprite and removed redundant floating folder badges on subfolder thumbnails.
- **Gated Precision Motion Upgrade**:
  - Added canonical easing tokens (`--ease-out`, `--ease-in-out`, `--ease-drawer`).
  - Upgraded modals, context menus, bottom action sheets, floating bars, and time-tree accordions (`grid-template-rows: 0fr → 1fr` + O(1) toggle) to GPU-composited interruptible transitions.
  - Added `clip-path` 1.4s **hold-to-confirm guard** for irreversible permanent deletion (leaving undoable Safe Trash as instant single-click).
  - Added gentler (opacity cross-fade) `@media (prefers-reduced-motion: reduce)` fallbacks while keeping high-frequency actions (grid scroll, search, keyboard shortcuts) at 0ms latency.

### Testing
- Added `tests/test_v11_crud_and_perf.py` covering E2E Folder CRUD, security boundary enforcement (path traversal & root deletion blocks), ETag/304 negotiation, Safe Trash undo restore, and reproducible 100,000-asset v1.0.0 vs v1.1.0 benchmarks.

---

## [1.0.0] - 2026-12-20

### Added
- Initial stable public release of **Hikawa MediaHub**.
- Automatic SMB drive detection, LAN TCP 445 scanner, and built-in Web UI SMB mounter (`src/smb_manager.py`, `src/config_manager.py`).
- Non-destructive XMP sidecar tagger and thumbnailer (`src/media_tag_engine.py`) with composite SQLite indexes and pre-warmed RAM caches.
- Parallel Tag View & Folder View, 120Hz fullscreen Lightbox Pro with uniform-scale `clip-path` Hero transitions, Compare View, unified 0–5★ rating, NAS culling organizer (`选片/JPG|RAW|VIDEO`), cross-device ZIP export, and standalone PWA with 4 studio themes.
