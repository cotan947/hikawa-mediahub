# Changelog

All notable changes to **Hikawa MediaHub** are documented in this file.

## [1.2.1] - 2026-12-23

### Performance — Zero-Lag Preview Engine, Deep Prefetch Queue & Dual-Layer LRU GC (`src/preview_engine.py`, `src/image_pipeline.py`, `src/mediahub_server.py`, `src/web/index.html`)
- **Pure-Python Binary RAW Embedded Preview Extractor (`extract_raw_embedded_jpeg_fast`)**:
  - Eliminates double Perl `exiftool.exe` subprocess scans over 40–50MB SMB RAW files (`3,306–14,138 ms` → **`337–582 ms`**, **17.6× mean / 34× peak speedup** on Sony A7C II `.ARW`).
  - Parses Fuji `.RAF` header (`0x54..0x5C`) and TIFF-based RAW IFD0 + SubIFDs (`0x0201`/`0x0202`) for `.ARW/.NEF/.CR2/.DNG/.ORF/.PEF/.RW2` in a single `<=192KB` read + single seek, with zero-reencode pass-through when already `<=1920px` and upright.
  - Upgraded standard photo preview encoder to `BICUBIC` + single-pass JPEG (`optimize=False`, ~2.2× faster encode).
- **Server-Side 4-Worker Generation-Stamped Pre-Warm Pool (`PreviewWarmPool` + `GET /api/preview/warm`)**:
  - Pre-builds the next 8–10 upcoming Lightbox & burst previews in parallel onto local NVMe SSD (`3.5 ms` enqueue), automatically abandoning stale batches when the user jumps elsewhere.
- **Client-Side Zero-Delay `PreviewPool` + Hover/Pointerdown Speculative Prefetch**:
  - Removed the legacy `360ms` artificial Lightbox dwell wait (`0ms` on open/burst scrub, `40ms` on ultra-fast swipes).
  - Hovering a card (`55ms`) or pressing (`pointerdown` `0ms`) speculatively fetches & off-main-thread decodes (`img.decode()`) the HD preview before the Hero open animation finishes.
  - Direction-aware deep prefetch window (`+5/-2` gallery + adjacent burst frames on PC; `+3/-1` on mobile) with immediate `AbortController` cancellation of out-of-window requests.
- **Dual-Layer Bounded LRU Garbage Collection**:
  - **Client RAM/GPU GC**: Strictly caps decoded previews (PC: `28 frames / 96 MB`; Mobile: `14 frames / 48 MB`), explicitly calls `URL.revokeObjectURL()` + clears `img.src` on eviction, and trims down to 4–6 frames on Lightbox close or tab background.
  - **Server Disk LRU GC (`PreviewCacheGC`)**: Enforces configurable `preview_cache_max_mb` (default `3072 MB` / `12,000 files`) with 10-min throttled `mtime` LRU touches and automatic background eviction from 90% down to 75% watermark; live metrics exposed via `GET /api/perf/stats` and manual trigger via `POST /api/preview/gc`.

### Testing
- Added `test_07_binary_raw_preview_warm_pool_and_disk_lru_gc` in `tests/test_smart_stack_and_scraper.py` (**7/7 PASS**); `tests/test_v12_foundation.py` (**7/7 PASS**).

---

## [1.2.0] - 2026-12-23

### Added — Smart Photo Stacking 2.0 ("Filter-Penetrating Stacking") (`src/stack_manager.py`, `src/mediahub_server.py`, `src/web/index.html`)
- **Two-tier clean stacking semantics**: Atomic same-directory `RAW+JPG` pair binding (`stack_hidden`) + temporal burst & user manual stacks (`stack_max_rating`, `stack_rated_count`, `stack_manual`, `cover_pinned`, `stack_color_label`).
- **3-State Stack Mode (`smart` / `strict` / `flat`)**: Default `smart` mode collapses bursts cleanly during browsing (with `连拍 ×N · K张★` badges and `stack_max_rating` rating sort) while **automatically penetrating** burst stacks whenever rating, color, group, tag, or search filters are active (displaying `来自连拍 pos/N` origin pills).
- **Logical Photo Tag Counts**: `/api/tags?stack_pairs=1` counts logical photos (`stack_hidden = 0`), eliminating 2× RAW+JPG tag count inflation.
- **Auto-Cover Promotion & Manual Pinning**: Rating a hidden burst frame higher than the current cover automatically promotes it to cover while keeping `burst_group_id` immutable; explicit `POST /api/stacks/burst/{id}/cover` pins cover (`cover_pinned = 1`).
- **Manual Stack & Unstack APIs**: `POST /api/stacks/manual/create` and `POST /api/stacks/manual/unstack` lock user choices (`stack_manual = 1`) across rescans.
- **Zero-Modal-Jump UX**: Grid **Inline Accordion Expansion** (`.burst-inline-tray`) with `8× Compare`, `Keep Rated / Recycle Rejects`, `Pin Cover`, and `Unstack`; **Lightbox Bottom Burst Filmstrip** (`[`/`]` scrub) and in-Lightbox **`JPG | RAW`** toggle.

### Added — PC Mouse-Wheel 3-Mode Culling & Side-Button Switching (`src/web/index.html`)
- **Wheel Primary Mode Engine**: Defaults to `stack` (wheel scrubs frames inside the current burst stack; smartly falls back to prev/next photo on single photos).
- **Mouse Side-Button Mode Cycling**: Pressing Mouse Side Button 4 (`button === 3`) or Button 5 (`button === 4`) cycles wheel primary mode between **Stack Frame Scrub** ↔ **Switch Photo/Stack** ↔ **Smooth Zoom (1×–6×)**, backed by a dual-layer capture + `popstate` anti-browser-back guard, PC left-click drag pan when zoomed, double-click zoom toggle, `Ctrl+Wheel` universal zoom, `M` keyboard fallback, and animated `#lbWheelPill` / `#lbModeHud`.

### Added — Photo/Stack Color Labels, Custom Groups & Cull Progress Checkpoints (`src/media_tag_engine.py`, `src/stack_manager.py`, `src/mediahub_server.py`, `src/web/index.html`)
- **Lightroom/digiKam-Compatible Color Labels & Custom Groups**: 5 colors (`red`, `yellow`, `green`, `blue`, `purple`, Lightbox hotkeys `6/7/8/9/P`) + custom `cull_group` names (`G` hotkey), written to SQLite, `Color/*` & `Group/*` tags, and standard XMP `xmp:Label` sidecars; supports both single-frame and whole-stack (`apply_to_stack=true`) updates.
- **Cross-Device Cull Progress Checkpoints (`cull_checkpoints`)**: `GET/POST/DELETE /api/cull/checkpoint` and `GET /api/cull/groups` persist per-folder & per-library resume anchors. Supports manual pinning (`B` hotkey / `📍 标记进度`) protected from silent auto-trail overwrites, plus a floating **`📍 上次选到 · ⚡ 定位 / 继续看图`** resume banner with auto-pagination scroll & pulse highlight.

### Added — Zero-Perception Smart Scraping Engine (`src/smart_scraper.py`, `src/config_manager.py`)
- **Dual Monitoring**: Win32 `ReadDirectoryChangesW` kernel watcher (pure `ctypes`, 0% idle CPU) for local fixed disks + 3-tier SMB directory `st_mtime` radar (`L0` `<0.5ms` viewport check on `/api/browse`, `L1` 20s hot dirs while active, `L2` 15m warm dirs, `L3` **10-min Idle NAS Sleep Guard** with 0 SMB touches + **1× daily quiet patrol at 03:30** configurable).
- **File-Settle Gate, Echo Suppression & Move/Rename Survival**: Ignores `.tmp/.part/~$` temporary files, suppresses `.xmp`/CRUD self-write echoes, matches externally moved/renamed files via `size_bytes + 64KB BLAKE2b quick_hash` to reuse thumbnails/ratings/tags, and streams quiet SSE deltas via `GET /api/scraper/stream` (excluded from GZip).

### Added — Workstation v1.2 Ecosystem (`android/`, `src/auth_manager.py`, `src/volume_manager.py`, `src/tether_ingest.py`, `src/mcp_server.py`, `src/agent_ops.py`)
- **Native Android App (`v1.2.6`)**: Kotlin + WebView wrapper embedding VPN-less `easytier-core` (`--no-tun`, dual-stack IPv4+IPv6 hole-punch, 1-click config import, 1–2s cold-start connection, live diagnostics).
- **Custom Multi-Library CRUD & Multi-Select Overhaul**: Create/edit/reorder/delete unlimited libraries with sliding pill transitions; collapsible batch dock with PC `Shift`/`Ctrl` multi-select & mobile rubber-band slide-to-select.
- **Local Volumes, SD Card Ingest & Wireless Camera FTP Tether**: Persistent local disk mounting, zero-upload browser-local directory compare, deduped Sony/Fuji SD card ingest (`DCIM` + `M4ROOT` video), and live camera FTP receiver with SSE deck.
- **Device-Token Auth & Single-Writer MCP Bridge**: `write_only` QR pairing auth, opt-in `mcp_server.py` with unconditional private contact-sheet block (403) and transactional `Plan → Commit → Undo` safety.

### Testing
- Added `tests/test_smart_stack_and_scraper.py` (6/6 passing) and `tests/test_v12_foundation.py` (7/7 passing) alongside `tests/test_v11_crud_and_perf.py`.

---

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
