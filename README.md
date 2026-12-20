# Hikawa MediaHub

> A high-performance, non-destructive multi-dimensional NAS media & file management PWA with full PC & Mobile Folder View CRUD, 400x-class SQLite FTS5 & GZip query engine, automatic SMB discovery, 120Hz mobile gallery animations, side-by-side 1:1 compare view, 0–5★ rating & culling workflow, and P2P remote access.

[English](#features) | [中文说明](#核心特性) | [Changelog](CHANGELOG.md)

---

## What's New in v1.1.0

- **Full Folder View File & Folder CRUD (PC + Mobile Native UX)**:
  - Create folders, upload multi-file streams with live progress (click or OS drag-and-drop), create text/Markdown notes, rename files/folders (auto-syncing `.xmp` sidecars, SQLite index, and bookmarks), cut/copy/paste clipboard, interactive Move/Copy destination tree picker, folder/file properties modal, and **Safe Trash (`.mediahub_trash`) with 1-click Undo restore**.
  - **PC UX**: Right-click context menu anchored to the pointer/trigger, internal drag-to-move onto subfolder cards/rows, external OS drag-to-upload overlay, and full keyboard shortcuts (`F2`, `Del`, `Ctrl+A`, `Ctrl+C`, `Ctrl+X`, `Ctrl+V`, `Ctrl+Shift+N`, `Esc`).
  - **Mobile UX**: 450ms long-press with haptic feedback, card `⋮` quick trigger, Vaul-grade swipe-to-dismiss bottom action sheet with upward rubber-band damping, and floating `+` action button.
- **>=10x Performance Architecture (`418.7x` Geometric Mean Speedup on 100k Assets)**:
  - Thread-local persistent SQLite connection pool (`128MB` hot cache + `512MB mmap`), external-content **FTS5 `trigram`** full-text substring search (`831x` faster), pre-serialized JSON+GZip+ETag (`304 Not Modified`) response cache (`19,112x` faster), row-value keyset cursor pagination (`24.8x` faster at page 400), single-query O(1)-patched `FolderTreeIndex`, 16k `ASSET_META_CACHE` LRU, and `os.scandir()` directory traversal.
- **Hikawa Hina × Pastel\*Palettes Flat-Concept Theme & Unified Material Origami Icons**:
  - Default-enabled flat-concept skin (switchable alongside 4 studio palettes × Auto/Dark/Light) featuring top/bottom polka-dot bands, 5-member accent ribbon, 45° candy stripes, pixel-accurate traced SVG Pastel\*Palettes & 6-petal flower logos, smart scroll-triggered back-to-top flower pill, and 13 unified Google Material Origami CRUD SVG icons.
- **Gated Precision Motion Design (Emil Kowalski Methodology)**:
  - Canonical easing tokens (`--ease-out`, `--ease-in-out`, `--ease-drawer`), Vaul-grade gesture-driven mobile sheet, **`clip-path` 1.4s hold-to-confirm guard** for irreversible permanent deletes (while Safe Trash remains instant 1-click), trigger-anchored desktop context menus, interruptible GPU modals, smooth CSS Grid year→month accordion, and gentler `@media (prefers-reduced-motion: reduce)` fallbacks.

---

## Features

- **Automatic SMB Discovery & Mounting**:
  - Auto-detects existing mapped Windows SMB network drives (`net use`).
  - Scans your local `/24` LAN subnet for SMB NAS devices (TCP 445) and enumerates shares.
  - Built-in Web UI (`🔌`) to connect any `\\IP\Share` or `smb://IP/Share` with username, password, and drive letter — zero hardcoded local paths.
- **High-Performance Indexing & Query Engine (`perf_engine.py`)**:
  - Supports 270,000+ photos, RAWs (`.ARW/.RAF/.NEF/.CR3/.DNG/.RW2`), videos, audio, PDFs, Office docs, archives, and project files.
  - Persistent SQLite pool with covering composite indexes, FTS5 `trigram` substring search, row-value keyset pagination, single-query O(1)-patched folder graph, pre-compressed GZip/ETag response cache, and 16k metadata LRU.
- **Full Folder View CRUD & Safe Trash (`fs_manager.py`)**:
  - Create folders, stream-upload multiple files, create text/Markdown notes, rename with `.xmp` sidecar & bookmark sync, move/copy via clipboard or folder picker, inspect directory stats, and safely delete to `.mediahub_trash` with 1-click Undo (or hold-to-confirm permanent delete).
  - Strict managed-root path boundary guards prevent path traversal or root deletion.
- **Non-Destructive XMP Sidecars**:
  - Never modifies original media files on your NAS; stores tags, ratings, and calibrated timestamps in standard `<filename>.<ext>.xmp` sidecars (compatible with digiKam & Lightroom).
- **Parallel Tag View & Folder View**:
  - Switch seamlessly between **Tag View** (multi-dimensional cross-folder aggregation) and **Folder View** (physical directory tree with cover thumbnails, breadcrumbs, kind filters, recursive toggle, and mobile back-gesture navigation).
- **120Hz Native-Grade Fullscreen Lightbox**:
  - Uniform-scale + `clip-path` Hero open/close transitions (zero aspect distortion), pull-down-to-dismiss, nonlinear Swiper-style stacked card swipe with smooth rounded corners, `0ms` thumbnail-first + `360ms` dwell progressive HD loading with 120-entry LRU cache, `5×` pinch zoom, `R` 1:1 original mode, slideshow mode, and lazy-loaded video with swipe-to-seek timeline scrubbing.
- **Photography Culling, Compare & Export Workflow**:
  - **Compare View**: Mobile Top/Bottom & Desktop Left/Right synchronized zoom/pan (`8×`), `R` 1:1 original mode, and per-pane `0–5★` rating.
  - **Unified 0–5★ Rating**: Automatically synced to `Rating/N星` tags and XMP sidecars.
  - **NAS Organize & Cross-Device ZIP Export**: Organize selected/rated files into `<date_dir>/选片/(JPG|RAW|VIDEO)` (moving `.xmp` sidecars together), or package and download a ZIP archive (original or 1600px mobile-friendly HD) to phones and laptops.
- **Concept & Studio Themes + Standalone PWA**:
  - 5 curated palettes (**Hikawa Hina × Pastel\*Palettes** default + Obsidian Studio, Nordic Slate, Warm Gallery, Emerald Darkroom) × Auto / Dark / Light with circular View Transitions reveal, unified Google Material Origami SVG icons, and MiSans typography.

---

## 核心特性

- **文件夹视图全功能增改删查（PC + 手机原生级交互）**：
  - 支持新建文件夹、多文件流式上传（含实时进度与外部拖拽上传）、新建文本/Markdown 笔记、文件与文件夹重命名（自动同步 `.xmp` 伴随文件、数据库索引与收藏书签）、剪切/复制/粘贴剪贴板、树形移动/复制目录选择器、属性统计，以及 `.mediahub_trash` **安全回收站 + 一键撤销恢复**。
  - **PC 端**：触发点锚定右键菜单、文件夹内拖放移动、系统文件拖入上传、完整快捷键（`F2` / `Del` / `Ctrl+A/C/X/V` / `Ctrl+Shift+N` / `Esc`）。
  - **手机端**：450ms 长按震动触发、卡片 `⋮` 快捷入口、Vaul 级跟手下滑关闭与向上橡皮筋回弹底部抽屉、右下角悬浮 `+` 按钮、永久删除 `clip-path` 长按 1.4 秒防误触护盾。
- **v1.1 极速性能引擎（10 万资产 7 项基准几何平均加速 418.7×）**：
  - 线程本地 SQLite 持久连接池（128MB 缓存 + 512MB mmap）、SQLite **FTS5 `trigram`** 全文子串检索（`831×`）、预压缩 JSON+GZip+ETag（`304 Not Modified`）缓存（`19,112×`）、行值游标深翻页（`24.8×`）、单查询 O(1) 增量目录树索引与 `os.scandir()` 扫描器。
- **冰川日菜 × Pastel\*Palettes 扁平概念皮肤 + 精细克制动效**：
  - 默认开启（可在主题界面随时切换 5 套配色 × 跟随系统/深色/浅色），融合波点顶底栏、五人应援彩带、45° 薄荷樱粉糖果斜纹、矢量复刻 Pastel\*Palettes 与六瓣花徽标、滚动触发回顶花朵按钮，以及全套统一重绘的 Google Material 折纸 SVG 图标。
- **SMB 自动识别、非破坏性 XMP、120Hz 全屏看图与专业选片闭环**：
  - 完整保留并强化 v1.0 的 SMB 局域网扫描/挂载、标签↔文件夹双视图、等比 Hero 动画看图器、双图同步对比、0–5★ 打星、NAS 选片归档与跨设备 ZIP 打包下载。

---

## Quick Start

### 1. Prerequisites
- Python **3.12+** (with SQLite FTS5 enabled — included in official Windows Python 3.12+)
- Optional native helpers (recommended via WinGet on Windows):
  - `OliverBetz.ExifTool` (RAW embedded preview extraction)
  - `Gyan.FFmpeg` (Video keyframe thumbnails & NVENC compression)
  - `EasyTier.EasyTier` (Zero-port-forwarding P2P remote access)

### 2. Install & Run
```bash
git clone https://github.com/cotan947/hikawa-mediahub.git
cd hikawa-mediahub
pip install -r requirements.txt
python src/mediahub_server.py
```

### 3. Run Automated Verification & 100k-Asset Benchmark
```bash
python tests/test_v11_crud_and_perf.py
```

### 4. First-Time SMB & Library Setup
1. Open `http://127.0.0.1:8765` in your browser.
2. The **SMB & Storage Configuration** modal opens automatically on first run (or click the `🔌` button in the top bar anytime):
   - Pick an auto-detected mapped SMB drive, **Scan LAN SMB**, or enter `\\IP\Share` + Username + Password to mount.
   - Assign your Shoot / Private library roots and check **Start incremental background scan**.
3. On mobile, install as a standalone PWA via Chrome **Add to Home Screen → Install**.

---

## Project Structure

```text
hikawa-mediahub/
├── src/
│   ├── config_manager.py        # Portable JSON & env configuration loader
│   ├── smb_manager.py           # SMB drive detection, LAN 445 scanner & net use mounter
│   ├── perf_engine.py           # Persistent SQLite pool, FTS5 trigram, FolderTreeIndex, GZip/ETag LRU
│   ├── fs_manager.py            # Security-hardened Folder View CRUD, Safe Trash & 1-click Undo
│   ├── media_tag_engine.py      # Multi-threaded os.scandir() XMP tagger & thumbnailer
│   └── mediahub_server.py       # FastAPI server & 120Hz responsive PWA frontend
├── tests/
│   └── test_v11_crud_and_perf.py # E2E Folder CRUD security tests & 100k-asset v1.0 vs v1.1 benchmark
├── scripts/
│   ├── start_hikawa_mediahub.bat
│   └── run_indexer.bat
├── tools/
│   ├── compress_for_send.ps1    # RTX NVENC fast H.264 transcoding helper
│   └── compress_for_send.bat
├── config/
│   └── easytier_config.example.toml
├── config.example.json
├── CHANGELOG.md
├── requirements.txt
└── LICENSE
```

## License

MIT License — see [LICENSE](LICENSE) for details.
