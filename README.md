# Hikawa MediaHub

> A high-performance, non-destructive multi-dimensional NAS media & file management PWA with automatic SMB discovery, 120Hz mobile gallery animations, side-by-side 1:1 compare view, 0–5★ rating & culling workflow, and P2P remote access.

[English](#features) | [中文说明](#核心特性)

---

## Features

- **Automatic SMB Discovery & Mounting**:
  - Auto-detects existing mapped Windows SMB network drives (`net use`).
  - Scans your local `/24` LAN subnet for SMB NAS devices (TCP 445) and enumerates shares.
  - Built-in Web UI (`🔌`) to connect any `\\IP\Share` or `smb://IP/Share` with username, password, and drive letter — zero hardcoded local paths.
- **10,000x Indexing & Query Engine**:
  - Supports 270,000+ photos, RAWs (`.ARW/.RAF/.NEF/.CR3/.DNG/.RW2`), videos, audio, PDFs, Office docs, archives, and project files.
  - Local NVMe SQLite with composite covering indexes, `512MB mmap`, pre-warmed RAM caches, and `GZipMiddleware` for `< 25ms` tag tree and folder queries.
- **Non-Destructive XMP Sidecars**:
  - Never modifies original media files on your NAS; stores tags, ratings, and calibrated timestamps in standard `<filename>.<ext>.xmp` sidecars (compatible with digiKam & Lightroom).
- **Parallel Tag View & Folder View**:
  - Switch seamlessly between **Tag View** (multi-dimensional cross-folder aggregation) and **Folder View** (physical directory tree with cover thumbnails, breadcrumbs, and mobile back-gesture navigation).
- **120Hz Native-Grade Fullscreen Lightbox**:
  - Uniform-scale + `clip-path` Hero open/close transitions (zero aspect distortion), pull-down-to-dismiss, nonlinear Swiper-style stacked card swipe with smooth rounded corners, `0ms` thumbnail-first + `360ms` dwell progressive HD loading with 120-entry LRU cache, `5×` pinch zoom, `R` 1:1 original mode, slideshow mode, and lazy-loaded video with swipe-to-seek timeline scrubbing.
- **Photography Culling, Compare & Export Workflow**:
  - **Compare View**: Mobile Top/Bottom & Desktop Left/Right synchronized zoom/pan (`8×`), `R` 1:1 original mode, and per-pane `0–5★` rating.
  - **Unified 0–5★ Rating**: Automatically synced to `Rating/N星` tags and XMP sidecars.
  - **NAS Organize & Cross-Device ZIP Export**: Organize selected/rated files into `<date_dir>/选片/(JPG|RAW|VIDEO)` (moving `.xmp` sidecars together), or package and download a ZIP archive (original or 1600px mobile-friendly HD) to phones and laptops.
- **Studio UI & Standalone PWA**:
  - 4 curated color palettes (Obsidian Studio, Nordic Slate, Warm Gallery, Emerald Darkroom) × Auto / Dark / Light with circular View Transitions reveal, Google Material Origami SVG icons, and MiSans typography.

---

## 核心特性

- **SMB 自动识别、局域网扫描与直连挂载**：内置网页端「🔌 SMB 存储配置」面板，支持自动检测已映射网络盘、扫描局域网 445 端口 NAS 与共享目录，或直接输入 SMB 地址、账号、密码一键挂载并启动增量索引，彻底去除本机硬编码路径。
- **万倍级高速索引与检索**：27 万+ 全类型文件毫秒级响应，本地 NVMe 缓存缩略图与 SQLite 索引，原片留在 NAS 零破坏，全部标签/评分写入标准 `.xmp` 伴随文件。
- **标签视图 ↔ 文件夹视图平行切换**：支持跨目录多维组合标签筛选，也支持按真实物理目录逐层浏览（含封面卡片与面包屑）。
- **120Hz 旗舰相册级全屏看图**：等比 Hero 展开/收回、下拉关闭、堆叠卡片平滑圆角切换、0ms 缩略图秒开 + 停留渐进高清 + LRU 防二次重载、双指缩放、`R` 原图模式、幻灯片播放、视频懒加载与滑动拖进度条。
- **专业选片闭环**：双图同步缩放对比（手机上下 / 电脑左右）、全场景 0–5★ 评分同步标签、NAS 一键建 `选片/JPG|RAW|VIDEO` 归档、跨设备多选/按标签打包 ZIP 下载。

---

## Quick Start

### 1. Prerequisites
- Python **3.12+**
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

### 3. First-Time SMB & Library Setup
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
│   ├── media_tag_engine.py      # Multi-threaded non-destructive XMP tagger & thumbnailer
│   └── mediahub_server.py       # FastAPI server & 120Hz responsive PWA frontend
├── scripts/
│   ├── start_hikawa_mediahub.bat
│   └── run_indexer.bat
├── tools/
│   ├── compress_for_send.ps1    # RTX NVENC fast H.264 transcoding helper
│   └── compress_for_send.bat
├── config/
│   └── easytier_config.example.toml
├── config.example.json
├── requirements.txt
└── LICENSE
```

## License

MIT License — see [LICENSE](LICENSE) for details.
