# Hikawa MediaHub

> A next-generation, AI-ready, non-destructive multi-dimensional NAS & local photo/media hub featuring **Smart Photo Stacking 2.0**, **PC Mouse-Wheel & Side-Button Culling**, **Color Labels / Custom Groups / Resume-Culling Checkpoints**, **Zero-Perception Smart Scraping**, **MCP AI Agent Interface**, **Wireless Camera FTP Tether**, **Native Android App with Built-in EasyTier P2P**, and **400x-class SQLite FTS5 & GZip query performance**.

[English](#whats-new-in-v120) | [中文说明](#v120-核心亮点中文) | [Changelog](CHANGELOG.md)

---

## What's New in v1.2.0

- **Zero-Lag Preview Engine, Deep Prefetch Queue & Dual-Layer LRU GC (`preview_engine.py`, `v1.2.1`)**:
  - **Pure-Python Binary RAW Extractor**: Extracts embedded full-res JPEGs directly from Fuji `.RAF` (`0x54`) and TIFF-based `.ARW/.NEF/.CR2/.DNG/.ORF/.RW2` IFD0/SubIFDs in a single header read + seek with zero-reencode pass-through (**17.6× mean / 34× peak speedup** on 40–50MB Sony `.ARW` over SMB: `7,244ms` → `411ms`).
  - **Deep Prefetch & Server 4-Worker Pre-Warm Pool**: Hover (`55ms`) / `pointerdown` (`0ms`) speculative prefetch, direction-aware lookahead (`+5/-2` gallery + active burst frames) with `AbortController` stale-cancel, off-main-thread `img.decode()`, and `GET /api/preview/warm` 4-worker parallel NVMe caching.
  - **Bounded Dual-Layer GC**: Client GPU/RAM ring-buffer LRU (`28 frames / 96 MB` PC, `14 frames / 48 MB` mobile) with explicit `URL.revokeObjectURL()` + close/background trim, plus Server Disk `PreviewCacheGC` (`3 GB / 12,000 files` LRU cap).
- **Smart Photo Stacking 2.0 ("Filter-Penetrating Stacking")**:
  - **Two-tier clean semantics**: Atomic same-directory `RAW+JPG` pair binding (`stack_hidden`) + temporal burst & user manual stacks (`burst_group_id`, `stack_max_rating`, `stack_rated_count`, `stack_manual`, `cover_pinned`).
  - **3-State Stack Mode**: Cycle **Smart Stack (default)** → **Strict Cover** → **Expand All**. In Smart mode, bursts collapse cleanly during normal browsing (showing `连拍 ×N · K张★` badges and sorting by `stack_max_rating`), and **automatically penetrate** whenever you filter by stars, color labels, custom groups, tags, or search so hidden high-rated frames surface immediately with `来自连拍 pos/N` badges.
  - **Auto-Cover Promotion & Manual Pin**: Rating a non-cover burst member higher than the current cover auto-promotes it to cover (unless pinned via `cover_pinned = 1`). Manual `Merge Stack` / `Unstack` edits survive rescans.
  - **Zero-Modal-Jump UX**: Grid **Inline Accordion Expansion** (`.burst-inline-tray`) with `8× Compare`, `Keep Rated / Recycle Rejects (with Undo)`, `Pin Cover`, and `Unstack` — plus a translucent **Lightbox Bottom Burst Filmstrip** and in-Lightbox `JPG | RAW` rendition switch.
- **PC Mouse-Wheel 3-Mode Culling & Side-Button Switching**:
  - Scroll wheel inside Lightbox defaults to **scrubbing frames inside the current burst stack** (`stack` mode, with smart fallback on single photos).
  - Press **Mouse Side Button 4 / 5** (or `M` key / topbar pill) to switch primary wheel mode between **Stack Frame Scrub** ↔ **Switch Photo/Stack** ↔ **Smooth Zoom (1×–6×)** with dual-layer anti-browser-back guard, PC left-click drag pan, double-click zoom, and `Ctrl+Wheel` universal zoom.
- **Color Labels, Custom Groups & Cull Progress Checkpoints ("Resume Culling")**:
  - **5 Lightroom/digiKam-compatible Color Labels** (`Red`, `Yellow`, `Green`, `Blue`, `Purple` via hotkeys `6/7/8/9/P` and `xmp:Label` + `Color/*` tags) & **Custom Cull Groups** (`G` hotkey, `Group/*` tags) supporting both **single photo** and **whole-stack (`apply_to_stack`)** coloring.
  - **Cross-Device Resume-Culling Checkpoints**: Pin your exact culling progress (`B` hotkey or `📍 标记进度`, plus silent auto-trail that never overwrites manual pins). Reopening any folder or library displays a floating **`📍 上次选到: ... · ⚡ 定位 / 继续看图`** banner that auto-paginates, scrolls straight to the exact card, and pulses it into focus.
- **Zero-Perception Smart Scraping Engine (`smart_scraper.py`)**:
  - **Local fixed disks**: Pure `ctypes` Win32 `ReadDirectoryChangesW` kernel watcher (0% idle CPU).
  - **NAS SMB shares**: 3-tier temperature-stratified `st_mtime` radar (`L0` `<0.5ms` viewport check on browse, `L1` 20s hot dirs while active, `L2` 15m warm dirs, `L3` **10-min Idle NAS Sleep Guard** with 0 SMB touches + **1× daily quiet patrol at 03:30** configurable).
  - **Settle Gate & Move/Rename Survival**: Ignores `.tmp/.part/~$` partial writes, suppresses `.xmp`/CRUD self-write echoes, and matches externally moved/renamed NAS files via `size_bytes + 64KB BLAKE2b quick_hash` to preserve thumbnails, ratings, and tags without rebuilding.
- **Native Android App (`v1.2.6`) with Built-in VPN-less EasyTier P2P (`android/`)**:
  - Kotlin + WebView app embedding `easytier-core` (`--no-tun`, dual-stack IPv4+IPv6 hole-punch, 1-click config paste, 1–2s cold-start connection, live diagnostics).
- **Custom Multi-Library CRUD, Local Disk Volumes, SD Card Full Ingest & Wireless Camera FTP Tether**:
  - Create/edit/reorder/delete unlimited custom libraries with sliding pill transitions; mount persistent local volumes & zero-upload browser-local directories for 8× compare against NAS originals; Sony/Fuji SD card deduped ingest (`DCIM` + `PRIVATE\M4ROOT` video, never deletes card); live wireless FTP tether receiver with unbuffered SSE preview deck.
- **Single-Writer MCP Server (`mcp_server.py`) & Device-Token Security (`auth_manager.py`)**:
  - `write_only` QR-code device pairing (HttpOnly cookie / Bearer token), disabled-by-default opt-in MCP interface with privacy shield (private contact sheets unconditionally blocked 403), `Plan → Commit → Undo` transactional safety, and 409 fingerprint drift guard.

---

## v1.2.0 核心亮点（中文）

- **零延迟极速预览引擎 + 双向深预载 + 显存/磁盘双层 LRU 垃圾回收（`v1.2.1`）**：
  - **纯 Python 二进制 RAW 直取**：跳过 ExifTool 子进程，直读索尼 `.ARW` / 富士 `.RAF` / 尼康 `.NEF` / `.CR2` / `.DNG` 文件头偏移直出内嵌高清图（40–50MB `.ARW` 冷首图实测从均值 `7.2s` 降至 **`0.41s`**，均值 **17.6×** / 峰值 **34×** 加速，符合规格零重编码直通）。
  - **方向感知深预载 + 悬停抢跑 + 4 核预热池**：消除 360ms 死等，悬停/按下抢跑 + 堆内邻帧与翻页方向前瞻预载 + `img.decode()` 离屏解码 + `AbortController` 瞬时取消过期请求 + 后端 `/api/preview/warm` 4 核并行落盘。
  - **双层有界 GC**：前端显存环缓冲硬顶（PC 28 张/96MB，手机 14 张/48MB，`URL.revokeObjectURL` 主动回收，关灯箱/切后台自动瘦身）+ 后端磁盘缓存 LRU 回收（默认 3GB/12,000 文件，超 90% 自动回落至 75%）。
- **智能照片堆叠 2.0（穿透式叠堆）**：
  - 工具栏三态切换：**智能叠堆（默认）→ 仅封面 → 全部展开**。平时折叠连拍与 RAW+JPG，封面直接显示 `连拍 ×N · K张★`；筛选星级/颜色/分组/标签/搜索时自动穿透连拍，将藏在堆内的高星帧直接展平并带 `来自连拍 pos/N` 徽章；逻辑照片计数彻底消除 RAW+JPG 重复计数。
  - 给堆内高星帧打分自动晋升封面（手动固定封面受保护）；支持手工合并叠堆与拆散锁定；网格**行内手风琴平滑展开** + **灯箱底部连拍胶片条** + 灯箱内一键切换 `JPG | RAW`。
- **PC 端滚轮堆内翻页 + 鼠标侧键三态切模**：
  - 灯箱默认滚轮在当前连拍堆内 0ms 丝滑翻帧；按下**鼠标前后侧键**（或 `M` 键 / 顶栏胶囊）一键切换滚轮主功能：**堆内翻帧 ↔ 切换照片堆 ↔ 无级放大缩小（1×~6× + 左键拖拽平移）**，自带双层防浏览器后退护盾。
- **照片/叠堆染色分组 + 选片进度锚点（绝不忘记上次选到哪）**：
  - 5 色标（红/黄/绿/蓝/紫，支持 Lightroom 同款 `6/7/8/9/P` 快捷键与标准 `xmp:Label` 写入）+ 自定义选片分组（`G` 键），支持单张与**整组照片堆一键染色/分组**，且筛选自动穿透连拍。
  - 支持 `B` 键 / 右键 / 灯箱底栏手动插旗「**📍 标记进度到这里**」（外加自动浏览轨迹记忆，绝不覆盖手动锚点）；下次打开目录顶部浮出「**📍 上次选到 · ⚡ 定位 / 继续看图**」，跨 PC 与手机自动翻页并高亮滚到原位。
- **四级漏斗无感智能刮削引擎（默认每日 03:30 巡检）**：
  - 本机盘采用 Win32 `ReadDirectoryChangesW` 零轮询监听；NAS SMB 盘采用视口即达 + 活跃轻扫 + **10 分钟无操作零唤醒休眠保护** + 每日一次静默巡检；支持文件写完稳定门控、`quick_hash` 跨目录移动/改名无损继承缩略图与评分标签，并通过 SSE 推送非打断刷新提示。
- **原生安卓 App（内置免 VPN EasyTier P2P）、MCP AI 整理接口、多库自定义、读卡器导卡与相机无线 FTP 联机**：
  - 覆盖从现场索尼 A7C II / 富士 X100F 拍摄传图、回家读卡器去重入库、AI/手动高速选片、NAS 归档到 5G 外网秒连看图的全链路工作台。

---

## Quick Start

### 1. Prerequisites
- Python **3.12+** (with SQLite FTS5 enabled)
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

### 3. Run Automated Verification Suites
Run each suite in its own Python process (each configures an isolated temp `HIKAWA_DATA_DIR`):
```bash
python -m unittest discover -s tests -p "test_smart_stack_and_scraper.py" -v
python -m unittest discover -s tests -p "test_v12_foundation.py" -v
python tests/test_v11_crud_and_perf.py
```

### 4. First-Time Setup
1. Open `http://127.0.0.1:8765` in your browser.
2. Configure your SMB NAS or local folders via **SMB & Storage (`🔌`)** or **Toolbox → Multi-Library Management**.
3. Pair mobile browsers / the native Android App via **Toolbox → Pairing & Auth (`🔐`)** QR code.

---

## Project Structure

```text
hikawa-mediahub/
├── src/
│   ├── config_manager.py        # Portable JSON, multi-library & Smart Scraper configuration
│   ├── smb_manager.py           # SMB drive detection, LAN 445 scanner & net use mounter
│   ├── perf_engine.py           # Persistent SQLite pool, FTS5 trigram, FolderTreeIndex, GZip/ETag LRU
│   ├── fs_manager.py            # Security-hardened Folder View CRUD, Safe Trash & 1-click Undo
│   ├── media_tag_engine.py      # Multi-threaded os.scandir() XMP tagger (xmp:Rating + xmp:Label) & thumbnailer
│   ├── stack_manager.py         # Smart Stacking 2.0 (RAW+JPG pairs, burst roll-ups, auto-promote, manual stacks, checkpoints)
│   ├── smart_scraper.py         # Zero-Perception Smart Scraper (Win32 watcher, SMB mtime radar, NAS sleep guard, move survival)
│   ├── volume_manager.py        # Multi-volume longest-prefix space triggers & deduped SD card ingest
│   ├── auth_manager.py          # Device-token auth, QR pairing codes & localhost trust guard
│   ├── agent_ops.py             # Transactional AI Plan -> Commit -> Undo & contact sheet renderer
│   ├── mcp_server.py            # Optional stdio MCP server bridging AI agents to MediaHub API
│   ├── tether_ingest.py         # Wireless camera FTP server + NVMe staging + SSE live stream
│   ├── image_pipeline.py        # Fast preview JPEG renderer (pyvips / Pillow draft) + 64-bit dHash
│   ├── preview_engine.py        # Binary RAW preview extractor (ARW/RAF/NEF/CR2/DNG), 4-worker warm pool & disk LRU GC
│   ├── mediahub_server.py       # FastAPI server hosting all REST & SSE APIs
│   └── web/index.html           # 120Hz responsive workstation frontend (Hina × Pastel*Palettes + 4 studio themes)
├── android/                     # Native Kotlin Android App embedding EasyTier P2P (v1.2.6)
├── tests/
│   ├── test_smart_stack_and_scraper.py  # Smart Stacking 2.0, Coloring, Checkpoints & Smart Scraper suite
│   ├── test_v12_foundation.py           # Auth, Multi-Volume, SD Ingest, MCP, Tether FTP & Multi-Library suite
│   └── test_v11_crud_and_perf.py        # Folder CRUD security tests & 100k-asset benchmark
├── scripts/
│   ├── start_hikawa_mediahub.bat
│   ├── run_indexer.bat
│   └── run_mcp_server.bat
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
