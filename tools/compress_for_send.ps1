param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$InputFiles
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

# Locate ffmpeg and ffprobe (PATH first, then WinGet package folder)
function Find-Tool([string]$Name) {
    $cmd = Get-Command $Name -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    $machineLink = "C:\Program Files\WinGet\Links\$Name.exe"
    if (Test-Path -LiteralPath $machineLink) { return $machineLink }
    $pkg = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages\Gyan.FFmpeg*", "C:\Program Files\WinGet\Packages\Gyan.FFmpeg*" -Recurse -Filter "$Name.exe" -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($pkg) { return $pkg.FullName }
    throw "未找到 $Name.exe，请先安装 FFmpeg。"
}

$ffmpeg = Find-Tool "ffmpeg"
$ffprobe = Find-Tool "ffprobe"

if (-not $InputFiles -or $InputFiles.Count -eq 0) {
    Write-Host "用法: 将一个或多个视频文件拖到本脚本上，或在 XnView MP / 右键「发送到」中使用。" -ForegroundColor Yellow
    Start-Sleep -Seconds 3
    exit 0
}

$videoExts = @('.mp4', '.mov', '.mkv', '.avi', '.mts', '.m2ts', '.m4v', '.webm', '.flv', '.wmv', '.ts', '.3gp')
$filesToProcess = @()
foreach ($item in $InputFiles) {
    if (-not (Test-Path -LiteralPath $item)) {
        Write-Host "[跳过] 文件不存在: $item" -ForegroundColor Yellow
        continue
    }
    $fi = Get-Item -LiteralPath $item
    if ($fi.PSIsContainer) {
        $filesToProcess += Get-ChildItem -LiteralPath $fi.FullName -File | Where-Object { $videoExts -contains $_.Extension.ToLower() }
    } elseif ($videoExts -contains $fi.Extension.ToLower()) {
        $filesToProcess += $fi
    } else {
        Write-Host "[跳过] 非视频文件: $($fi.Name)" -ForegroundColor DarkGray
    }
}

if ($filesToProcess.Count -eq 0) {
    Write-Host "没有检测到可压缩的视频文件。" -ForegroundColor Yellow
    Start-Sleep -Seconds 3
    exit 0
}

$total = $filesToProcess.Count
$index = 0
$openedDirs = @{}
$hasError = $false

foreach ($file in $filesToProcess) {
    $index++
    $srcPath = $file.FullName
    $srcDir = $file.DirectoryName
    $baseName = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    $sendDir = Join-Path $srcDir "send"

    if (-not (Test-Path -LiteralPath $sendDir)) {
        New-Item -ItemType Directory -Path $sendDir -Force | Out-Null
    }

    $outPath = Join-Path $sendDir "${baseName}_send.mp4"
    $srcMB = [math]::Round($file.Length / 1MB, 2)

    Write-Host ""
    Write-Host "[$index/$total] 正在压缩: $($file.Name) (${srcMB} MB)" -ForegroundColor Cyan

    # Probe duration and dimensions
    $duration = 0.0
    $width = 0
    $height = 0
    try {
        $probeOut = & $ffprobe -v error -select_streams v:0 -show_entries "stream=width,height:format=duration" -of default=noprint_wrappers=1:nokey=0 $srcPath 2>$null
        foreach ($line in $probeOut) {
            if ($line -match '^width=(\d+)') { $width = [int]$Matches[1] }
            elseif ($line -match '^height=(\d+)') { $height = [int]$Matches[1] }
            elseif ($line -match '^duration=([0-9\.]+)') { $duration = [double]$Matches[1] }
        }
    } catch {}

    # Scale filter: cap longest edge to 1920, preserve aspect ratio & even dimensions
    $scaleFilter = "scale='if(gte(iw,ih),min(1920,iw),-2)':'if(gte(iw,ih),-2,min(1920,ih))'"

    # Target size <= ~22MB for WeChat/QQ smooth direct sending (128kbps audio)
    $audioKbps = 128
    $targetMB = 22.0
    if ($duration -gt 1.0) {
        $calcVideoKbps = [math]::Floor((($targetMB * 8192.0) / $duration) - $audioKbps)
        $videoKbps = [math]::Min(6000, [math]::Max(900, $calcVideoKbps))
    } else {
        $videoKbps = 5000
    }
    $maxKbps = [math]::Floor($videoKbps * 1.35)
    $bufKbps = [math]::Floor($videoKbps * 2.0)

    $sw = [System.Diagnostics.Stopwatch]::StartNew()

    # Primary: NVIDIA RTX NVENC hardware H.264 8-bit yuv420p + AAC + faststart
    $nvencArgs = @(
        '-hide_banner', '-loglevel', 'warning', '-stats', '-y',
        '-i', $srcPath,
        '-map', '0:v:0', '-map', '0:a:0?',
        '-vf', $scaleFilter,
        '-c:v', 'h264_nvenc',
        '-preset', 'p5',
        '-rc', 'vbr',
        '-cq', '25',
        '-b:v', "${videoKbps}k",
        '-maxrate', "${maxKbps}k",
        '-bufsize', "${bufKbps}k",
        '-pix_fmt', 'yuv420p',
        '-c:a', 'aac', '-b:a', "${audioKbps}k", '-ac', '2',
        '-movflags', '+faststart',
        '-map_metadata', '0',
        $outPath
    )

    & $ffmpeg @nvencArgs
    $exitCode = $LASTEXITCODE

    # Fallback: CPU libx264 if NVENC fails on exotic input
    if ($exitCode -ne 0) {
        Write-Host "NVENC 硬编未能直接处理该素材，自动切换 CPU libx264 兼容模式..." -ForegroundColor Yellow
        $cpuArgs = @(
            '-hide_banner', '-loglevel', 'warning', '-stats', '-y',
            '-i', $srcPath,
            '-map', '0:v:0', '-map', '0:a:0?',
            '-vf', $scaleFilter,
            '-c:v', 'libx264',
            '-preset', 'fast',
            '-crf', '24',
            '-maxrate', "${maxKbps}k",
            '-bufsize', "${bufKbps}k",
            '-pix_fmt', 'yuv420p',
            '-c:a', 'aac', '-b:a', "${audioKbps}k", '-ac', '2',
            '-movflags', '+faststart',
            '-map_metadata', '0',
            $outPath
        )
        & $ffmpeg @cpuArgs
        $exitCode = $LASTEXITCODE
    }

    $sw.Stop()

    if ($exitCode -eq 0 -and (Test-Path -LiteralPath $outPath)) {
        $outMB = [math]::Round((Get-Item -LiteralPath $outPath).Length / 1MB, 2)
        $sec = [math]::Round($sw.Elapsed.TotalSeconds, 1)
        Write-Host "[完成] ${srcMB} MB -> ${outMB} MB (耗时 ${sec}s) | 输出: $outPath" -ForegroundColor Green
        $openedDirs[$sendDir] = $true
    } else {
        Write-Host "[失败] 压缩失败: $srcPath" -ForegroundColor Red
        $hasError = $true
    }
}

foreach ($dir in $openedDirs.Keys) {
    Start-Process "explorer.exe" -ArgumentList "`"$dir`""
}

Write-Host ""
if ($hasError) {
    Write-Host "部分文件处理失败，请查看上方提示。按任意键关闭..." -ForegroundColor Red
    $null = $Host.UI.RawUI.ReadKey('NoEcho,IncludeKeyDown')
} else {
    Write-Host "全部 $total 个视频已压缩完成并打开 send 文件夹！3 秒后自动关闭..." -ForegroundColor Green
    Start-Sleep -Seconds 3
}
