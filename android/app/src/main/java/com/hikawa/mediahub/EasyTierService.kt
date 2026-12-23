package com.hikawa.mediahub

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.net.URI
import java.text.SimpleDateFormat
import java.util.ArrayDeque
import java.util.Date
import java.util.Locale
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Zero-VPN EasyTier P2P Foreground Service for Hikawa MediaHub Android.
 *
 * Executes the static aarch64 `libeasytier_core.so` from `applicationInfo.nativeLibraryDir`
 * (fully compliant with Android 10+ SELinux W^X restrictions) using `--no-tun true`,
 * ephemeral UDPv4/UDPv6 listeners (`-l udp://0.0.0.0:0 -l udp://[::]:0`) for direct P2P hole-punching,
 * and `--port-forward tcp://127.0.0.1:<localPort>/<targetIp>:<targetPort>`.
 *
 * Requires ZERO Android VpnService permission and NEVER conflicts with Clash/Sing-box VPNs.
 */
class EasyTierService : Service() {

    companion object {
        const val ACTION_START = "com.hikawa.mediahub.EASYTIER_START"
        const val ACTION_STOP = "com.hikawa.mediahub.EASYTIER_STOP"
        private const val CHANNEL_ID = "hikawa_p2p_tunnel"
        private const val NOTIF_ID = 8765
        private const val MAX_LOG_LINES = 150
        private const val MAX_PINNED_BOOT_LINES = 15

        @Volatile
        var isRunning: Boolean = false
            private set

        @Volatile
        var hasDhcpIp: Boolean = false
            private set

        @Volatile
        var connectedPeerCount: Int = 0
            private set

        @Volatile
        var peerErrorCount: Int = 0
            private set

        @Volatile
        var activeConfigKey: String = ""
            private set

        @Volatile
        var activeSummary: String = "未启动"
            private set

        private val logLock = Any()
        private val pinnedBootLogs = ArrayList<String>(MAX_PINNED_BOOT_LINES)
        private val logLines = ArrayDeque<String>(MAX_LOG_LINES)

        fun buildDeviceHostname(rawModel: String?): String {
            val cleaned = (rawModel ?: "")
                .replace(Regex("[^A-Za-z0-9\\-]+"), "-")
                .trim('-')
            if (cleaned.isEmpty()) return "Android-Phone"
            return "Android-$cleaned".take(28).trimEnd('-')
        }

        private fun resetBootLogs() {
            synchronized(logLock) {
                pinnedBootLogs.clear()
                logLines.clear()
            }
        }

        fun appendLog(msg: String, pinIfBoot: Boolean = true) {
            val ts = SimpleDateFormat("HH:mm:ss", Locale.US).format(Date())
            val entry = "[$ts] $msg"
            synchronized(logLock) {
                if (pinIfBoot && pinnedBootLogs.size < MAX_PINNED_BOOT_LINES) {
                    pinnedBootLogs.add(entry)
                }
                if (logLines.size >= MAX_LOG_LINES) logLines.removeFirst()
                logLines.addLast(entry)
            }
        }

        fun getLogsText(): String = synchronized(logLock) {
            if (logLines.isEmpty()) return "暂无 P2P 隧道日志。"
            val tailSet = logLines.toHashSet()
            val missingPinned = pinnedBootLogs.filter { it !in tailSet }
            if (missingPinned.isEmpty()) {
                logLines.joinToString("\n")
            } else {
                (missingPinned + listOf("... (older lines omitted) ...") + logLines).joinToString("\n")
            }
        }

        fun start(context: Context) {
            val intent = Intent(context, EasyTierService::class.java).setAction(ACTION_START)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            val intent = Intent(context, EasyTierService::class.java).setAction(ACTION_STOP)
            context.startService(intent)
        }
    }

    @Volatile
    private var etProcess: Process? = null
    private var readerThread: Thread? = null
    private val launchPool = Executors.newSingleThreadExecutor()
    @Volatile
    private var launchGen: Int = 0

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                launchGen++
                stopEasyTierProcess()
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
                return START_NOT_STICKY
            }
            else -> {
                ensureChannel()
                val cfg = ConnectionPrefs.load(this)
                val notif = buildNotification("正在解析节点并建立 P2P 隧道...")
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
                } else {
                    startForeground(NOTIF_ID, notif)
                }
                val gen = ++launchGen
                launchPool.execute {
                    if (gen != launchGen) return@execute
                    startEasyTierProcess(cfg, gen)
                }
            }
        }
        return START_STICKY
    }

    /**
     * Ultra-fast peer URI resolution via DnsResolver (5-way parallel race incl. plain HTTP-DNS 119.29.29.29).
     */
    private fun resolvePeerUris(rawPeers: List<String>): List<String> {
        val out = LinkedHashSet<String>()
        val dnsCache = getSharedPreferences("hikawa_dns_cache", Context.MODE_PRIVATE)
        val toRefreshBg = mutableListOf<String>()
        val needResolve = mutableListOf<Triple<String, String, Int>>()

        for (raw in rawPeers) {
            try {
                val uri = URI(raw)
                val scheme = uri.scheme?.lowercase() ?: continue
                val host = uri.host ?: continue
                val port = if (uri.port > 0) uri.port else 11010
                val cleanHost = host.trim('[', ']')

                if (DnsResolver.isValidIpv4(cleanHost) || cleanHost.contains(':')) {
                    out.add(raw)
                    continue
                }
                val cachedIp = dnsCache.getString(cleanHost, "") ?: ""
                if (cachedIp.isNotBlank() && DnsResolver.isValidIpv4(cachedIp) && !DnsResolver.isFakeOrLoopbackIpv4(cachedIp)) {
                    val resolved = "$scheme://$cachedIp:$port"
                    appendLog("Cached real IP $cleanHost -> $resolved (0ms)")
                    out.add(resolved)
                    toRefreshBg.add(cleanHost)
                } else {
                    needResolve.add(Triple(scheme, cleanHost, port))
                }
            } catch (e: Exception) {
                appendLog("WARN: Bad peer URI $raw (${e.message})")
                out.add(raw)
            }
        }

        if (needResolve.isNotEmpty()) {
            val resPool = Executors.newFixedThreadPool(needResolve.size.coerceAtMost(4))
            val futures = needResolve.map { (scheme, cleanHost, port) ->
                resPool.submit<Pair<String, List<String>>> {
                    cleanHost to DnsResolver.resolveHostParallel(cleanHost) { appendLog(it) }
                } to Triple(scheme, cleanHost, port)
            }
            for ((fut, meta) in futures) {
                val (scheme, cleanHost, port) = meta
                val ips = try { fut.get(2600, TimeUnit.MILLISECONDS).second } catch (_: Exception) { emptyList() }
                if (ips.isNotEmpty()) {
                    if (!DnsResolver.isFakeOrLoopbackIpv4(ips[0])) {
                        dnsCache.edit().putString(cleanHost, ips[0]).apply()
                    }
                    for (ipStr in ips.take(2)) {
                        val resolved = "$scheme://$ipStr:$port"
                        appendLog("Resolved $cleanHost -> $resolved")
                        out.add(resolved)
                    }
                } else {
                    appendLog("WARN: All DNS failed for $cleanHost")
                    out.add("$scheme://$cleanHost:$port")
                }
            }
            resPool.shutdownNow()
        }

        if (toRefreshBg.isNotEmpty()) {
            Executors.newSingleThreadExecutor().execute {
                for (h in toRefreshBg) {
                    val ips = DnsResolver.resolveHostParallel(h)
                    if (ips.isNotEmpty() && !DnsResolver.isFakeOrLoopbackIpv4(ips[0])) {
                        dnsCache.edit().putString(h, ips[0]).apply()
                    }
                }
            }
        }
        return out.toList()
    }

    private fun startEasyTierProcess(cfg: ConnectionConfig, gen: Int) {
        val cfgKey = "${cfg.p2pTargetIp}|${cfg.p2pTargetPort}|${cfg.localForwardPort}|${cfg.networkName}|${cfg.networkSecret}|${cfg.peerUrl}"
        if (isRunning && etProcess?.isAlive == true && activeConfigKey == cfgKey) {
            appendLog("Reusing already-running EasyTier tunnel (0ms).")
            return
        }
        stopEasyTierProcess()
        if (gen != launchGen) return
        resetBootLogs()

        if (!cfg.hasP2pConfig()) {
            activeSummary = "未填写 EasyTier 网络名/节点"
            appendLog("ERROR: P2P config incomplete (need target IP, network name, and peer URL).")
            updateNotification("P2P 未配置，请点击设置")
            return
        }

        val binFile = File(applicationInfo.nativeLibraryDir, "libeasytier_core.so")
        if (!binFile.exists()) {
            activeSummary = "缺少 arm64 P2P 内核"
            appendLog("ERROR: Binary missing at ${binFile.absolutePath}")
            updateNotification("缺少 libeasytier_core.so")
            return
        }

        activeSummary = "正在解析中继节点 DNS..."
        val rawPeers = cfg.peerUrl
            .split(',', '\n', ';', ' ')
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .distinct()
        val resolvedPeers = resolvePeerUris(rawPeers)
        if (gen != launchGen) return

        val forwardArg = "tcp://127.0.0.1:${cfg.localForwardPort}/${cfg.p2pTargetIp.trim()}:${cfg.p2pTargetPort}"
        val deviceHost = buildDeviceHostname(Build.MODEL)
        val cmd = mutableListOf(
            binFile.absolutePath,
            "--no-tun", "true",
            "-l", "udp://0.0.0.0:0",
            "--hostname", deviceHost,
            "--dhcp", "true",
            "--latency-first",
            "--mtu", "1300",
            "--rpc-portal", "127.0.0.1:0",
            "--network-name", cfg.networkName.trim(),
            "--port-forward", forwardArg
        )
        for (p in resolvedPeers) {
            cmd.add("-p")
            cmd.add(p)
        }
        if (cfg.networkSecret.isNotBlank()) {
            cmd.add("--network-secret")
            cmd.add(cfg.networkSecret.trim())
        }

        try {
            appendLog("Starting EasyTier (--no-tun, udp+v6 punch, host=$deviceHost) -> $forwardArg via ${resolvedPeers.joinToString(",")}")
            val pb = ProcessBuilder(cmd)
            pb.directory(filesDir)
            pb.redirectErrorStream(true)
            val proc = pb.start()
            etProcess = proc
            isRunning = true
            connectedPeerCount = 0
            peerErrorCount = 0
            activeConfigKey = cfgKey
            activeSummary = "隧道运行中 · 127.0.0.1:${cfg.localForwardPort}"
            updateNotification("P2P 隧道运行中 · 127.0.0.1:${cfg.localForwardPort}")

            readerThread = Thread {
                try {
                    BufferedReader(InputStreamReader(proc.inputStream)).use { br ->
                        var line: String?
                        while (br.readLine().also { line = it } != null) {
                            val clean = line?.trim().orEmpty()
                            if (clean.isNotEmpty()) {
                                appendLog(clean.take(240), pinIfBoot = false)
                                when {
                                    clean.contains("new peer connection added") -> {
                                        connectedPeerCount++
                                        activeSummary = if (hasDhcpIp) {
                                            "已连 ${connectedPeerCount} 节点 · 已获虚拟 IP"
                                        } else {
                                            "已连 ${connectedPeerCount} 节点 · 分配虚拟 IP 中"
                                        }
                                    }
                                    clean.contains("dhcp ip changed") && clean.contains("new=Some(") -> {
                                        hasDhcpIp = true
                                        activeSummary = "已连 ${connectedPeerCount.coerceAtLeast(1)} 节点 · 已获虚拟 IP"
                                    }
                                    clean.contains("connect to peer error") -> {
                                        peerErrorCount++
                                        if (connectedPeerCount == 0) {
                                            activeSummary = "节点握手重试中 (${peerErrorCount}次)..."
                                        }
                                    }
                                }
                            }
                        }
                    }
                } catch (_: Exception) {
                } finally {
                    val code = try { proc.waitFor() } catch (_: Exception) { -1 }
                    if (etProcess === proc) {
                        isRunning = false
                        activeSummary = "隧道已退出 (code=$code)"
                        appendLog("EasyTier exited with code $code", pinIfBoot = false)
                        updateNotification("P2P 隧道已停止 (code=$code)")
                    }
                }
            }.apply {
                isDaemon = true
                start()
            }
        } catch (e: Exception) {
            isRunning = false
            activeSummary = "启动失败: ${e.message}"
            appendLog("EXCEPTION starting EasyTier: ${e.message}")
            updateNotification("P2P 启动失败")
        }
    }

    private fun stopEasyTierProcess() {
        val proc = etProcess
        etProcess = null
        isRunning = false
        hasDhcpIp = false
        connectedPeerCount = 0
        peerErrorCount = 0
        activeConfigKey = ""
        activeSummary = "已停止"
        if (proc != null) {
            try {
                proc.destroy()
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                    proc.destroyForcibly()
                }
                appendLog("EasyTier tunnel stopped.")
            } catch (_: Exception) {
            }
        }
        readerThread = null
    }

    override fun onDestroy() {
        stopEasyTierProcess()
        super.onDestroy()
    }

    private fun ensureChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(NotificationManager::class.java)
            val ch = NotificationChannel(
                CHANNEL_ID,
                "Hikawa P2P 隧道服务",
                NotificationManager.IMPORTANCE_LOW
            ).apply {
                description = "保持免 VPN EasyTier 隧道后台稳定连接"
            }
            nm.createNotificationChannel(ch)
        }
    }

    private fun buildNotification(text: String): Notification {
        val openIntent = PendingIntent.getActivity(
            this, 1,
            Intent(this, MainActivity::class.java).apply {
                putExtra("open_settings", false)
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP
            },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val settingsIntent = PendingIntent.getActivity(
            this, 2,
            Intent(this, MainActivity::class.java).apply {
                putExtra("open_settings", true)
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP
            },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val stopIntent = PendingIntent.getService(
            this, 3,
            Intent(this, EasyTierService::class.java).setAction(ACTION_STOP),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_stat_p2p)
            .setContentTitle("Hikawa MediaHub")
            .setContentText(text)
            .setOngoing(true)
            .setContentIntent(openIntent)
            .addAction(0, "连接设置", settingsIntent)
            .addAction(0, "断开 P2P", stopIntent)
            .build()
    }

    private fun updateNotification(text: String) {
        try {
            val nm = getSystemService(NotificationManager::class.java)
            nm.notify(NOTIF_ID, buildNotification(text))
        } catch (_: Exception) {
        }
    }
}
