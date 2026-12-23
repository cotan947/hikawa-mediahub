package com.hikawa.mediahub

import android.Manifest
import android.annotation.SuppressLint
import android.app.DownloadManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.res.Configuration
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Environment
import android.os.Handler
import android.os.Looper
import android.view.View
import android.view.WindowManager
import android.webkit.CookieManager
import android.webkit.JavascriptInterface
import android.webkit.URLUtil
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.Button
import android.widget.CheckBox
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.ProgressBar
import android.widget.RadioButton
import android.widget.RadioGroup
import android.widget.TextView
import android.widget.Toast
import androidx.activity.OnBackPressedCallback
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.core.view.ViewCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsCompat
import androidx.core.view.WindowInsetsControllerCompat
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.Proxy
import java.net.URL
import java.util.concurrent.Executors

class MainActivity : AppCompatActivity() {

    companion object {
        private const val APP_VERSION = "1.2.6"
    }

    private lateinit var webView: WebView
    private lateinit var splashOverlay: LinearLayout
    private lateinit var splashStatus: TextView
    private lateinit var splashLogPreview: TextView
    private lateinit var splashProgress: ProgressBar
    private lateinit var settingsOverlay: View
    private lateinit var etLanUrl: EditText
    private lateinit var etP2pIp: EditText
    private lateinit var etP2pPort: EditText
    private lateinit var etNetName: EditText
    private lateinit var etNetSecret: EditText
    private lateinit var etPeerUrl: EditText
    private lateinit var rgMode: RadioGroup
    private lateinit var rbAuto: RadioButton
    private lateinit var rbLan: RadioButton
    private lateinit var rbP2p: RadioButton
    private lateinit var chkKeepScreen: CheckBox
    private lateinit var etQuickImport: EditText
    private lateinit var tvP2pStatus: TextView
    private lateinit var tvP2pLogs: TextView

    private val ioPool = Executors.newSingleThreadExecutor()
    private val mainHandler = Handler(Looper.getMainLooper())
    private var filePathCallback: ValueCallback<Array<Uri>>? = null
    private var activeEndpoint: String = ""
    private var activeRouteMode: String = ""
    private var lastBackPressMs: Long = 0L
    private var connectGeneration: Int = 0
    private var connectStartMs: Long = 0L
    private val bootTimings = mutableListOf<String>()
    private var diagSentForGen: Int = -1

    private val fileChooserLauncher = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { result ->
        val cb = filePathCallback ?: return@registerForActivityResult
        filePathCallback = null
        if (result.resultCode != RESULT_OK || result.data == null) {
            cb.onReceiveValue(null)
            return@registerForActivityResult
        }
        val data = result.data!!
        val uris = mutableListOf<Uri>()
        data.clipData?.let { clip ->
            for (i in 0 until clip.itemCount) {
                clip.getItemAt(i).uri?.let { uris.add(it) }
            }
        }
        if (uris.isEmpty()) {
            data.data?.let { uris.add(it) }
        }
        cb.onReceiveValue(if (uris.isEmpty()) null else uris.toTypedArray())
    }

    private val notifPermLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { /* optional on Android 13+ */ }

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        WindowCompat.setDecorFitsSystemWindows(window, false)
        val isNight = (resources.configuration.uiMode and Configuration.UI_MODE_NIGHT_MASK) == Configuration.UI_MODE_NIGHT_YES
        WindowInsetsControllerCompat(window, window.decorView).apply {
            isAppearanceLightStatusBars = !isNight
            isAppearanceLightNavigationBars = !isNight
        }
        setContentView(R.layout.activity_main)

        bindViews()
        setupInsets()
        setupWebView()
        setupBackNavigation()

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU &&
            ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            notifPermLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
        }

        val cfg = ConnectionPrefs.load(this)
        applyKeepScreenOn(cfg.keepScreenOn)

        if (intent?.getBooleanExtra("open_settings", false) == true) {
            openSettingsPanel()
        } else {
            connectSmart(cfg)
        }
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        if (intent.getBooleanExtra("open_settings", false)) {
            openSettingsPanel()
        }
    }

    private fun bindViews() {
        webView = findViewById(R.id.webView)
        splashOverlay = findViewById(R.id.splashOverlay)
        splashStatus = findViewById(R.id.splashStatus)
        splashLogPreview = findViewById(R.id.splashLogPreview)
        splashProgress = findViewById(R.id.splashProgress)
        settingsOverlay = findViewById(R.id.settingsOverlay)

        etLanUrl = findViewById(R.id.etLanUrl)
        etP2pIp = findViewById(R.id.etP2pIp)
        etP2pPort = findViewById(R.id.etP2pPort)
        etNetName = findViewById(R.id.etNetName)
        etNetSecret = findViewById(R.id.etNetSecret)
        etPeerUrl = findViewById(R.id.etPeerUrl)
        rgMode = findViewById(R.id.rgMode)
        rbAuto = findViewById(R.id.rbAuto)
        rbLan = findViewById(R.id.rbLan)
        rbP2p = findViewById(R.id.rbP2p)
        chkKeepScreen = findViewById(R.id.chkKeepScreen)
        etQuickImport = findViewById(R.id.etQuickImport)
        tvP2pStatus = findViewById(R.id.tvP2pStatus)
        tvP2pLogs = findViewById(R.id.tvP2pLogs)

        findViewById<Button>(R.id.btnSplashSettings).setOnClickListener { openSettingsPanel() }
        findViewById<Button>(R.id.btnSplashRetry).setOnClickListener {
            connectSmart(ConnectionPrefs.load(this))
        }
        findViewById<Button>(R.id.btnSplashCopyLog).setOnClickListener { copyFullDiagToClipboard() }
        findViewById<Button>(R.id.btnSaveAndConnect).setOnClickListener { saveSettingsAndConnect() }
        findViewById<Button>(R.id.btnStopP2p).setOnClickListener {
            EasyTierService.stop(this)
            mainHandler.postDelayed({ refreshSettingsStatus() }, 350)
            Toast.makeText(this, "已停止内置 P2P 隧道", Toast.LENGTH_SHORT).show()
        }
        findViewById<Button>(R.id.btnCloseSettings).setOnClickListener {
            settingsOverlay.visibility = View.GONE
        }
        findViewById<Button>(R.id.btnRefreshLogs).setOnClickListener { refreshSettingsStatus() }
        findViewById<Button>(R.id.btnCopyLogs).setOnClickListener { copyFullDiagToClipboard() }
        findViewById<Button>(R.id.btnPasteImport).setOnClickListener { pasteAndApplyQuickConfig(autoConnect = false) }
        findViewById<Button>(R.id.btnImportAndConnect).setOnClickListener {
            val raw = etQuickImport.text.toString().trim()
            if (raw.isEmpty()) {
                pasteAndApplyQuickConfig(autoConnect = true)
            } else {
                applyQuickConfigText(raw, autoConnect = true)
            }
        }
        findViewById<Button>(R.id.btnExportConfig).setOnClickListener { exportCurrentConfigToClipboard() }
    }

    private fun setupInsets() {
        val root = findViewById<View>(R.id.rootFrame)
        ViewCompat.setOnApplyWindowInsetsListener(root) { v, insets ->
            val sys = insets.getInsets(WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.ime())
            v.setPadding(sys.left, sys.top, sys.right, sys.bottom)
            insets
        }
    }

    @SuppressLint("SetJavaScriptEnabled")
    private fun setupWebView() {
        val ws = webView.settings
        ws.javaScriptEnabled = true
        ws.domStorageEnabled = true
        ws.databaseEnabled = true
        ws.allowFileAccess = true
        ws.allowContentAccess = true
        ws.mediaPlaybackRequiresUserGesture = false
        ws.mixedContentMode = WebSettings.MIXED_CONTENT_ALWAYS_ALLOW
        ws.useWideViewPort = true
        ws.loadWithOverviewMode = true
        ws.cacheMode = WebSettings.LOAD_DEFAULT
        ws.userAgentString = ws.userAgentString + " HikawaMediaHubAndroid/$APP_VERSION"

        val cm = CookieManager.getInstance()
        cm.setAcceptCookie(true)
        cm.setAcceptThirdPartyCookies(webView, true)

        webView.addJavascriptInterface(AndroidBridge(), "HikawaAndroid")

        webView.webViewClient = object : WebViewClient() {
            override fun onPageCommitVisible(view: WebView?, url: String?) {
                super.onPageCommitVisible(view, url)
                recordTiming("webview_commit_visible")
                splashOverlay.visibility = View.GONE
            }

            override fun onPageFinished(view: WebView?, url: String?) {
                super.onPageFinished(view, url)
                recordTiming("webview_page_finished")
                CookieManager.getInstance().flush()
                splashOverlay.visibility = View.GONE
                uploadDiagReportAsync(activeEndpoint, connectGeneration)
            }

            override fun onReceivedError(
                view: WebView?,
                request: WebResourceRequest?,
                error: WebResourceError?
            ) {
                if (request?.isForMainFrame == true) {
                    splashOverlay.visibility = View.VISIBLE
                    splashProgress.visibility = View.GONE
                    splashStatus.text = "连接中断：${error?.description ?: "无法访问服务"}\n请点下方「重试」或「连接设置」切换局域网 / 内置 P2P"
                }
            }
        }

        webView.webChromeClient = object : WebChromeClient() {
            override fun onShowFileChooser(
                webView: WebView?,
                callback: ValueCallback<Array<Uri>>?,
                params: FileChooserParams?
            ): Boolean {
                filePathCallback?.onReceiveValue(null)
                filePathCallback = callback
                val intent = try {
                    params?.createIntent()?.apply {
                        putExtra(Intent.EXTRA_ALLOW_MULTIPLE, true)
                    } ?: Intent(Intent.ACTION_GET_CONTENT).apply {
                        addCategory(Intent.CATEGORY_OPENABLE)
                        type = "*/*"
                        putExtra(Intent.EXTRA_ALLOW_MULTIPLE, true)
                    }
                } catch (_: Exception) {
                    Intent(Intent.ACTION_GET_CONTENT).apply {
                        addCategory(Intent.CATEGORY_OPENABLE)
                        type = "*/*"
                        putExtra(Intent.EXTRA_ALLOW_MULTIPLE, true)
                    }
                }
                fileChooserLauncher.launch(intent)
                return true
            }
        }

        webView.setDownloadListener { url, userAgent, contentDisposition, mimeType, _ ->
            try {
                val req = DownloadManager.Request(Uri.parse(url))
                val fileName = URLUtil.guessFileName(url, contentDisposition, mimeType)
                val cookies = CookieManager.getInstance().getCookie(url)
                if (!cookies.isNullOrEmpty()) req.addRequestHeader("Cookie", cookies)
                if (!userAgent.isNullOrEmpty()) req.addRequestHeader("User-Agent", userAgent)
                req.setTitle(fileName)
                req.setDescription("Hikawa MediaHub 正在下载原片...")
                req.setNotificationVisibility(DownloadManager.Request.VISIBILITY_VISIBLE_NOTIFY_COMPLETED)
                req.setDestinationInExternalPublicDir(Environment.DIRECTORY_DOWNLOADS, "HikawaMediaHub/$fileName")
                val dm = getSystemService(DOWNLOAD_SERVICE) as DownloadManager
                dm.enqueue(req)
                Toast.makeText(this, "开始下载：$fileName", Toast.LENGTH_SHORT).show()
            } catch (e: Exception) {
                Toast.makeText(this, "下载失败：${e.message}", Toast.LENGTH_SHORT).show()
            }
        }
    }

    private fun setupBackNavigation() {
        onBackPressedDispatcher.addCallback(this, object : OnBackPressedCallback(true) {
            override fun handleOnBackPressed() {
                if (settingsOverlay.visibility == View.VISIBLE) {
                    settingsOverlay.visibility = View.GONE
                    return
                }
                if (webView.canGoBack()) {
                    webView.goBack()
                    return
                }
                val now = System.currentTimeMillis()
                if (now - lastBackPressMs < 1800L) {
                    finish()
                } else {
                    lastBackPressMs = now
                    Toast.makeText(this@MainActivity, "再滑一次退出 Hikawa MediaHub", Toast.LENGTH_SHORT).show()
                }
            }
        })
    }

    private fun applyKeepScreenOn(enabled: Boolean) {
        if (enabled) window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
        else window.clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
    }

    private fun recordTiming(label: String) {
        val dt = if (connectStartMs > 0L) System.currentTimeMillis() - connectStartMs else 0L
        synchronized(bootTimings) {
            bootTimings.add("+${dt}ms: $label")
        }
    }

    private fun copyFullDiagToClipboard() {
        val full = buildDiagnosticReport()
        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        cm.setPrimaryClip(ClipData.newPlainText("Hikawa Diag", full))
        Toast.makeText(this, "已复制完整诊断日志，可直接粘贴发送", Toast.LENGTH_SHORT).show()
    }

    private fun buildDiagnosticReport(): String {
        val timingLines = synchronized(bootTimings) { bootTimings.joinToString("\n") }
        val cfg = ConnectionPrefs.load(this)
        return buildString {
            appendLine("App: HikawaMediaHub v$APP_VERSION")
            appendLine("Mode: ${cfg.mode} | OnWifi: ${isOnWifiOrEthernet()}")
            appendLine("Target: ${cfg.p2pTargetIp}:${cfg.p2pTargetPort} | Peers: ${cfg.peerUrl}")
            appendLine("Route: $activeRouteMode ($activeEndpoint)")
            appendLine("ET: running=${EasyTierService.isRunning}, hasDhcpIp=${EasyTierService.hasDhcpIp}, peers=${EasyTierService.connectedPeerCount}, errs=${EasyTierService.peerErrorCount}, summary=${EasyTierService.activeSummary}")
            appendLine("--- Startup Waterfall ---")
            appendLine(timingLines.ifEmpty { "(none)" })
            appendLine("--- EasyTier Logs ---")
            append(EasyTierService.getLogsText())
        }
    }

    private fun uploadDiagReportAsync(baseUrl: String, gen: Int) {
        if (baseUrl.isBlank() || diagSentForGen == gen) return
        diagSentForGen = gen
        val report = buildDiagnosticReport()
        ioPool.execute {
            try {
                val conn = (URL("${baseUrl.trimEnd('/')}/api/client/diag").openConnection(Proxy.NO_PROXY) as HttpURLConnection).apply {
                    connectTimeout = 3000
                    readTimeout = 3000
                    requestMethod = "POST"
                    doOutput = true
                    setRequestProperty("Content-Type", "text/plain; charset=utf-8")
                }
                conn.outputStream.use { it.write(report.toByteArray(Charsets.UTF_8)) }
                conn.responseCode
                conn.disconnect()
            } catch (_: Exception) {
            }
        }
    }

    private fun probeApiInfoWithReason(baseUrl: String, connectTimeoutMs: Int, readTimeoutMs: Int = connectTimeoutMs): Pair<Boolean, String> {
        if (baseUrl.isBlank()) return false to "empty_url"
        return try {
            val conn = (URL("${baseUrl.trimEnd('/')}/api/info").openConnection(Proxy.NO_PROXY) as HttpURLConnection).apply {
                connectTimeout = connectTimeoutMs
                readTimeout = readTimeoutMs
                requestMethod = "GET"
            }
            val code = conn.responseCode
            conn.disconnect()
            (code == 200) to "HTTP_$code"
        } catch (e: Exception) {
            false to "${e.javaClass.simpleName}:${e.message?.take(60)}"
        }
    }

    private fun probeApiInfo(baseUrl: String, connectTimeoutMs: Int, readTimeoutMs: Int = connectTimeoutMs): Boolean {
        return probeApiInfoWithReason(baseUrl, connectTimeoutMs, readTimeoutMs).first
    }

    private fun isOnWifiOrEthernet(): Boolean {
        return try {
            val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
            val caps = cm.getNetworkCapabilities(cm.activeNetwork) ?: return false
            caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) ||
                caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)
        } catch (_: Exception) {
            true
        }
    }

    private fun connectSmart(cfg: ConnectionConfig) {
        val gen = ++connectGeneration
        connectStartMs = System.currentTimeMillis()
        synchronized(bootTimings) { bootTimings.clear() }
        recordTiming("connect_start(mode=${cfg.mode},wifi=${isOnWifiOrEthernet()})")
        settingsOverlay.visibility = View.GONE
        splashOverlay.visibility = View.VISIBLE
        splashProgress.visibility = View.VISIBLE
        splashStatus.text = "正在探测连接..."

        ioPool.execute {
            val lanUrl = cfg.normalizedLanUrl()
            val localP2p = cfg.localP2pUrl()

            // 1) In "auto" mode, ONLY probe LAN when on Wi-Fi/Ethernet (skip instantly on 4G/5G -> 0ms!)
            if (cfg.mode == "lan" || (cfg.mode == "auto" && isOnWifiOrEthernet())) {
                if (lanUrl.isNotBlank()) {
                    postSplash(gen, "正在直连局域网 $lanUrl ...")
                    if (probeApiInfo(lanUrl, if (cfg.mode == "lan") 1500 else 480)) {
                        recordTiming("lan_probe_ok")
                        loadResolvedUrl(gen, lanUrl, "LAN 直连")
                        return@execute
                    }
                    recordTiming("lan_probe_miss")
                }
                if (cfg.mode == "lan") {
                    postError(gen, "局域网不可达：$lanUrl\n请确认同一 Wi-Fi 或切换为「自动/内置 P2P」模式")
                    return@execute
                }
            }

            // 2) Built-in Zero-VPN EasyTier P2P tunnel (fast path if already connected!)
            if (!cfg.hasP2pConfig()) {
                postError(gen, "局域网未连接，且尚未配置内置 EasyTier P2P 参数。\n点击下方「连接设置」填入网络名、密钥与家里电脑的虚拟 IP 即可远程直连！")
                return@execute
            }

            if (EasyTierService.isRunning && EasyTierService.hasDhcpIp && probeApiInfo(localP2p, 1200, 2200)) {
                recordTiming("p2p_reused_ok")
                loadResolvedUrl(gen, localP2p, "内置 EasyTier P2P")
                return@execute
            }

            postSplash(gen, "正在并发解析节点并拉起免 VPN P2P...")
            mainHandler.post { EasyTierService.start(this@MainActivity) }
            recordTiming("easytier_service_triggered")

            // Wait cleanly for DHCP virtual IP (usually 0.6s-1.5s) before starting HTTP probes
            val dhcpWaitEnd = System.currentTimeMillis() + 3000L
            while (!EasyTierService.hasDhcpIp && System.currentTimeMillis() < dhcpWaitEnd && gen == connectGeneration) {
                try { Thread.sleep(80) } catch (_: InterruptedException) { return@execute }
            }
            recordTiming("dhcp_wait_done(hasDhcpIp=${EasyTierService.hasDhcpIp},peers=${EasyTierService.connectedPeerCount})")

            // Crisp 4G/P2P probe loop (1500ms readTimeout + 150ms interval avoids blocking 2.5s on stale routes)
            val deadline = System.currentTimeMillis() + 20_000L
            var probes = 0
            var lastErr = ""
            while (System.currentTimeMillis() < deadline && gen == connectGeneration) {
                probes++
                val (ok, reason) = probeApiInfoWithReason(localP2p, 1000, 1500)
                if (ok) {
                    recordTiming("p2p_probe_ok(attempt=$probes,peers=${EasyTierService.connectedPeerCount})")
                    loadResolvedUrl(gen, localP2p, "内置 EasyTier P2P")
                    return@execute
                }
                if (probes == 1 || reason != lastErr) {
                    recordTiming("p2p_probe#$probes fail=$reason")
                    lastErr = reason
                }
                val sec = ((System.currentTimeMillis() - connectStartMs) / 1000L).coerceAtLeast(1)
                postSplash(gen, "正在极速穿透回家 (${sec}s)...\n${EasyTierService.activeSummary}")
                try { Thread.sleep(150) } catch (_: InterruptedException) { return@execute }
            }

            recordTiming("p2p_timeout(probes=$probes, last=$lastErr)")
            postError(gen, "P2P 隧道连接超时（共探测 $probes 次，末次：$lastErr）。\n点下方「一键复制完整诊断日志」发我即可 10 秒定位。")
        }
    }

    private fun postSplash(gen: Int, text: String) {
        mainHandler.post {
            if (gen != connectGeneration) return@post
            splashProgress.visibility = View.VISIBLE
            splashLogPreview.visibility = View.GONE
            splashStatus.text = text
        }
    }

    private fun postError(gen: Int, text: String) {
        mainHandler.post {
            if (gen != connectGeneration) return@post
            splashProgress.visibility = View.GONE
            splashStatus.text = text
            val tail = EasyTierService.getLogsText().lines().takeLast(7).joinToString("\n")
            splashLogPreview.text = tail
            splashLogPreview.visibility = View.VISIBLE
        }
    }

    private fun loadResolvedUrl(gen: Int, url: String, routeLabel: String) {
        mainHandler.post {
            if (gen != connectGeneration) return@post
            activeEndpoint = url
            activeRouteMode = routeLabel
            splashStatus.text = "已通过 $routeLabel 连上，正在载入图库..."
            webView.loadUrl(url)
        }
    }

    private fun fillFormFromConfig(cfg: ConnectionConfig) {
        etLanUrl.setText(cfg.lanUrl)
        etP2pIp.setText(cfg.p2pTargetIp)
        etP2pPort.setText(cfg.p2pTargetPort.toString())
        etNetName.setText(cfg.networkName)
        etNetSecret.setText(cfg.networkSecret)
        etPeerUrl.setText(cfg.peerUrl)
        chkKeepScreen.isChecked = cfg.keepScreenOn
        when (cfg.mode) {
            "lan" -> rbLan.isChecked = true
            "p2p" -> rbP2p.isChecked = true
            else -> rbAuto.isChecked = true
        }
    }

    private fun readFormToConfig(): ConnectionConfig {
        val mode = when (rgMode.checkedRadioButtonId) {
            R.id.rbLan -> "lan"
            R.id.rbP2p -> "p2p"
            else -> "auto"
        }
        val port = etP2pPort.text.toString().trim().toIntOrNull() ?: 8765
        return ConnectionPrefs.load(this).copy(
            mode = mode,
            lanUrl = etLanUrl.text.toString().trim(),
            p2pTargetIp = etP2pIp.text.toString().trim(),
            p2pTargetPort = port,
            networkName = etNetName.text.toString().trim(),
            networkSecret = etNetSecret.text.toString().trim(),
            peerUrl = etPeerUrl.text.toString().trim().ifEmpty { ConnectionPrefs.DEFAULT_PEER_URLS },
            keepScreenOn = chkKeepScreen.isChecked
        )
    }

    private fun openSettingsPanel() {
        fillFormFromConfig(ConnectionPrefs.load(this))
        refreshSettingsStatus()
        settingsOverlay.visibility = View.VISIBLE
    }

    private fun pasteAndApplyQuickConfig(autoConnect: Boolean) {
        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        val clipText = cm.primaryClip?.takeIf { it.itemCount > 0 }?.getItemAt(0)?.coerceToText(this)?.toString()?.trim().orEmpty()
        if (clipText.isEmpty()) {
            Toast.makeText(this, "剪贴板为空，请先复制配置文本", Toast.LENGTH_SHORT).show()
            return
        }
        etQuickImport.setText(clipText)
        applyQuickConfigText(clipText, autoConnect)
    }

    private fun applyQuickConfigText(rawText: String, autoConnect: Boolean) {
        val currentForm = readFormToConfig()
        val parsed = ConfigParser.parse(rawText, currentForm)
        if (parsed.matchedFields.isEmpty()) {
            Toast.makeText(this, "未识别到有效参数，请检查粘贴内容格式", Toast.LENGTH_LONG).show()
            return
        }
        fillFormFromConfig(parsed.config)
        val summary = parsed.matchedFields.joinToString(" / ")
        Toast.makeText(this, "已自动填入 ${parsed.matchedFields.size} 项：$summary", Toast.LENGTH_SHORT).show()
        if (autoConnect) {
            saveSettingsAndConnect()
        }
    }

    private fun exportCurrentConfigToClipboard() {
        val block = ConfigParser.formatShareableBlock(readFormToConfig())
        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        cm.setPrimaryClip(ClipData.newPlainText("Hikawa P2P Config", block))
        etQuickImport.setText(block)
        Toast.makeText(this, "已复制当前配置块到剪贴板", Toast.LENGTH_SHORT).show()
    }

    private fun refreshSettingsStatus() {
        val cfg = ConnectionPrefs.load(this)
        val routeText = if (activeRouteMode.isNotEmpty()) "$activeRouteMode ($activeEndpoint)" else "未连接"
        val warnHint = if (cfg.peerUrl.contains("tcp://et-cn-02.kivotos.online") || cfg.peerUrl.contains("net.vpspersonxu.xyz")) {
            "\n⚠️ 检测到旧版慢速/禁中转节点，建议粘贴新版极速三节点配置提速 10 倍！"
        } else {
            ""
        }
        tvP2pStatus.text = "当前链路：$routeText\nEasyTier 状态：${EasyTierService.activeSummary}$warnHint"
        tvP2pLogs.text = EasyTierService.getLogsText()
    }

    private fun saveSettingsAndConnect() {
        val updated = readFormToConfig()
        ConnectionPrefs.save(this, updated)
        applyKeepScreenOn(updated.keepScreenOn)
        connectSmart(updated)
    }

    inner class AndroidBridge {
        @JavascriptInterface
        fun isAndroidApp(): Boolean = true

        @JavascriptInterface
        fun openSettings() {
            mainHandler.post { openSettingsPanel() }
        }

        @JavascriptInterface
        fun getStatusJson(): String {
            val obj = JSONObject()
            obj.put("route", activeRouteMode)
            obj.put("endpoint", activeEndpoint)
            obj.put("p2p_running", EasyTierService.isRunning)
            obj.put("p2p_summary", EasyTierService.activeSummary)
            return obj.toString()
        }

        @JavascriptInterface
        fun stopP2p() {
            EasyTierService.stop(this@MainActivity)
        }
    }
}
