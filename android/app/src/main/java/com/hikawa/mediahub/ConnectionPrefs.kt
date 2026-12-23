package com.hikawa.mediahub

import android.content.Context

data class ConnectionConfig(
    val mode: String = "auto",              // "auto" | "lan" | "p2p"
    val lanUrl: String = "http://192.168.1.100:8765",
    val p2pTargetIp: String = "10.126.126.1",
    val p2pTargetPort: Int = 8765,
    val localForwardPort: Int = 18765,
    val networkName: String = "",
    val networkSecret: String = "",
    val peerUrl: String = ConnectionPrefs.DEFAULT_PEER_URLS,
    val keepScreenOn: Boolean = true
) {
    fun hasP2pConfig(): Boolean =
        p2pTargetIp.isNotBlank() && networkName.isNotBlank() && peerUrl.isNotBlank()

    fun normalizedLanUrl(): String {
        val raw = lanUrl.trim().trimEnd('/')
        if (raw.isEmpty()) return ""
        return if (raw.startsWith("http://") || raw.startsWith("https://")) raw else "http://$raw"
    }

    fun localP2pUrl(): String = "http://127.0.0.1:$localForwardPort"
}

object ConnectionPrefs {
    private const val PREFS_NAME = "hikawa_mediahub_prefs"
    const val DEFAULT_PEER_URLS =
        "tcp://easytier.weiai.org.cn:11010,udp://et-cn-02.kivotos.online:11010,udp://et1.fuis.top:11010"

    fun load(context: Context): ConnectionConfig {
        val sp = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        return ConnectionConfig(
            mode = sp.getString("mode", "auto") ?: "auto",
            lanUrl = sp.getString("lan_url", "http://192.168.1.100:8765") ?: "http://192.168.1.100:8765",
            p2pTargetIp = sp.getString("p2p_target_ip", "10.126.126.1") ?: "10.126.126.1",
            p2pTargetPort = sp.getInt("p2p_target_port", 8765),
            localForwardPort = sp.getInt("local_forward_port", 18765),
            networkName = sp.getString("network_name", "") ?: "",
            networkSecret = sp.getString("network_secret", "") ?: "",
            peerUrl = sp.getString("peer_url", DEFAULT_PEER_URLS) ?: DEFAULT_PEER_URLS,
            keepScreenOn = sp.getBoolean("keep_screen_on", true)
        )
    }

    fun save(context: Context, cfg: ConnectionConfig) {
        val sp = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        sp.edit()
            .putString("mode", cfg.mode)
            .putString("lan_url", cfg.lanUrl.trim())
            .putString("p2p_target_ip", cfg.p2pTargetIp.trim())
            .putInt("p2p_target_port", cfg.p2pTargetPort.coerceIn(1, 65535))
            .putInt("local_forward_port", cfg.localForwardPort.coerceIn(1024, 65535))
            .putString("network_name", cfg.networkName.trim())
            .putString("network_secret", cfg.networkSecret.trim())
            .putString("peer_url", cfg.peerUrl.trim())
            .putBoolean("keep_screen_on", cfg.keepScreenOn)
            .apply()
    }
}
