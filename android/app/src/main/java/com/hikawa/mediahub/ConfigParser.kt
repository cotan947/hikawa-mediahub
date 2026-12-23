package com.hikawa.mediahub

import android.net.Uri
import org.json.JSONObject

data class ParsedImportResult(
    val config: ConnectionConfig,
    val matchedFields: List<String>
)

/**
 * Smart multi-format one-click config importer for Hikawa MediaHub Android.
 * Supports pasting:
 *   1) JSON object
 *   2) Key=Value / Key: Value lines (English or Chinese labels)
 *   3) EasyTier TOML config snippets (`network_name = "..."`, `uri = "tcp://..."`)
 *   4) EasyTier CLI commands (`--network-name ... --network-secret ... -p tcp://...`)
 *   5) `hikawa://connect?...` URI strings
 */
object ConfigParser {

    fun parse(rawInput: String, base: ConnectionConfig): ParsedImportResult {
        val text = rawInput.trim()
        if (text.isEmpty()) return ParsedImportResult(base, emptyList())

        var mode = base.mode
        var lanUrl = base.lanUrl
        var p2pIp = base.p2pTargetIp
        var p2pPort = base.p2pTargetPort
        var netName = base.networkName
        var netSecret = base.networkSecret
        var peerUrl = base.peerUrl
        val collectedPeers = LinkedHashSet<String>()
        val matched = LinkedHashSet<String>()

        fun addPeersFrom(raw: String) {
            raw.split(',', ';', ' ').map { it.trim().trim('[', ']', '"', '\'', ' ') }
                .filter { Regex("""^(?:tcp|udp|wg|ws|wss)://\S+$""", RegexOption.IGNORE_CASE).matches(it) }
                .forEach { collectedPeers.add(it) }
            if (collectedPeers.isNotEmpty()) {
                peerUrl = collectedPeers.joinToString(",")
                matched.add("中继节点")
            }
        }

        fun applyIpPort(rawVal: String) {
            val clean = rawVal.trim().removePrefix("http://").removePrefix("https://").substringBefore("/")
            val m = Regex("""^(\d{1,3}(?:\.\d{1,3}){3})(?::(\d{1,5}))?$""").find(clean)
            if (m != null) {
                p2pIp = m.groupValues[1]
                matched.add("虚拟IP")
                val p = m.groupValues[2].toIntOrNull()
                if (p != null && p in 1..65535) {
                    p2pPort = p
                    matched.add("端口")
                }
            }
        }

        // 1) hikawa:// URI format
        if (text.startsWith("hikawa://", ignoreCase = true)) {
            val uri = Uri.parse(text)
            uri.getQueryParameter("mode")?.takeIf { it in listOf("auto", "lan", "p2p") }?.let { mode = it; matched.add("模式") }
            uri.getQueryParameter("lan")?.takeIf { it.isNotBlank() }?.let { lanUrl = it; matched.add("局域网") }
            uri.getQueryParameter("ip")?.takeIf { it.isNotBlank() }?.let { applyIpPort(it) }
            uri.getQueryParameter("port")?.toIntOrNull()?.takeIf { it in 1..65535 }?.let { p2pPort = it; matched.add("端口") }
            uri.getQueryParameter("net")?.takeIf { it.isNotBlank() }?.let { netName = it; matched.add("网络名称") }
            uri.getQueryParameter("sec")?.let { netSecret = it; matched.add("网络密钥") }
            uri.getQueryParameter("peer")?.takeIf { it.isNotBlank() }?.let { peerUrl = it; matched.add("中继节点") }
            return ParsedImportResult(
                base.copy(mode = mode, lanUrl = lanUrl, p2pTargetIp = p2pIp, p2pTargetPort = p2pPort, networkName = netName, networkSecret = netSecret, peerUrl = peerUrl),
                matched.toList()
            )
        }

        // 2) JSON object format
        if (text.startsWith("{") && text.endsWith("}")) {
            try {
                val obj = JSONObject(text)
                fun pick(vararg keys: String): String? {
                    for (k in keys) {
                        if (obj.has(k) && !obj.isNull(k)) {
                            val v = obj.optString(k, "").trim()
                            if (v.isNotEmpty()) return v
                        }
                    }
                    return null
                }
                pick("mode", "route_mode")?.lowercase()?.takeIf { it in listOf("auto", "lan", "p2p") }?.let { mode = it; matched.add("模式") }
                pick("lan_url", "lan", "local_url")?.let { lanUrl = it; matched.add("局域网") }
                pick("p2p_ip", "p2p_target_ip", "virtual_ip", "ipv4", "ip")?.let { applyIpPort(it) }
                pick("p2p_port", "p2p_target_port", "port")?.toIntOrNull()?.takeIf { it in 1..65535 }?.let { p2pPort = it; matched.add("端口") }
                pick("network_name", "net_name", "name", "room")?.let { netName = it; matched.add("网络名称") }
                pick("network_secret", "net_secret", "secret", "password")?.let { netSecret = it; matched.add("网络密钥") }
                pick("peer_url", "peer", "peers", "relay", "uri")?.let { peerUrl = it; matched.add("中继节点") }
                if (matched.isNotEmpty()) {
                    return ParsedImportResult(
                        base.copy(mode = mode, lanUrl = lanUrl, p2pTargetIp = p2pIp, p2pTargetPort = p2pPort, networkName = netName, networkSecret = netSecret, peerUrl = peerUrl),
                        matched.toList()
                    )
                }
            } catch (_: Exception) {
            }
        }

        // 3) CLI flags anywhere in text (`--network-name foo --network-secret bar -p tcp://...`)
        Regex("""--network-name[\s=]+(?:"([^"]+)"|'([^']+)'|(\S+))""").find(text)?.let { m ->
            val v = m.groupValues.drop(1).firstOrNull { it.isNotEmpty() }.orEmpty()
            if (v.isNotEmpty()) { netName = v; matched.add("网络名称") }
        }
        Regex("""--network-secret[\s=]+(?:"([^"]+)"|'([^']+)'|(\S+))""").find(text)?.let { m ->
            val v = m.groupValues.drop(1).firstOrNull { it.isNotEmpty() }.orEmpty()
            if (v.isNotEmpty()) { netSecret = v; matched.add("网络密钥") }
        }
        Regex("""(?:-p|--peers)[\s=]+(?:"([^"]+)"|'([^']+)'|((?:tcp|udp|wg|ws|wss)://\S+))""").findAll(text).forEach { m ->
            val v = m.groupValues.drop(1).firstOrNull { it.isNotEmpty() }.orEmpty()
            if (v.isNotEmpty()) addPeersFrom(v)
        }
        Regex("""(?:--ipv4|-i)[\s=]+(\d{1,3}(?:\.\d{1,3}){3})""").find(text)?.let { m ->
            p2pIp = m.groupValues[1]; matched.add("虚拟IP")
        }
        Regex("""--port-forward[\s=]+tcp://[^/]+/(\d{1,3}(?:\.\d{1,3}){3}):(\d{1,5})""").find(text)?.let { m ->
            p2pIp = m.groupValues[1]; matched.add("虚拟IP")
            m.groupValues[2].toIntOrNull()?.let { p2pPort = it; matched.add("端口") }
        }

        // 4) Line-by-line Key=Value / Key: Value / TOML / Chinese label parsing
        for (rawLine in text.lines()) {
            val line = rawLine.trim().trimEnd(',')
            if (line.isEmpty() || line.startsWith("#") || line.startsWith("//") || line.startsWith("[")) continue

            val sepIdx = when {
                line.contains("=") -> line.indexOf('=')
                line.contains("：") -> line.indexOf('：')
                line.contains(":") && !line.startsWith("http") && !line.startsWith("tcp") && !line.startsWith("udp") && !line.startsWith("ws") -> line.indexOf(':')
                else -> -1
            }
            if (sepIdx <= 0) {
                // Bare peer URL or LAN URL on its own line
                if (Regex("""^(?:tcp|udp|wg|ws|wss)://\S+$""", RegexOption.IGNORE_CASE).matches(line)) {
                    addPeersFrom(line)
                } else if (Regex("""^https?://\S+$""", RegexOption.IGNORE_CASE).matches(line)) {
                    lanUrl = line; matched.add("局域网")
                }
                continue
            }

            val key = line.substring(0, sepIdx).trim().trim('"', '\'', '`', '-', '*', ' ').lowercase()
            val value = line.substring(sepIdx + 1).trim().trim('"', '\'', '`', ',', ' ')
            if (value.isEmpty()) continue

            when {
                key in listOf("mode", "route_mode", "模式", "连接策略", "连接模式") -> {
                    val lv = value.lowercase()
                    when {
                        lv.contains("auto") || lv.contains("自动") -> { mode = "auto"; matched.add("模式") }
                        lv.contains("lan") || lv.contains("局域网") -> { mode = "lan"; matched.add("模式") }
                        lv.contains("p2p") || lv.contains("隧道") -> { mode = "p2p"; matched.add("模式") }
                    }
                }
                key in listOf("lan_url", "lan", "local_url", "局域网", "局域网地址", "lan地址") -> {
                    lanUrl = value; matched.add("局域网")
                }
                key in listOf("p2p_ip", "p2p_target_ip", "virtual_ip", "ipv4", "ip", "虚拟ip", "p2p地址", "主机ip", "电脑ip") -> {
                    applyIpPort(value)
                }
                key in listOf("p2p_port", "p2p_target_port", "port", "端口", "服务端口") -> {
                    value.toIntOrNull()?.takeIf { it in 1..65535 }?.let { p2pPort = it; matched.add("端口") }
                }
                key in listOf("network_name", "net_name", "name", "room", "网络名称", "网络名", "房间名") -> {
                    netName = value; matched.add("网络名称")
                }
                key in listOf("network_secret", "net_secret", "secret", "password", "网络密钥", "密钥", "密码") -> {
                    netSecret = value; matched.add("网络密钥")
                }
                key in listOf("peer_url", "peer", "peers", "relay", "uri", "中继节点", "节点", "中继", "服务器节点") -> {
                    addPeersFrom(value)
                }
            }
        }

        return ParsedImportResult(
            base.copy(
                mode = mode,
                lanUrl = lanUrl,
                p2pTargetIp = p2pIp,
                p2pTargetPort = p2pPort,
                networkName = netName,
                networkSecret = netSecret,
                peerUrl = peerUrl
            ),
            matched.toList()
        )
    }

    fun formatShareableBlock(cfg: ConnectionConfig): String {
        return buildString {
            appendLine("mode=${cfg.mode}")
            appendLine("lan_url=${cfg.lanUrl}")
            appendLine("p2p_ip=${cfg.p2pTargetIp}")
            appendLine("p2p_port=${cfg.p2pTargetPort}")
            appendLine("network_name=${cfg.networkName}")
            appendLine("network_secret=${cfg.networkSecret}")
            append("peer_url=${cfg.peerUrl}")
        }
    }
}
