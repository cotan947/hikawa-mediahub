package com.hikawa.mediahub

import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.HttpURLConnection
import java.net.Inet4Address
import java.net.InetAddress
import java.net.Proxy
import java.net.URL
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

/**
 * Pure JVM-testable DNS resolver designed for Android + Clash/Sing-box Fake-IP environments.
 * Races 5 independent real-IP resolvers in parallel:
 *   1) DNSPod plain HTTP-DNS (http://119.29.29.29/d?dn=...) -> immune to BOTH UDP:53 hijack AND TLS IP-SAN issues!
 *   2) AliDNS UDP (223.5.5.5:53)
 *   3) DNSPod UDP (119.29.29.29:53)
 *   4) DNSPod HTTPS DoH (https://1.12.12.12/resolve)
 *   5) AliDNS HTTPS DoH (https://223.5.5.5/resolve)
 */
object DnsResolver {
    private val IPV4_RE = Regex("""^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$""")

    fun isValidIpv4(ip: String): Boolean {
        val m = IPV4_RE.matchEntire(ip.trim()) ?: return false
        return (1..4).all { (m.groupValues[it].toIntOrNull() ?: -1) in 0..255 }
    }

    fun isFakeOrLoopbackIpv4(ip: String): Boolean {
        val m = IPV4_RE.matchEntire(ip.trim()) ?: return true
        val a = m.groupValues[1].toInt()
        val b = m.groupValues[2].toInt()
        // Clash/Mihomo/Sing-box Fake-IP (198.18.0.0/15), loopback (127/8), unspecified (0/8)
        if (a == 198 && (b == 18 || b == 19)) return true
        if (a == 127 || a == 0) return true
        return false
    }

    fun queryHttpDnsPod(host: String, timeoutMs: Int = 1800, log: (String) -> Unit = {}): List<String> {
        val out = LinkedHashSet<String>()
        try {
            val conn = (URL("http://119.29.29.29/d?dn=$host").openConnection(Proxy.NO_PROXY) as HttpURLConnection).apply {
                connectTimeout = timeoutMs
                readTimeout = timeoutMs
                requestMethod = "GET"
            }
            val code = conn.responseCode
            if (code == 200) {
                val body = conn.inputStream.bufferedReader().use { it.readText() }.trim()
                for (tok in body.split(';', ',', '\n')) {
                    val ip = tok.trim()
                    if (isValidIpv4(ip) && !isFakeOrLoopbackIpv4(ip)) out.add(ip)
                }
            }
            conn.disconnect()
        } catch (e: Exception) {
            log("HTTP-DNS 119.29.29.29 err($host): ${e.javaClass.simpleName}: ${e.message}")
        }
        return out.toList()
    }

    fun queryUdpDnsA(host: String, dnsServerIp: String, timeoutMs: Int = 1100, log: (String) -> Unit = {}): List<String> {
        val out = LinkedHashSet<String>()
        try {
            val req = ByteArrayOutputStream()
            val txId = (System.nanoTime().toInt() and 0xFFFF)
            req.write((txId shr 8) and 0xFF); req.write(txId and 0xFF)
            req.write(0x01); req.write(0x00)
            req.write(0x00); req.write(0x01)
            req.write(0x00); req.write(0x00)
            req.write(0x00); req.write(0x00)
            req.write(0x00); req.write(0x00)
            for (label in host.trimEnd('.').split('.')) {
                val bytes = label.toByteArray(Charsets.US_ASCII)
                req.write(bytes.size and 0xFF)
                req.write(bytes)
            }
            req.write(0x00)
            req.write(0x00); req.write(0x01)
            req.write(0x00); req.write(0x01)
            val payload = req.toByteArray()

            DatagramSocket().use { sock ->
                sock.soTimeout = timeoutMs
                val pkt = DatagramPacket(payload, payload.size, InetAddress.getByName(dnsServerIp), 53)
                sock.send(pkt)
                val buf = ByteArray(512)
                val resp = DatagramPacket(buf, buf.size)
                sock.receive(resp)
                val len = resp.length
                if (len < 12) return emptyList()
                val anCount = ((buf[6].toInt() and 0xFF) shl 8) or (buf[7].toInt() and 0xFF)
                var pos = 12
                while (pos < len && buf[pos].toInt() != 0) {
                    val l = buf[pos].toInt() and 0xFF
                    if ((l and 0xC0) == 0xC0) { pos += 2; break }
                    pos += 1 + l
                }
                if (pos < len && buf[pos].toInt() == 0) pos++
                pos += 4

                for (i in 0 until anCount) {
                    if (pos >= len) break
                    while (pos < len) {
                        val l = buf[pos].toInt() and 0xFF
                        if (l == 0) { pos++; break }
                        if ((l and 0xC0) == 0xC0) { pos += 2; break }
                        pos += 1 + l
                    }
                    if (pos + 10 > len) break
                    val rType = ((buf[pos].toInt() and 0xFF) shl 8) or (buf[pos + 1].toInt() and 0xFF)
                    val rdLen = ((buf[pos + 8].toInt() and 0xFF) shl 8) or (buf[pos + 9].toInt() and 0xFF)
                    pos += 10
                    if (rType == 1 && rdLen == 4 && pos + 4 <= len) {
                        val ip = "${buf[pos].toInt() and 0xFF}.${buf[pos + 1].toInt() and 0xFF}.${buf[pos + 2].toInt() and 0xFF}.${buf[pos + 3].toInt() and 0xFF}"
                        if (isValidIpv4(ip) && !isFakeOrLoopbackIpv4(ip)) out.add(ip)
                    }
                    pos += rdLen
                }
            }
        } catch (e: Exception) {
            log("UDP-DNS $dnsServerIp err($host): ${e.javaClass.simpleName}: ${e.message}")
        }
        return out.toList()
    }

    fun queryDohA(host: String, dohBaseUrl: String, timeoutMs: Int = 1800, log: (String) -> Unit = {}): List<String> {
        val out = LinkedHashSet<String>()
        try {
            val conn = (URL("$dohBaseUrl?name=$host&type=1").openConnection(Proxy.NO_PROXY) as HttpURLConnection).apply {
                connectTimeout = timeoutMs
                readTimeout = timeoutMs
                requestMethod = "GET"
            }
            if (conn.responseCode == 200) {
                val body = conn.inputStream.bufferedReader().use { it.readText() }
                val ans = JSONObject(body).optJSONArray("Answer")
                if (ans != null) {
                    for (i in 0 until ans.length()) {
                        val item = ans.optJSONObject(i) ?: continue
                        if (item.optInt("type") == 1) {
                            val ip = item.optString("data", "").trim()
                            if (isValidIpv4(ip) && !isFakeOrLoopbackIpv4(ip)) out.add(ip)
                        }
                    }
                }
            }
            conn.disconnect()
        } catch (e: Exception) {
            log("DoH $dohBaseUrl err($host): ${e.javaClass.simpleName}: ${e.message}")
        }
        return out.toList()
    }

    /**
     * Resolve hostname to real public IPv4(s).
     * Never returns empty if system DNS gave at least a Fake-IP fallback (so musl binary never gets a raw hostname!).
     */
    fun resolveHostParallel(cleanHost: String, log: (String) -> Unit = {}): List<String> {
        var sysFallback: List<String> = emptyList()
        try {
            val sysV4 = InetAddress.getAllByName(cleanHost)
                .filterIsInstance<Inet4Address>()
                .mapNotNull { it.hostAddress }
            if (sysV4.isNotEmpty() && sysV4.none { isFakeOrLoopbackIpv4(it) }) {
                return sysV4
            }
            if (sysV4.isNotEmpty()) {
                sysFallback = sysV4
                log("Fake-IP (${sysV4.joinToString(",")}) on $cleanHost -> racing 5 direct DNS sources!")
            }
        } catch (e: Exception) {
            log("SysDNS err($cleanHost): ${e.javaClass.simpleName}: ${e.message}")
        }

        val winner = AtomicReference<Pair<String, List<String>>?>(null)
        val latch = CountDownLatch(1)
        val pool = Executors.newFixedThreadPool(5)
        val racers: List<Pair<String, () -> List<String>>> = listOf(
            "HTTP-DNS(119.29.29.29)" to { queryHttpDnsPod(cleanHost, 1800, log) },
            "UDP(223.5.5.5)" to { queryUdpDnsA(cleanHost, "223.5.5.5", 1000, log) },
            "UDP(119.29.29.29)" to { queryUdpDnsA(cleanHost, "119.29.29.29", 1000, log) },
            "DoH(1.12.12.12)" to { queryDohA(cleanHost, "https://1.12.12.12/resolve", 1800, log) },
            "DoH(223.5.5.5)" to { queryDohA(cleanHost, "https://223.5.5.5/resolve", 1800, log) }
        )
        for ((srcName, fn) in racers) {
            pool.execute {
                val res = fn()
                if (res.isNotEmpty() && winner.compareAndSet(null, srcName to res)) {
                    log("DNS winner [$srcName] $cleanHost -> ${res.joinToString(",")}")
                    latch.countDown()
                }
            }
        }
        try {
            latch.await(2200, TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
        } finally {
            pool.shutdownNow()
        }
        val won = winner.get()?.second
        if (!won.isNullOrEmpty()) return won
        if (sysFallback.isNotEmpty()) {
            log("WARN: Direct DNS failed for $cleanHost, falling back to SysDNS ${sysFallback.joinToString(",")}")
            return sysFallback
        }
        return emptyList()
    }
}
