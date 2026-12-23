package com.hikawa.mediahub

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class CoreLogicTest {

    @Test
    fun testFakeIpDetection() {
        assertTrue(DnsResolver.isFakeOrLoopbackIpv4("198.18.0.11"))
        assertTrue(DnsResolver.isFakeOrLoopbackIpv4("198.19.255.1"))
        assertTrue(DnsResolver.isFakeOrLoopbackIpv4("127.0.0.1"))
        assertTrue(DnsResolver.isFakeOrLoopbackIpv4("0.0.0.0"))
        assertTrue(DnsResolver.isFakeOrLoopbackIpv4("0"))
        assertFalse(DnsResolver.isFakeOrLoopbackIpv4("121.41.118.2"))
        assertFalse(DnsResolver.isFakeOrLoopbackIpv4("47.97.161.109"))
    }

    @Test
    fun testDirectDnsResolversRealHosts() {
        val logs = mutableListOf<String>()
        val weiaiIps = DnsResolver.queryHttpDnsPod("easytier.weiai.org.cn", 3000) { logs.add(it) }
        assertTrue("HTTP-DNS should resolve weiai: $logs", weiaiIps.isNotEmpty() && weiaiIps.none { DnsResolver.isFakeOrLoopbackIpv4(it) })

        val kivotosIps = DnsResolver.resolveHostParallel("et-cn-02.kivotos.online") { logs.add(it) }
        assertTrue("Parallel resolver should resolve kivotos: $logs", kivotosIps.contains("121.41.118.2"))

        val fuisIps = DnsResolver.queryUdpDnsA("et1.fuis.top", "223.5.5.5", 2000) { logs.add(it) }
        assertTrue("UDP-DNS should resolve fuis: $logs", fuisIps.isNotEmpty() && fuisIps.none { DnsResolver.isFakeOrLoopbackIpv4(it) })
    }

    @Test
    fun testDeviceHostnameSanitization() {
        assertEquals("Android-Xiaomi-14-Pro", EasyTierService.buildDeviceHostname("Xiaomi 14 Pro"))
        assertEquals("Android-Phone", EasyTierService.buildDeviceHostname(""))
        assertEquals("Android-Phone", EasyTierService.buildDeviceHostname(null))
        assertEquals("Android-Pixel-9", EasyTierService.buildDeviceHostname("  Pixel_9!! "))
        assertTrue(EasyTierService.buildDeviceHostname("VeryLongDeviceModelNameExceedingTwentyEightChars").length <= 28)
    }

    @Test
    fun testConfigParserMixedTcpUdpPeers() {
        val base = ConnectionConfig()
        val kv = """
            mode=auto
            lan_url=http://192.168.1.100:8765
            p2p_ip=10.126.126.1
            p2p_port=8765
            network_name=test-net-02
            network_secret=sec-999
            peer_url=tcp://easytier.weiai.org.cn:11010,udp://et-cn-02.kivotos.online:11010,udp://et1.fuis.top:11010
        """.trimIndent()
        val res = ConfigParser.parse(kv, base)
        assertEquals(
            "tcp://easytier.weiai.org.cn:11010,udp://et-cn-02.kivotos.online:11010,udp://et1.fuis.top:11010",
            res.config.peerUrl
        )
        assertEquals(7, res.matchedFields.size)
    }

    @Test
    fun testConfigParserMultiFormat() {
        val base = ConnectionConfig()
        val kv = """
            mode=auto
            lan_url=http://192.168.1.100:8765
            p2p_ip=10.126.126.1
            p2p_port=8765
            network_name=test-net-01
            network_secret=sec-123456
            peer_url=tcp://et-cn-02.kivotos.online:11010,tcp://net.vpspersonxu.xyz:11010
        """.trimIndent()
        val res = ConfigParser.parse(kv, base)
        assertEquals("auto", res.config.mode)
        assertEquals("http://192.168.1.100:8765", res.config.lanUrl)
        assertEquals("10.126.126.1", res.config.p2pTargetIp)
        assertEquals(8765, res.config.p2pTargetPort)
        assertEquals("test-net-01", res.config.networkName)
        assertEquals("sec-123456", res.config.networkSecret)
        assertEquals("tcp://et-cn-02.kivotos.online:11010,tcp://net.vpspersonxu.xyz:11010", res.config.peerUrl)
        assertEquals(7, res.matchedFields.size)
    }

    @Test
    fun testConfigParserEasyTierToml() {
        val base = ConnectionConfig()
        val toml = """
            ipv4 = "10.126.126.1"
            [network_identity]
            network_name = "my-home"
            network_secret = "my-secret"
            [[peer]]
            uri = "tcp://et-cn-02.kivotos.online:11010"
            [[peer]]
            uri = "tcp://net.vpspersonxu.xyz:11010"
        """.trimIndent()
        val res = ConfigParser.parse(toml, base)
        assertEquals("10.126.126.1", res.config.p2pTargetIp)
        assertEquals("my-home", res.config.networkName)
        assertEquals("my-secret", res.config.networkSecret)
        assertEquals("tcp://et-cn-02.kivotos.online:11010,tcp://net.vpspersonxu.xyz:11010", res.config.peerUrl)
    }
}
