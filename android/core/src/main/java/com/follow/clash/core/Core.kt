package com.follow.clash.core

import com.follow.clash.core.mobile.Mobile
import com.follow.clash.core.mobile.ResultHandler
import com.follow.clash.core.mobile.TunHandler
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URI

data class TunOptions(
    val mtu: Int,
    val address: List<String>,
    val dns: List<String>,
    val congestionController: String?,
)

/**
 * Bridges upstream's Android `Core` Kotlin contract to the Go/mihomo `gomobile`
 * bindings (`core/mobile` -> `libclash.so`) on `feat/prism-ui-go-core`.
 */
object Core {
    fun load() = Mobile.touch()

    fun forceGC() = Mobile.forceGC()

    fun setMitmPressure(level: Int) = Mobile.setMitmPressure(level)

    fun updateDNS(dns: String) = Mobile.updateDns(dns)

    fun updateNetwork(dns: List<String>?, interfaceChanged: Boolean): Boolean {
        if (dns != null) {
            Mobile.updateDns(dns.joinToString(","))
        }
        if (interfaceChanged) {
            Mobile.resetNetwork()
        }
        return true
    }

    fun resetNetwork() = Mobile.resetNetwork()

    private fun parseInetSocketAddress(address: String): InetSocketAddress {
        val uri = URI("tcp://$address")
        val host = requireNotNull(uri.host) { "Missing host in address: $address" }
        require(uri.port >= 0) { "Missing port in address: $address" }
        return InetSocketAddress(InetAddress.getByName(host), uri.port)
    }

    fun startTun(
        fd: Int,
        protect: (Int) -> Boolean,
        resolveUid: (protocol: Int, source: InetSocketAddress, target: InetSocketAddress) -> Int,
        resolvePackage: (uid: Int) -> String,
        options: TunOptions,
    ): Boolean {
        val optionsJson = com.google.gson.JsonObject().apply {
            addProperty("mtu", options.mtu)
            options.congestionController?.takeIf { it.isNotEmpty() }?.let {
                addProperty("congestion-controller", it)
            }
        }.toString()
        return Mobile.startTun(
            fd,
            object : TunHandler {
                override fun protect(fd: Int): Boolean = protect(fd)

                override fun resolveUid(
                    protocol: Int,
                    source: String,
                    target: String,
                ): Int = resolveUid(
                    protocol,
                    parseInetSocketAddress(source),
                    parseInetSocketAddress(target),
                )

                override fun resolvePackage(uid: Int): String = resolvePackage(uid)
            },
            "system",
            options.address.joinToString(","),
            options.dns.joinToString(","),
            optionsJson,
        )
    }

    fun stopTun() = Mobile.stopTun()

    fun startListener(): Result<Unit> = runCatching { Mobile.startListener() }

    fun stopListener() = Mobile.stopListener()

    fun invokeMethod(
        data: String,
        cb: (result: ByteArray?) -> Unit,
    ) {
        Mobile.invokeMethod(data, ResultHandler { result -> cb(result) })
    }

    fun updateEventListener(
        callback: ((result: ByteArray) -> Unit)?,
    ) {
        Mobile.setEventListener(
            callback?.let { ResultHandler { result -> it(result ?: ByteArray(0)) } },
        )
    }

    fun watchTunFault(
        @Suppress("UNUSED_PARAMETER") onLost: () -> Unit,
        @Suppress("UNUSED_PARAMETER") onFault: (String) -> Unit,
    ): AutoCloseable = AutoCloseable {}

    fun watchTraffic(
        onlyProxy: Boolean,
        @Suppress("UNUSED_PARAMETER") onLost: () -> Unit,
        onTraffic: (up: Long, down: Long) -> Unit,
    ): AutoCloseable {
        val running = java.util.concurrent.atomic.AtomicBoolean(true)
        val thread = Thread(
            {
                while (running.get()) {
                    runCatching {
                        val raw = Mobile.getTraffic(onlyProxy)
                        val json = com.google.gson.JsonParser.parseString(raw).asJsonObject
                        val up = json.get("up")?.asLong ?: 0L
                        val down = json.get("down")?.asLong ?: 0L
                        onTraffic(up, down)
                    }
                    try {
                        Thread.sleep(1000L)
                    } catch (_: InterruptedException) {
                        break
                    }
                }
            },
            "go-core-traffic",
        ).apply {
            isDaemon = true
            start()
        }
        return AutoCloseable {
            running.set(false)
            thread.interrupt()
        }
    }

    fun quickSetup(
        initParamsString: String,
        setupParamsString: String,
        @Suppress("UNUSED_PARAMETER") trustsCa: ((String) -> Boolean)? = null,
        callback: (error: Throwable?) -> Unit,
    ) {
        Mobile.quickSetup(
            initParamsString,
            setupParamsString,
            ResultHandler { result ->
                val text = result?.decodeToString().orEmpty()
                callback(if (text.isEmpty()) null else IllegalStateException(text))
            },
        )
    }

    fun getTraffic(onlyStatisticsProxy: Boolean): String =
        Mobile.getTraffic(onlyStatisticsProxy)

    fun getTotalTraffic(onlyStatisticsProxy: Boolean): String =
        Mobile.getTotalTraffic(onlyStatisticsProxy)

    // Concord-only usage collector hooks (no-op on Go/mihomo backend)
    fun takeUsage(): String = "{\"id\":0,\"entries\":[]}"

    fun ackUsage(@Suppress("UNUSED_PARAMETER") id: Long) = Unit

    fun stopUsage() = Unit
}
