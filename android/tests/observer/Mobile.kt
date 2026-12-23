package com.follow.clash.core.mobile

import android.os.Looper
import com.follow.clash.core.FrameReceiver
import com.follow.clash.core.PlatformHost
import com.google.gson.JsonObject
import com.google.gson.JsonParser

object Mobile {
    data class Sent(val at: Long, val params: JsonObject, val accepted: Boolean)

    private lateinit var receiver: FrameReceiver
    val updates = mutableListOf<Sent>()
    var sessions = 0L
    var refuseNextReset = false

    fun openSession(receiver: FrameReceiver): Long {
        this.receiver = receiver
        return ++sessions
    }

    fun sendFrame(session: Long, frame: ByteArray): Boolean {
        val request = JsonParser.parseString(frame.decodeToString()).asJsonObject
        val result = when (val method = request["method"].asString) {
            "core.hello" -> """{"limits":{"maxMessage":65536}}"""
            "network.update" -> {
                val params = request.getAsJsonObject("params")
                val refuse = refuseNextReset && params["interfaceChanged"]?.asBoolean == true
                updates += Sent(Looper.currentTimeMillis(), params, !refuse)
                if (refuse) {
                    refuseNextReset = false
                    return false
                }
                "{}"
            }
            else -> error("Unexpected method $method")
        }
        val id = request["id"].asLong
        return receiver.onFrame("""{"jsonrpc":"2.0","id":$id,"result":$result}""".toByteArray())
    }

    fun closeSession(session: Long) {}
    fun touch(): Unit = error("Unexpected native load")
    fun adoptFd(fd: Int): Long = error("Unexpected fd")
    fun setPlatformHost(host: PlatformHost?): Unit = error("Unexpected platform host")

    // Go/mihomo gomobile stubs
    fun forceGC() {}
    fun setMitmPressure(level: Int) {}
    fun updateDns(dns: String) {
        val params = JsonObject().apply {
            add("dnsServers", JsonParser.parseString("""["$dns"]"""))
        }
        updates += Sent(Looper.currentTimeMillis(), params, true)
    }
    fun resetNetwork() {
        val params = JsonObject().apply {
            addProperty("interfaceChanged", true)
        }
        val accepted = !refuseNextReset
        if (refuseNextReset) refuseNextReset = false
        updates += Sent(Looper.currentTimeMillis(), params, accepted)
    }
    fun startTun(
        fd: Int,
        handler: TunHandler,
        stack: String,
        address: String,
        dns: String,
        options: String,
    ): Boolean = false
    fun stopTun() {}
    fun startListener() {}
    fun stopListener() {}
    fun invokeMethod(data: String, handler: ResultHandler) = handler.onResult(null)
    fun setEventListener(handler: ResultHandler?) {}
    fun quickSetup(initParams: String, setupParams: String, handler: ResultHandler) = handler.onResult(null)
    fun getTraffic(onlyProxy: Boolean): String = """{"up":0,"down":0}"""
    fun getTotalTraffic(onlyProxy: Boolean): String = """{"up":0,"down":0}"""
}

fun interface ResultHandler {
    fun onResult(result: ByteArray?)
}

interface TunHandler {
    fun protect(fd: Int): Boolean
    fun resolveUid(protocol: Int, source: String, target: String): Int
    fun resolvePackage(uid: Int): String
}
