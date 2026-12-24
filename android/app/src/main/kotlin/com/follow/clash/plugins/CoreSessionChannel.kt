package com.follow.clash.plugins

import android.os.Handler
import android.os.Looper
import com.follow.clash.common.Components
import com.follow.clash.core.FrameReceiver
import com.follow.clash.core.FrameTransport
import com.follow.clash.core.NativeCore
import io.flutter.plugin.common.BinaryMessenger
import io.flutter.plugin.common.MethodCall
import io.flutter.plugin.common.MethodChannel
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch

/**
 * Bridges Dart's `AndroidCoreFrameChannel` to gomobile's `Mobile.invokeMethod`
 * and `Mobile.setEventListener` via [FrameTransport]. The session id is the
 * [FrameTransport.open] id so the existing `"session"` report and
 * `ServicePlugin.closeDartSession` keep closing it when the engine detaches.
 */
class CoreSessionChannel(
    messenger: BinaryMessenger,
    private val transport: FrameTransport = NativeCore,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
) : MethodChannel.MethodCallHandler {
    private val channel = MethodChannel(messenger, CHANNEL_NAME)
    private val mainHandler = Handler(Looper.getMainLooper())
    private val sessions = ConcurrentHashMap<Long, FrameReceiver>()

    init {
        channel.setMethodCallHandler(this)
    }

    override fun onMethodCall(call: MethodCall, result: MethodChannel.Result) {
        when (call.method) {
            "open" -> open(result)
            "send" -> send(call, result)
            "close" -> close(call, result)
            else -> result.notImplemented()
        }
    }

    private fun open(result: MethodChannel.Result) {
        val idRef = AtomicLong(0L)
        val receiver =
            object : FrameReceiver {
                override fun onFrame(frame: ByteArray): Boolean {
                    val id = idRef.get()
                    val me = this
                    if (id == 0L || sessions[id] !== me) return false
                    mainHandler.post {
                        if (sessions[id] === me) {
                            channel.invokeMethod("frame", frame, null)
                        }
                    }
                    return true
                }

                override fun onClosed() {
                    val id = idRef.get()
                    mainHandler.post {
                        channel.invokeMethod("closed", id, null)
                    }
                }
            }
        val id =
            try {
                transport.open(receiver)
            } catch (error: Throwable) {
                result.error("CORE_OPEN", error.message.orEmpty(), null)
                return
            }
        if (id == 0L) {
            result.error("CORE_OPEN", "The Core refused a session", null)
            return
        }
        idRef.set(id)
        sessions[id] = receiver
        result.success(id)
    }

    private fun send(call: MethodCall, result: MethodChannel.Result) {
        val session = (call.argument<Number>("session"))?.toLong()
        val frame = call.argument<ByteArray>("frame")
        if (session == null || frame == null) {
            result.error("CORE_SEND", "session and frame are required", null)
            return
        }
        scope.launch {
            val sent =
                try {
                    transport.send(session, frame)
                } catch (_: Throwable) {
                    false
                }
            result.success(sent)
        }
    }

    private fun close(call: MethodCall, result: MethodChannel.Result) {
        val session = (call.argument<Number>("session"))?.toLong() ?: 0L
        if (session != 0L) {
            sessions.remove(session)
            try {
                transport.close(session)
            } catch (_: Throwable) {
            }
        }
        result.success(null)
    }

    fun dispose() {
        channel.setMethodCallHandler(null)
        val ids = sessions.keys().toList()
        sessions.clear()
        ids.forEach {
            try {
                transport.close(it)
            } catch (_: Throwable) {
            }
        }
        scope.cancel()
    }

    companion object {
        const val CHANNEL_NAME = "${Components.PACKAGE_NAME}/coreSession"
    }
}
