package com.follow.clash.core

import com.follow.clash.core.mobile.Mobile
import com.follow.clash.core.mobile.ResultHandler
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

interface FrameReceiver {
    fun onFrame(frame: ByteArray): Boolean

    fun onClosed()
}

interface PlatformHost {
    fun protect(fd: Int): Boolean

    fun resolveUid(
        protocol: Int,
        source: String,
        target: String,
    ): Int

    fun resolvePackage(uid: Int): String
}

interface FrameTransport {
    fun open(receiver: FrameReceiver): Long

    fun send(
        session: Long,
        frame: ByteArray,
    ): Boolean

    fun close(session: Long)
}

object NativeCore : FrameTransport {
    private val nextSession = AtomicLong(1L)
    private val sessions = ConcurrentHashMap<Long, FrameReceiver>()

    fun load() = Mobile.touch()

    override fun open(receiver: FrameReceiver): Long {
        val id = nextSession.getAndIncrement()
        sessions[id] = receiver
        if (sessions.size == 1) {
            Mobile.setEventListener(
                ResultHandler { data ->
                    if (data != null && data.isNotEmpty()) {
                        sessions.values.forEach { it.onFrame(data) }
                    }
                },
            )
        }
        return id
    }

    override fun send(
        session: Long,
        frame: ByteArray,
    ): Boolean {
        val receiver = sessions[session] ?: return false
        Mobile.invokeMethod(
            frame.decodeToString(),
            ResultHandler { result ->
                if (result != null && result.isNotEmpty()) {
                    receiver.onFrame(result)
                }
            },
        )
        return true
    }

    override fun close(session: Long) {
        val removed = sessions.remove(session)
        if (sessions.isEmpty()) {
            Mobile.setEventListener(null)
        }
        removed?.onClosed()
    }

    fun setPlatformHost(@Suppress("UNUSED_PARAMETER") host: PlatformHost?) = Unit

    fun adoptFd(@Suppress("UNUSED_PARAMETER") fd: Int): Long = 0L
}
