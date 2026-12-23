package com.follow.clash.core

import com.follow.clash.core.mobile.Mobile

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
    fun load() = Mobile.touch()

    override fun open(receiver: FrameReceiver): Long = 0L

    override fun send(
        session: Long,
        frame: ByteArray,
    ): Boolean = false

    override fun close(session: Long) = Unit

    fun setPlatformHost(@Suppress("UNUSED_PARAMETER") host: PlatformHost?) = Unit

    fun adoptFd(@Suppress("UNUSED_PARAMETER") fd: Int): Long = 0L
}
