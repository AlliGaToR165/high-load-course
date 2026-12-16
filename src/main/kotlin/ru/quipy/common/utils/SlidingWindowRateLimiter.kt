package ru.quipy.common.utils

import java.time.Duration

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val timestamps = ArrayDeque<Long>()

    @Synchronized
    override fun tick(): Boolean {
        val now = System.nanoTime()
        while (timestamps.isNotEmpty() && now - timestamps.first() >= windowNanos) {
            timestamps.removeFirst()
        }
        if (timestamps.size >= rate) return false
        timestamps.addLast(now)
        return true
    }

    fun tickBlocking(shouldAbort: () -> Boolean = { false }): Boolean {
        while (!tick()) {
            if (shouldAbort()) return false
            Thread.sleep(10)
        }
        return true
    }
}
