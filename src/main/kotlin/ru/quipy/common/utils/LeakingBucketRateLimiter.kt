package ru.quipy.common.utils

import java.time.Duration

class LeakingBucketRateLimiter(
    private val rate: Long,
    window: Duration,
    private val bucketSize: Int,
) : RateLimiter {
    private val period = window.toNanos()
    private var start = System.nanoTime()
    private var used = 0L

    init {
        require(rate > 0 && period > 0 && bucketSize > 0)
    }

    @Synchronized
    override fun tick(): Boolean {
        val elapsed = (System.nanoTime() - start) / period
        start += elapsed * period
        if (elapsed > 0) used = if (elapsed > used / rate) 0 else used - elapsed * rate
        if (used >= bucketSize) return false
        used++
        return true
    }
}
