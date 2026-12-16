package ru.quipy.common.utils

import java.time.Duration

/** Refill on demand, retaining fractional credit between calls. */
class TokenBucketRateLimiter(
    rate: Long,
    capacity: Long,
    window: Duration,
    private val nanoTime: () -> Long = System::nanoTime,
) : RateLimiter {
    private val capacity = capacity.toDouble()
    private val tokensPerNano = rate.toDouble() / window.toNanos()
    private var tokens = this.capacity
    private var updatedAt = nanoTime()

    init {
        require(rate > 0 && capacity > 0 && window.toNanos() > 0)
    }

    @Synchronized
    override fun tick(): Boolean {
        val now = nanoTime()
        tokens = minOf(capacity, tokens + (now - updatedAt) * tokensPerNano)
        updatedAt = now
        if (tokens < 1.0) return false
        tokens -= 1.0
        return true
    }
}
