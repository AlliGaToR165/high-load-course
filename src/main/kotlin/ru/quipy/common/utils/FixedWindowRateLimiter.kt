package ru.quipy.common.utils

import io.github.resilience4j.ratelimiter.RateLimiterConfig
import io.github.resilience4j.ratelimiter.RateLimiterRegistry
import java.time.Duration
import java.util.concurrent.TimeUnit

interface RateLimiter {
    fun tick(): Boolean
}

class FixedWindowRateLimiter(
    rate: Int,
    window: Long,
    timeUnit: TimeUnit = TimeUnit.MINUTES,
) : RateLimiter {
    private val permits = WindowPermits(rate, timeUnit.toNanos(window))

    override fun tick() = permits.tick()
    fun tickBlocking() = permits.acquire()
}

class SlowStartRateLimiter(
    targetRate: Int,
    timeUnit: TimeUnit = TimeUnit.MINUTES,
    slowStartOn: Boolean = true,
) : RateLimiter {
    private val permits = WindowPermits(targetRate, timeUnit.toNanos(1), slowStartOn)

    override fun tick() = permits.tick()
    fun tickBlocking() = permits.acquire()
}

// Advance windows on demand so idle limiters do not keep a timer or thread alive.
private class WindowPermits(private val rate: Int, private val period: Long, slowStart: Boolean = false) {
    private var start = System.nanoTime()
    private var limit = if (slowStart) 1 else rate
    private var available = limit

    init {
        require(rate > 0 && period > 0)
    }

    @Synchronized
    private fun reserve(): Long {
        val now = System.nanoTime()
        var elapsed = (now - start) / period
        if (elapsed > 0) {
            start += elapsed * period
            while (limit < rate && elapsed > 0) {
                limit = minOf(rate.toLong(), limit * 2L).toInt()
                elapsed--
            }
            available = limit
        }
        if (available == 0) return period - (now - start)
        available--
        return 0
    }

    fun tick() = reserve() == 0L

    fun acquire() {
        while (true) {
            val wait = reserve()
            if (wait == 0L) return
            TimeUnit.NANOSECONDS.sleep(wait)
        }
    }
}

class CountingRateLimiter(
    private val rate: Int,
    private val window: Long,
    private val timeUnit: TimeUnit = TimeUnit.SECONDS
): RateLimiter {
    var internal = RlInternal(System.currentTimeMillis(), rate)

    @Synchronized
    override fun tick(): Boolean {
        val now = System.currentTimeMillis()
        if (now - internal.segmentStart >= timeUnit.toMillis(window)) {
            internal = RlInternal(now, rate - 1)
            return true
        } else {
            if (internal.permits > 0) {
                internal.permits--
                return true
            } else {
                return false
            }
        }
    }

    class RlInternal(
        var segmentStart: Long = System.currentTimeMillis(),
        var permits: Int = 0,
    )
}

fun makeRateLimiter(accountName: String, rate: Int, timeUnit: TimeUnit = TimeUnit.SECONDS): io.github.resilience4j.ratelimiter.RateLimiter {
    val config = RateLimiterConfig.custom()
        .limitRefreshPeriod(if (timeUnit == TimeUnit.SECONDS) Duration.ofSeconds(1) else Duration.ofMinutes(1))
        .limitForPeriod(rate)
        .timeoutDuration(Duration.ofMillis(5))
        .build()

    val rateLimiterRegistry = RateLimiterRegistry.of(config)

    return rateLimiterRegistry.rateLimiter("rateLimiter:${accountName}")
}