package ru.quipy.common.utils

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.stream.IntStream

class RateLimiterTest {
    @Test
    fun `concurrent callers share one initial allowance`() {
        fun accepted(limiter: RateLimiter) = IntStream.range(0, 100).parallel().filter { limiter.tick() }.count()

        assertEquals(5L, accepted(FixedWindowRateLimiter(5, 1, TimeUnit.MINUTES)))
        assertEquals(5L, accepted(SlidingWindowRateLimiter(5, Duration.ofMinutes(1))))
        assertEquals(5L, accepted(LeakingBucketRateLimiter(2, Duration.ofMinutes(1), bucketSize = 5)))
        assertEquals(1L, accepted(SlowStartRateLimiter(5)))
        assertEquals(5L, accepted(SlowStartRateLimiter(5, slowStartOn = false)))
    }
}
