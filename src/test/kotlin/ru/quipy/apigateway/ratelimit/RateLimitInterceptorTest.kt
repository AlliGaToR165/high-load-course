package ru.quipy.apigateway.ratelimit

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.http.HttpHeaders
import org.springframework.mock.web.MockHttpServletRequest
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.web.method.HandlerMethod
import ru.quipy.common.utils.RateLimiter
import ru.quipy.common.utils.TokenBucketRateLimiter
import java.time.Duration

class RateLimitInterceptorTest {
    @Test
    fun `order bursts are bounded and replenish at the sustained rate`() {
        var nanos = 0L
        val limiter = TokenBucketRateLimiter(1_000, 2_000, Duration.ofSeconds(1)) { nanos }
        repeat(2_000) { assertTrue(limiter.tick()) }
        assertFalse(limiter.tick())
        nanos += 500_000
        assertFalse(limiter.tick())
        nanos += 500_000
        assertTrue(limiter.tick())
        assertFalse(limiter.tick())
        nanos += 10_000_000_000
        repeat(2_000) { assertTrue(limiter.tick()) }
        assertFalse(limiter.tick())
    }

    @Test
    fun `request is passed when endpoint has available permit`() {
        val interceptor = RateLimitInterceptor(
            EndpointRateLimitPolicy { RateLimitDecision(true, 1) },
            ConfiguredPaymentAccounts("acc-3"),
        )
        val response = MockHttpServletResponse()

        val passed = interceptor.preHandle(
            MockHttpServletRequest(),
            response,
            handler("createUser"),
        )

        assertTrue(passed)
        assertEquals(200, response.status)
    }

    @Test
    fun `request is rejected with retry after header when limit is exceeded`() {
        val interceptor = RateLimitInterceptor(
            EndpointRateLimitPolicy { RateLimitDecision(false, 3) },
            ConfiguredPaymentAccounts("acc-3"),
        )
        val response = MockHttpServletResponse()

        val passed = interceptor.preHandle(
            MockHttpServletRequest(),
            response,
            handler("createUser"),
        )

        assertFalse(passed)
        assertEquals(429, response.status)
        assertEquals("3", response.getHeader(HttpHeaders.RETRY_AFTER))
    }

    @Test
    fun `pay order is handled by admission queue instead of interceptor`() {
        val interceptor = RateLimitInterceptor(
            EndpointRateLimitPolicy { error("PAY_ORDER must not be checked by the interceptor") },
            ConfiguredPaymentAccounts("acc-3"),
        )

        val passed = interceptor.preHandle(
            MockHttpServletRequest(),
            MockHttpServletResponse(),
            handler("payOrder"),
        )

        assertTrue(passed)
    }

    @Test
    fun `request is checked against every configured payment account`() {
        val checkedKeys = mutableListOf<RateLimitKey>()
        val interceptor = RateLimitInterceptor(
            EndpointRateLimitPolicy { key ->
                checkedKeys.add(key)
                RateLimitDecision(key.accountName == "acc-3", 2)
            },
            ConfiguredPaymentAccounts("acc-3, acc-4"),
        )

        val passed = interceptor.preHandle(
            MockHttpServletRequest(),
            MockHttpServletResponse(),
            handler("createUser"),
        )

        assertFalse(passed)
        assertEquals(
            listOf(
                RateLimitKey("acc-3", ApiEndpoint.CREATE_USER),
                RateLimitKey("acc-4", ApiEndpoint.CREATE_USER),
            ),
            checkedKeys,
        )
    }

    @Test
    fun `different account and endpoint keys use independent rate limiters`() {
        val registry = EndpointRateLimiterRegistry(
            mapOf(
                ApiEndpoint.CREATE_USER to {
                    ConfiguredEndpointRateLimiter(TestRateLimiter(listOf(true, false)), 1)
                },
                ApiEndpoint.PAY_ORDER to {
                    ConfiguredEndpointRateLimiter(TestRateLimiter(listOf(true, true)), 2)
                },
            )
        )

        assertTrue(registry.check(RateLimitKey("acc-3", ApiEndpoint.CREATE_USER)).allowed)
        assertFalse(registry.check(RateLimitKey("acc-3", ApiEndpoint.CREATE_USER)).allowed)
        assertTrue(registry.check(RateLimitKey("acc-4", ApiEndpoint.CREATE_USER)).allowed)
        assertTrue(registry.check(RateLimitKey("acc-3", ApiEndpoint.PAY_ORDER)).allowed)
        val payOrderDecision = registry.check(RateLimitKey("acc-3", ApiEndpoint.PAY_ORDER))
        assertTrue(payOrderDecision.allowed)
        assertEquals(2, payOrderDecision.retryAfterSeconds)
    }

    @Test
    fun `unannotated handler is not rate limited`() {
        val interceptor = RateLimitInterceptor(
            EndpointRateLimitPolicy { RateLimitDecision(false, 1) },
            ConfiguredPaymentAccounts("acc-3"),
        )

        val passed = interceptor.preHandle(
            MockHttpServletRequest(),
            MockHttpServletResponse(),
            handler("unlimited"),
        )

        assertTrue(passed)
    }

    private fun handler(methodName: String): HandlerMethod {
        return HandlerMethod(
            TestController(),
            TestController::class.java.getDeclaredMethod(methodName),
        )
    }

    private class TestController {
        @RateLimited(ApiEndpoint.CREATE_USER)
        fun createUser() = Unit

        @RateLimited(ApiEndpoint.PAY_ORDER)
        fun payOrder() = Unit

        fun unlimited() = Unit
    }

    private class TestRateLimiter(
        results: List<Boolean>,
    ) : RateLimiter {
        private val results = ArrayDeque(results)

        override fun tick(): Boolean {
            return results.removeFirst()
        }
    }
}
