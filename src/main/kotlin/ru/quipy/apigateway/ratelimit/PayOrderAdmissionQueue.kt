package ru.quipy.apigateway.ratelimit

import io.micrometer.core.instrument.Metrics
import jakarta.annotation.PreDestroy
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Component
import org.springframework.web.context.request.async.DeferredResult
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.payments.logic.PaymentAccountProperties
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.math.ceil

@ConfigurationProperties(prefix = "api.pay-order-admission")
class PayOrderAdmissionProperties {
    var maxQueueSize: Int = 2_000
    var safetyMarginFactor: Double = 0.1
    var processingTimeReserveFactor: Double = 2.0
    var retryAfter: Duration = Duration.ofSeconds(1)
    var processingConcurrencyFactor: Double = 1.0
}

@Configuration
@EnableConfigurationProperties(PayOrderAdmissionProperties::class)
class PayOrderAdmissionConfiguration

interface PayOrderRequestQueue {
    fun <T : Any> submit(deadline: Long, action: (onFinished: () -> Unit) -> T): DeferredResult<T>
}

interface PaymentCallAdmission {
    fun awaitCall(accountName: String, deadline: Long, processingTimeEstimate: Duration? = null): CompletableFuture<Boolean>
}

@Component
class PayOrderAdmissionQueue(
    paymentAccounts: List<PaymentAccountProperties>,
    private val settings: PayOrderAdmissionProperties,
) : PayOrderRequestQueue, PaymentCallAdmission, AutoCloseable {
    private val accounts = paymentAccounts.toList().also { selected ->
        require(selected.isNotEmpty()) { "At least one payment account must be available" }
        require(selected.map { it.accountName }.distinct().size == selected.size) { "Payment accounts must be unique" }
        require(selected.all { it.parallelRequests > 0 && it.rateLimitPerSec > 0 && it.averageProcessingTime.toMillis() > 0 }) {
            "Payment account limits and processing times must be positive"
        }
    }
    private val processingBudgetMs = accounts.sumOf { it.averageProcessingTime.toMillis() } +
        if (accounts.size > 1) accounts.size * 1_000L else 0L
    private val processingTimeReserveMs = ceil(processingBudgetMs * settings.processingTimeReserveFactor).toLong()
    private val providerConcurrency = accounts.minOf { it.parallelRequests }
    // Every payment visits every account. Only the lowest rate constrains admission.
    private val admissionRate = accounts.minOf { it.rateLimitPerSec }
    private val sustainableRatePerSecond = minOf(
        admissionRate.toDouble(),
        providerConcurrency * 1_000.0 / processingBudgetMs,
    )
    // Size the pipeline for rate × latency plus headroom, capped by the provider.
    private val processingConcurrency = ceil(
        sustainableRatePerSecond * processingBudgetMs / 1_000 * settings.processingConcurrencyFactor
    ).toInt().coerceIn(1, providerConcurrency)
    private val starts = ArrayDeque<Long>()
    private val permits = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("payment-permits"))
    private val callWindows = accounts.associate { it.accountName to CallWindow(it) }
    private val retrySlotIntervalNanos = ceil(TimeUnit.SECONDS.toNanos(1) / sustainableRatePerSecond).toLong().coerceAtLeast(1)
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val requests = ArrayDeque<QueuedRequest>()
    private var nextExpiryMs = Long.MAX_VALUE
    private var nextRetrySlotNanos = 0L
    private val dispatcher = Executors.newSingleThreadExecutor(NamedThreadFactory("pay-order-admission"))
    private val inFlight = AtomicInteger(0)
    private val closed = AtomicBoolean(false)
    private val rejectedByCapacity = Metrics.counter("payment_admission_rejected", "reason", "capacity")
    private val rejectedByDeadline = Metrics.counter("payment_admission_rejected", "reason", "deadline")
    private val retryAfter = Metrics.summary("payment_admission_retry_after_seconds")
    private val queueWait = Metrics.timer("payment_admission_wait")

    init {
        require(settings.maxQueueSize > 0) { "Pay order queue capacity must be positive" }
        require(settings.safetyMarginFactor.isFinite() && settings.safetyMarginFactor >= 0.0 && settings.safetyMarginFactor < 1.0) {
            "Pay order safety margin factor must be finite and between 0 (inclusive) and 1 (exclusive)"
        }
        require(settings.processingTimeReserveFactor.isFinite() && settings.processingTimeReserveFactor >= 1.0) {
            "Pay order processing time reserve factor must be finite and at least 1"
        }
        require(settings.retryAfter.seconds > 0 && settings.retryAfter.nano == 0) {
            "Retry-After must be a positive whole number of seconds"
        }
        require(settings.processingConcurrencyFactor.isFinite() && settings.processingConcurrencyFactor >= 1.0) {
            "Pay order processing concurrency factor must be finite and at least 1"
        }

        Metrics.gauge("payment_admission_queued", this) { it.queueSize().toDouble() }
        Metrics.gauge("payment_admission_inflight", inFlight) { it.get().toDouble() }
        dispatcher.execute(::dispatchRequests)
    }

    override fun <T : Any> submit(deadline: Long, action: (onFinished: () -> Unit) -> T): DeferredResult<T> {
        val nowMs = System.currentTimeMillis()
        val safetyMarginMs = ceil((deadline - nowMs).coerceAtLeast(0).toDouble() * settings.safetyMarginFactor).toLong()
        val result = DeferredResult<T>((deadline - nowMs).coerceAtLeast(1))
        val expiresAt = deadline - safetyMarginMs - processingTimeReserveMs
        val request = QueuedRequest(expiresAt, {
            val released = AtomicBoolean(false)
            val onFinished = {
                if (released.compareAndSet(false, true)) releaseSlot()
            }
            try {
                result.setResult(action(onFinished))
            } catch (exception: Throwable) {
                onFinished()
                result.setErrorResult(exception)
            }
        }, { retryAfterSeconds ->
            result.setErrorResult(rateLimitResponse(retryAfterSeconds))
        })

        result.onTimeout { cancelRequest(request, true) }
        result.onCompletion { cancelRequest(request, false) }

        val rejectionReason = lock.withLock {
            val availableMs = expiresAt - System.currentTimeMillis()
            when {
                closed.get() -> "capacity"
                availableMs <= 0 -> "deadline"
                requests.size >= settings.maxQueueSize -> "capacity"
                predictedWaitMs() > availableMs -> "deadline"
                else -> {
                    requests.addLast(request)
                    nextExpiryMs = minOf(nextExpiryMs, expiresAt)
                    changed.signal()
                    null
                }
            }
        }
        if (rejectionReason != null) reject(request, rejectionReason)
        return result
    }

    override fun awaitCall(
        accountName: String, deadline: Long, processingTimeEstimate: Duration?,
    ) = callWindows.getValue(accountName).acquire(deadline, processingTimeEstimate)

    // All attempts, including retries, share the provider's per-account quota.
    private inner class CallWindow(private val account: PaymentAccountProperties) {
        private val rate = account.rateLimitPerSec
        private val waiting = ArrayDeque<CompletableFuture<Boolean>>()
        // Reserve 4% of the quota, split between scheduler pauses and transport jitter.
        private val credit = rate / 50
        private val intervalNanos = ceil(TimeUnit.SECONDS.toNanos(1).toDouble() / (rate - 2 * credit)).toLong()
        private val creditNanos = intervalNanos * credit
        private var nextStart = System.nanoTime()

        @Synchronized
        fun acquire(deadline: Long, estimate: Duration?): CompletableFuture<Boolean> {
            val remaining = deadline - System.currentTimeMillis() - (estimate ?: account.averageProcessingTime).toMillis()
            if (remaining <= 0 || closed.get()) return CompletableFuture.completedFuture(false)
            val permit = CompletableFuture<Boolean>().completeOnTimeout(false, remaining, TimeUnit.MILLISECONDS)
            waiting.addLast(permit)
            if (waiting.size == 1) permits.execute(::grant)
            return permit
        }

        @Synchronized
        private fun grant() {
            while (waiting.isNotEmpty() && !closed.get()) {
                val now = System.nanoTime()
                if (nextStart > now) {
                    permits.schedule(::grant, nextStart - now, TimeUnit.NANOSECONDS)
                    return
                }
                if (waiting.removeFirst().complete(true)) {
                    nextStart = maxOf(nextStart, now - creditNanos) + intervalNanos
                }
            }
        }

        @Synchronized
        fun close() {
            while (waiting.isNotEmpty()) waiting.removeFirst().complete(false)
        }
    }

    private fun predictedWaitMs(): Long {
        val waves = (inFlight.get() + requests.size) / processingConcurrency
        val rateWait = rateWaitNanos(System.nanoTime(), requests.size)
        return maxOf(waves * processingBudgetMs, TimeUnit.NANOSECONDS.toMillis(rateWait))
    }

    // Each time slot can be reused once per second, in the same order as the original starts.
    private fun rateWaitNanos(now: Long, ahead: Int = 0): Long {
        val second = TimeUnit.SECONDS.toNanos(1)
        while (starts.isNotEmpty() && now - starts.first() >= second) starts.removeFirst()
        val position = starts.size + ahead
        if (position < admissionRate) return 0
        val slot = starts.getOrNull(position % admissionRate) ?: now
        return (position / admissionRate) * second - (now - slot)
    }

    private fun dispatchRequests() {
        val expired = mutableListOf<QueuedRequest>()
        try {
            while (!closed.get()) {
                val selected = lock.withLock { nextRequest(expired) }
                // Complete HTTP requests outside the queue lock.
                expired.forEach { reject(it, "deadline") }
                expired.clear()
                selected?.execute()
            }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    private fun nextRequest(expired: MutableList<QueuedRequest>): QueuedRequest? {
        while (!closed.get()) {
            if (requests.isEmpty()) {
                changed.await()
                continue
            }
            val nowMs = System.currentTimeMillis()
            if (nowMs >= nextExpiryMs) {
                nextExpiryMs = Long.MAX_VALUE
                requests.removeAll { request ->
                    if (request.expiresAt <= nowMs) expired.add(request)
                    else nextExpiryMs = minOf(nextExpiryMs, request.expiresAt)
                    request.expiresAt <= nowMs
                }
                if (expired.isNotEmpty()) return null
            }

            val now = System.nanoTime()
            val wait = if (inFlight.get() >= processingConcurrency) Long.MAX_VALUE else rateWaitNanos(now)
            if (wait > 0) {
                changed.awaitNanos(minOf(wait, TimeUnit.MILLISECONDS.toNanos(nextExpiryMs - nowMs)))
                continue
            }
            val request = requests.removeFirst()
            if (!request.markDispatched()) continue
            starts.addLast(now)
            inFlight.incrementAndGet()
            queueWait.record(now - request.enqueuedAtNanos, TimeUnit.NANOSECONDS)
            return request
        }
        return null
    }

    private fun releaseSlot() {
        lock.withLock {
            inFlight.decrementAndGet()
            changed.signal()
        }
    }

    private fun cancelRequest(request: QueuedRequest, timedOut: Boolean) {
        if (request.isPending()) lock.withLock {
            requests.remove(request)
            changed.signal()
        }
        if (timedOut) {
            reject(request, "deadline")
        } else if (request.stopBeforeExecution() == 1) {
            releaseSlot()
        }
    }

    private fun reject(request: QueuedRequest, reason: String) {
        val previousState = request.stopBeforeExecution()
        if (previousState >= 0) {
            if (previousState == 1) releaseSlot()
            val retryAfterSeconds = retryAfterSeconds()
            retryAfter.record(retryAfterSeconds.toDouble())
            if (reason == "capacity") rejectedByCapacity.increment() else rejectedByDeadline.increment()
            request.reject(retryAfterSeconds)
        }
    }

    private fun retryAfterSeconds(): Long = lock.withLock {
        val nowNanos = System.nanoTime()
        val slotWaitNanos = if (inFlight.get() >= processingConcurrency) TimeUnit.MILLISECONDS.toNanos(processingBudgetMs) else 0L
        val queueWaitNanos = ceil(requests.size * TimeUnit.SECONDS.toNanos(1) / sustainableRatePerSecond).toLong()
        val earliestRetryNanos = nowNanos + maxOf(
            settings.retryAfter.toNanos(), rateWaitNanos(nowNanos), slotWaitNanos, queueWaitNanos,
        )
        val scheduledRetryNanos = maxOf(earliestRetryNanos, nextRetrySlotNanos)
        nextRetrySlotNanos = scheduledRetryNanos + retrySlotIntervalNanos
        ceil((scheduledRetryNanos - nowNanos).toDouble() / TimeUnit.SECONDS.toNanos(1)).toLong().coerceAtLeast(1)
    }

    private fun rateLimitResponse(retryAfterSeconds: Long): ResponseEntity<Void> = ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
        .header(HttpHeaders.RETRY_AFTER, retryAfterSeconds.toString())
        .build()

    private fun queueSize(): Int = lock.withLock { requests.size }

    @PreDestroy
    override fun close() {
        val pending = lock.withLock {
            if (!closed.compareAndSet(false, true)) return
            val remaining = requests.toList()
            requests.clear()
            changed.signalAll()
            remaining
        }
        dispatcher.shutdownNow()
        callWindows.values.forEach { it.close() }
        permits.shutdownNow()
        pending.forEach { reject(it, "capacity") }
    }

    private class QueuedRequest(
        val expiresAt: Long,
        private val executeAction: () -> Unit,
        private val rejectAction: (Long) -> Unit,
    ) {
        val enqueuedAtNanos = System.nanoTime()
        private val state = AtomicInteger(0)

        fun isPending(): Boolean = state.get() == 0
        fun markDispatched(): Boolean = state.compareAndSet(0, 1)
        fun execute() {
            if (state.compareAndSet(1, 3)) executeAction()
        }
        fun reject(retryAfterSeconds: Long) = rejectAction(retryAfterSeconds)
        fun stopBeforeExecution(): Int {
            while (true) {
                val current = state.get()
                if (current != 0 && current != 1) return -1
                if (state.compareAndSet(current, 2)) return current
            }
        }
    }
}
