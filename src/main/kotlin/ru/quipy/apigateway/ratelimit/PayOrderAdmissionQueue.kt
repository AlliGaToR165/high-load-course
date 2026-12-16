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
    private val accountsByName = accounts.associateBy { it.accountName }
    private val processingBudgetMs = accounts.sumOf { it.averageProcessingTime.toMillis() } +
        if (accounts.size > 1) accounts.size * 1_000L else 0L
    private val processingTimeReserveMs = ceil(processingBudgetMs * settings.processingTimeReserveFactor).toLong()
    private val providerConcurrency = accounts.minOf { it.parallelRequests }
    private val sustainableRatePerSecond = minOf(
        accounts.minOf { it.rateLimitPerSec }.toDouble(),
        providerConcurrency * 1_000.0 / processingBudgetMs,
    )
    // Size the pipeline for rate × latency plus headroom, capped by the provider.
    private val processingConcurrency = ceil(
        sustainableRatePerSecond * processingBudgetMs / 1_000 * settings.processingConcurrencyFactor
    ).toInt().coerceIn(1, providerConcurrency)
    private val rateWindows = accounts.associate { it.accountName to ArrayDeque<Long>() }
    private val permits = Executors.newSingleThreadScheduledExecutor(NamedThreadFactory("payment-permits"))
    private val actualCallWindows = accounts.associate { it.accountName to CallWindow(it.rateLimitPerSec) }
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
        val request = QueuedRequest(deadline, safetyMarginMs, {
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

        val admissionNowMs = System.currentTimeMillis()
        val rejectionReason = lock.withLock {
            when {
                closed.get() -> "capacity"
                !hasProcessingTime(deadline, admissionNowMs, safetyMarginMs) -> "deadline"
                requests.size >= settings.maxQueueSize -> "capacity"
                !canAdmit(deadline, admissionNowMs, safetyMarginMs, System.nanoTime()) -> "deadline"
                else -> {
                    requests.addLast(request)
                    nextExpiryMs = minOf(nextExpiryMs, deadline - safetyMarginMs - processingTimeReserveMs)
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
    ): CompletableFuture<Boolean> {
        val estimate = processingTimeEstimate ?: accountsByName.getValue(accountName).averageProcessingTime
        val latestStart = deadline - estimate.toMillis()
        val remaining = latestStart - System.currentTimeMillis()
        if (remaining <= 0 || closed.get()) return CompletableFuture.completedFuture(false)
        val window = actualCallWindows.getValue(accountName)
        val permit = CompletableFuture<Boolean>().completeOnTimeout(false, remaining, TimeUnit.MILLISECONDS)
        window.enqueue(permit)
        return permit
    }

    // One scheduled wake-up per account. Re-check the clock after pauses to avoid a burst of overdue calls.
    private inner class CallWindow(rate: Int) {
        private val waiting = ArrayDeque<CompletableFuture<Boolean>>()
        // Reserve 4% of the quota, split between scheduler pauses and transport jitter.
        private val credit = rate / 50
        private val intervalNanos = ceil(TimeUnit.SECONDS.toNanos(1).toDouble() / (rate - 2 * credit)).toLong()
        private val creditNanos = intervalNanos * credit
        private var nextStart = System.nanoTime()

        @Synchronized
        fun enqueue(permit: CompletableFuture<Boolean>) {
            if (closed.get()) {
                permit.complete(false)
                return
            }
            waiting.addLast(permit)
            if (waiting.size == 1) permits.execute(::grant)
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

    private fun canAdmit(deadline: Long, nowMs: Long, safetyMarginMs: Long, nowNanos: Long): Boolean {
        expireRateWindows(nowNanos)
        val ahead = requests.size
        val freeSlots = processingConcurrency - inFlight.get()
        val concurrencyWaves = if (ahead < freeSlots) 0 else
            (ahead + 1 - freeSlots + processingConcurrency - 1) / processingConcurrency
        val concurrencyWaitMs = concurrencyWaves.toLong() * processingBudgetMs
        val rateWaitMs = accounts.maxOf { account ->
            val timestamps = rateWindows.getValue(account.accountName)
            val rate = account.rateLimitPerSec
            val permit = ahead + 1 - (rate - timestamps.size)
            if (permit <= 0) 0L else {
                val index = (permit - 1) % rate
                val cycles = (permit - 1) / rate + 1
                val stampNanos = if (index < timestamps.size) timestamps[index] else nowNanos
                TimeUnit.NANOSECONDS.toMillis((stampNanos + cycles * TimeUnit.SECONDS.toNanos(1) - nowNanos).coerceAtLeast(0))
            }
        }
        val predictedWaitMs = maxOf(concurrencyWaitMs, rateWaitMs)
        return predictedWaitMs + processingTimeReserveMs + safetyMarginMs <= deadline - nowMs
    }

    private fun dispatchRequests() {
        try {
            while (!closed.get()) {
                val expired = mutableListOf<QueuedRequest>()
                var selected: QueuedRequest? = null
                lock.withLock {
                    while (!closed.get() && selected == null && expired.isEmpty()) {
                        val nowMs = System.currentTimeMillis()
                        // Only scan the FIFO when a deadline can expire, not for each dispatch.
                        if (nowMs >= nextExpiryMs) {
                            nextExpiryMs = Long.MAX_VALUE
                            requests.removeAll { request ->
                                val expiresAt = request.deadline - request.safetyMarginMs - processingTimeReserveMs
                                if (expiresAt <= nowMs) expired.add(request)
                                else nextExpiryMs = minOf(nextExpiryMs, expiresAt)
                                expiresAt <= nowMs
                            }
                        }

                        val nowNanos = System.nanoTime()
                        if (expired.isEmpty() && requests.isNotEmpty() && canStart(nowNanos)) {
                            val request = requests.removeFirst()
                            if (request.markDispatched()) {
                                reserveSlot(nowNanos)
                                queueWait.record(nowNanos - request.enqueuedAtNanos, TimeUnit.NANOSECONDS)
                                selected = request
                            }
                        }
                        if (selected == null && expired.isEmpty() && !closed.get()) {
                            awaitDispatch()
                        }
                    }
                }
                expired.forEach { reject(it, "deadline") }
                // The action only looks up the order and starts its payment, outside the queue lock.
                selected?.execute()
            }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    private fun hasProcessingTime(deadline: Long, nowMs: Long, safetyMarginMs: Long): Boolean =
        deadline - nowMs > processingTimeReserveMs + safetyMarginMs

    private fun canStart(nowNanos: Long): Boolean {
        if (inFlight.get() >= processingConcurrency) return false
        expireRateWindows(nowNanos)
        return accounts.all { rateWindows.getValue(it.accountName).size < it.rateLimitPerSec }
    }

    // Enqueue, cancellation, slot release and shutdown signal the condition.
    // Only a deadline or a rate window can change eligibility without a signal.
    private fun awaitDispatch() {
        if (requests.isEmpty()) return changed.await()
        val untilExpiry = TimeUnit.MILLISECONDS.toNanos(nextExpiryMs - System.currentTimeMillis())
        val waitNanos = if (inFlight.get() >= processingConcurrency) {
            untilExpiry
        } else {
            minOf(untilExpiry, rateWaitNanos(System.nanoTime()))
        }
        changed.awaitNanos(waitNanos)
    }

    private fun rateWaitNanos(nowNanos: Long): Long = accounts.maxOf { account ->
        val timestamps = rateWindows.getValue(account.accountName)
        if (timestamps.size < account.rateLimitPerSec) 0L else
            (timestamps.first() + TimeUnit.SECONDS.toNanos(1) - nowNanos).coerceAtLeast(0)
    }

    private fun expireRateWindows(nowNanos: Long) {
        accounts.forEach { account ->
            val timestamps = rateWindows.getValue(account.accountName)
            while (timestamps.isNotEmpty() && nowNanos - timestamps.first() >= TimeUnit.SECONDS.toNanos(1)) {
                timestamps.removeFirst()
            }
        }
    }

    private fun reserveSlot(nowNanos: Long) {
        accounts.forEach { rateWindows.getValue(it.accountName).addLast(nowNanos) }
        inFlight.incrementAndGet()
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
        expireRateWindows(nowNanos)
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
        actualCallWindows.values.forEach { it.close() }
        permits.shutdownNow()
        pending.forEach { reject(it, "capacity") }
    }

    private class QueuedRequest(
        val deadline: Long,
        val safetyMarginMs: Long,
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
