package ru.quipy.payments.logic

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.Tags
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.web.util.UriComponentsBuilder
import ru.quipy.apigateway.ratelimit.PaymentCallAdmission
import java.io.IOException
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    paymentProviderHostPort: String,
    private val token: String,
    private val paymentCallAdmission: PaymentCallAdmission,
    private val maxAttempts: Int,
    private val retryableStatuses: Set<Int>,
    processingTimeFactor: Double,
    private val attemptTimeout: Duration = Duration.ZERO,
    private val responseTimeoutReserve: Duration = Duration.ofMillis(300),
    adaptiveSettings: AdaptiveTimeoutSettings = AdaptiveTimeoutSettings(),
    private val client: HttpClient = HttpClient.newHttpClient(),
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    init {
        require(maxAttempts > 0) { "At least one payment attempt is required" }
        require(!attemptTimeout.isNegative) { "Attempt timeout must not be negative" }
        require(responseTimeoutReserve.toMillis() > 0) { "Response timeout reserve must be positive" }
        require(attemptTimeout.isZero || attemptTimeout.toMillis() > 0) { "Attempt timeout must be at least one millisecond" }
    }

    private val adaptiveTimeout = if (adaptiveSettings.enabled && attemptTimeout.isZero)
        AdaptivePaymentTimeout(properties.averageProcessingTime, adaptiveSettings) else null
    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val retryProcessingTime = Duration.ofMillis(ceil(requestAverageProcessingTime.toMillis() * processingTimeFactor).toLong())
    private val endpoint = UriComponentsBuilder.fromUriString("http://$paymentProviderHostPort/external/process")
        .queryParam("serviceName", "{service}")
        .queryParam("token", "{token}")
        .queryParam("accountName", "{account}")
        .queryParam("transactionId", "{transaction}")
        .queryParam("paymentId", "{payment}")
        .queryParam("amount", "{amount}")
        .queryParam("timeout", "{timeout}")
        .encode().build()
    private val metricTags = Tags.of("account", accountName)
    private val deadlineDropped = Metrics.counter("payment_deadline_dropped", metricTags)
    private val providerInFlight = AtomicInteger()

    private val retryCounters = (retryableStatuses.map { "http_$it" } + "temporary_error").associateWith { reason ->
        Metrics.counter("payment_retries", metricTags.and("reason", reason))
    }

    init {
        Metrics.gauge("payment_provider_inflight", metricTags, providerInFlight)
        logger.info("[$accountName] Payment retry configuration: adaptive=${adaptiveTimeout != null}, attemptTimeout=${adaptiveTimeout?.timeout() ?: attemptTimeout}, responseTimeoutReserve=$responseTimeoutReserve, maxAttempts=$maxAttempts, retryableStatuses=$retryableStatuses")
        adaptiveTimeout?.let { estimator ->
            Metrics.gauge("payment_adaptive_timeout_seconds", metricTags, estimator) { it.timeout().toMillis() / 1000.0 }
            Metrics.gauge("payment_adaptive_samples", metricTags, estimator) { it.sampleCount().toDouble() }
            Metrics.gauge("payment_adaptive_censored_fraction", metricTags, estimator) { it.censoredFraction() }
        }
    }

    override fun performPaymentAsync(
        payment: PaymentJournal.Payment, paymentStartedAt: Long, deadline: Long,
    ): CompletableFuture<Unit> {
        fun attempt(number: Int, previous: Outcome?): CompletableFuture<Unit> {
            val transactionId = UUID.randomUUID()
            // Persist each submission and its result before deciding whether to retry.
            return payment.update {
                val started = now()
                it.logSubmission(true, transactionId, started, Duration.ofMillis(started - paymentStartedAt))
            }.thenCompose {
                callProvider(payment, transactionId, deadline, previous)
            }.thenCompose { outcome ->
                val recorded = payment.update {
                    it.logProcessing(outcome.success, now(), transactionId, reason = outcome.reason)
                }
                if (outcome.retryable && number < maxAttempts) {
                    recorded.thenCompose { attempt(number + 1, outcome) }
                } else recorded
            }
        }
        return attempt(1, null)
    }

    private fun callProvider(
        payment: PaymentJournal.Payment, transactionId: UUID, deadline: Long, previous: Outcome?,
    ): CompletableFuture<Outcome> {
        val retryDelayMs = previous?.retryDelayMs ?: 0L
        val providerAttemptTimeout = adaptiveTimeout?.timeout() ?: attemptTimeout
        val attemptBudget = if (providerAttemptTimeout.isZero) null else providerAttemptTimeout.plus(responseTimeoutReserve)
        val processingTimeEstimate = attemptBudget ?: if (previous == null) requestAverageProcessingTime else retryProcessingTime
        val admissionEstimate = if (adaptiveTimeout == null) processingTimeEstimate else {
            val availableMs = remainingTimeMs(deadline) - retryDelayMs - responseTimeoutReserve.toMillis()
            if (availableMs <= 0) return dropByDeadline("no time left for provider response")
            Duration.ofMillis(minOf(processingTimeEstimate.toMillis(), availableMs))
        }
        if (retryDelayMs >= remainingTimeMs(deadline) - admissionEstimate.toMillis()) {
            return dropByDeadline("before external request")
        }

        val ready = if (retryDelayMs == 0L) CompletableFuture.completedFuture(Unit) else
            CompletableFuture.supplyAsync({ Unit }, CompletableFuture.delayedExecutor(retryDelayMs, TimeUnit.MILLISECONDS))
        return ready.thenCompose {
            paymentCallAdmission.awaitCall(accountName, deadline, admissionEstimate)
        }.thenComposeAsync { allowed ->
            if (!allowed) dropByDeadline("waiting for account rate permit")
            else send(payment, transactionId, deadline, previous?.retryReason, providerAttemptTimeout)
        }
    }

    private fun send(
        payment: PaymentJournal.Payment, transactionId: UUID, deadline: Long, retryReason: String?, timeout: Duration,
    ): CompletableFuture<Outcome> {
        val remainingMs = remainingTimeMs(deadline)
        val reserveMs = if (timeout.isZero) 0L else responseTimeoutReserve.toMillis()
        val providerTimeoutMs = if (timeout.isZero) remainingMs else minOf(timeout.toMillis(), remainingMs - reserveMs)
        if (providerTimeoutMs <= 0) return dropByDeadline("no time left for provider response")

        val uri = endpoint.expand(
            serviceName, token, accountName, transactionId, payment.id, payment.amount, Duration.ofMillis(providerTimeoutMs),
        ).toUri()
        val request = HttpRequest.newBuilder(uri).POST(HttpRequest.BodyPublishers.noBody()).build()
        retryReason?.let { retryCounters.getValue(it).increment() }
        val started = System.nanoTime()
        val exchange = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
        providerInFlight.incrementAndGet()
        // Apply the deadline to the entire response, including the body. Keep the original future cancellable.
        return exchange.copy().orTimeout(providerTimeoutMs + reserveMs, TimeUnit.MILLISECONDS)
            .handle { response, failure ->
                providerInFlight.decrementAndGet()
                val cause = if (failure is CompletionException) failure.cause else failure
                val outcome = when (cause) {
                    null -> readOutcome(response)
                    is TimeoutException -> {
                        exchange.cancel(true)
                        Outcome(reason = "Unknown payment outcome: HttpTimeoutException", censored = true)
                    }
                    is IOException -> Outcome(
                        reason = "Unknown payment outcome: ${cause.javaClass.simpleName}",
                        censored = cause is HttpTimeoutException,
                    )
                    else -> throw cause
                }
                recordAttempt(outcome, System.nanoTime() - started, providerTimeoutMs)
                outcome
            }
    }

    private fun recordAttempt(outcome: Outcome, elapsedNanos: Long, providerTimeoutMs: Long) {
        val elapsedMs = TimeUnit.NANOSECONDS.toMillis(elapsedNanos).coerceAtLeast(1)
        if (outcome.success || outcome.censored) {
            val observedMs = if (outcome.providerTimedOut) minOf(elapsedMs, providerTimeoutMs) else elapsedMs
            adaptiveTimeout?.observe(observedMs, outcome.censored)
        }
        Metrics.timer("payment_attempt_duration", metricTags.and("outcome", when {
            outcome.success -> "success"
            outcome.censored -> "timeout"
            else -> "error"
        })).record(elapsedNanos, TimeUnit.NANOSECONDS)
    }

    private fun readOutcome(response: HttpResponse<String>): Outcome {
        val body = try {
            mapper.readValue(response.body(), ExternalSysResponse::class.java)
        } catch (_: JsonProcessingException) {
            null
        }
        val code = response.statusCode()
        if (code !in 200..299) {
            val confirmedTimeout = code == HttpStatus.REQUEST_TIMEOUT.value() &&
                body?.let { !it.result && it.message == "Timeout" } == true
            return Outcome(
                retryable = code in retryableStatuses &&
                    (code != HttpStatus.REQUEST_TIMEOUT.value() || confirmedTimeout),
                reason = "HTTP $code: ${body?.message ?: HttpStatus.resolve(code)?.reasonPhrase.orEmpty()}",
                retryDelayMs = retryAfterMillis(response.headers().firstValue("Retry-After").orElse(null)) ?: 0,
                retryReason = "http_$code",
                censored = confirmedTimeout,
                providerTimedOut = confirmedTimeout,
            )
        }
        if (body == null) return Outcome(reason = "Invalid payment provider response")
        return Outcome(success = body.result, retryable = !body.result && body.message == "Temporary error", reason = body.message, retryReason = "temporary_error")
    }

    private fun retryAfterMillis(value: String?): Long? {
        if (value == null) return null
        val trimmed = value.trim()
        if (trimmed.matches(Regex("[0-9]+"))) {
            val seconds = trimmed.toLongOrNull() ?: return Long.MAX_VALUE
            return TimeUnit.SECONDS.toMillis(seconds)
        }
        return try {
            (ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().toEpochMilli() - now())
                .coerceAtLeast(0)
        } catch (_: DateTimeParseException) {
            null
        }
    }

    private fun remainingTimeMs(deadline: Long): Long = deadline - now()

    private fun dropByDeadline(reason: String): CompletableFuture<Outcome> {
        deadlineDropped.increment()
        return CompletableFuture.completedFuture(Outcome(reason = "Deadline would be missed: $reason"))
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    private data class Outcome(
        val success: Boolean = false,
        val retryable: Boolean = false,
        val reason: String? = null,
        val retryDelayMs: Long = 0,
        val retryReason: String? = null,
        val censored: Boolean = false,
        val providerTimedOut: Boolean = false,
    )
}

fun now() = System.currentTimeMillis()
