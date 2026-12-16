package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Phaser
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

@Service
class OrderPayer(
    private val journal: PaymentJournal,
    private val paymentService: PaymentService,
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val payments = Phaser(1)

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long, onFinished: () -> Unit): Long {
        val createdAt = System.currentTimeMillis()
        check(payments.register() >= 0) { "Payment processing has stopped" }
        CompletableFuture.completedFuture(Unit)
            .thenComposeAsync { journal.create(paymentId, orderId, amount) }
            .thenCompose { paymentService.submitPaymentRequest(it, createdAt, deadline) }
            .whenComplete { _, failure ->
                try {
                    if (failure != null) logger.error("Payment $paymentId failed for order $orderId", failure)
                    onFinished()
                } finally {
                    payments.arriveAndDeregister()
                }
            }
        return createdAt
    }

    @PreDestroy
    fun close() {
        val phase = payments.arriveAndDeregister()
        try {
            payments.awaitAdvanceInterruptibly(phase, 30, TimeUnit.SECONDS)
        } catch (_: TimeoutException) {
            logger.warn("Shutting down with {} unfinished payments", payments.registeredParties)
        }
    }
}
