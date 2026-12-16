package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.util.UUID

@Service
class OrderPayer(
    private val journal: PaymentJournal,
    private val paymentService: PaymentService,
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val payments = SupervisorJob()
    private val scope = CoroutineScope(payments + Dispatchers.Default + CoroutineName("payment"))

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long, onFinished: () -> Unit): Long {
        val createdAt = System.currentTimeMillis()
        scope.launch {
            try {
                val payment = journal.create(paymentId, orderId, amount)
                paymentService.submitPaymentRequest(payment, createdAt, deadline)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Payment {} failed for order {}", paymentId, orderId, e)
            }
        }.invokeOnCompletion { onFinished() }
        return createdAt
    }

    @PreDestroy
    fun close() {
        payments.complete()
        runBlocking {
            withTimeoutOrNull(30_000) { payments.join() } ?: payments.cancel()
        }
    }
}
