package ru.quipy.payments.logic

import org.springframework.stereotype.Service
import java.util.concurrent.CompletableFuture

@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) : PaymentService {
    override fun submitPaymentRequest(payment: PaymentJournal.Payment, paymentStartedAt: Long, deadline: Long) =
        paymentAccounts.fold(CompletableFuture.completedFuture(Unit)) { previous, account ->
            previous.thenCompose { account.performPaymentAsync(payment, paymentStartedAt, deadline) }
        }
}
