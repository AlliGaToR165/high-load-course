package ru.quipy.payments.logic

import org.springframework.stereotype.Service

@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) : PaymentService {
    override suspend fun submitPaymentRequest(payment: PaymentJournal.Payment, paymentStartedAt: Long, deadline: Long) {
        for (account in paymentAccounts) {
            account.performPaymentAsync(payment, paymentStartedAt, deadline)
        }
    }
}
