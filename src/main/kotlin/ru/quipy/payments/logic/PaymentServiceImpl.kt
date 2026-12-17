package ru.quipy.payments.logic

import java.util.*

class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>,
    private val accountProperties: List<PaymentAccountProperties>,
) : PaymentService {
    override suspend fun submitPaymentRequest(paymentId: UUID, amount: Int, transactionId: UUID, deadline: Long): PaymentResult =
        paymentAccounts.single().performPaymentAsync(paymentId, amount, transactionId, deadline)

    override fun executionProperties(): PaymentAccountProperties {
        return accountProperties.single()
    }
}