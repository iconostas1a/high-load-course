package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import ru.quipy.payments.api.PaymentCreatedEvent
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var databaseWork: PaymentDatabaseWork

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    private val account by lazy { paymentService.executionProperties() }

    private val processingMillis by lazy {
        account.averageProcessingTime.toMillis().coerceAtLeast(1L)
    }

    private val throughputPerSecond by lazy {
        minOf(
            account.rateLimitPerSec.toDouble(),
            account.parallelRequests * 1_000.0 / processingMillis,
        ).coerceAtLeast(1.0)
    }
    private val maxConcurrentRequests by lazy { account.parallelRequests.coerceAtLeast(1) }

    private val paymentsInProgress = AtomicInteger(0)

    private val paymentScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()

        if (!reservePlaceBefore(deadline)) {
            throw ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Payment cannot be completed before deadline")
        }

        paymentScope.launch {
            try {
                val transactionId = UUID.randomUUID()
                val submissionStartedAt = now()
                val spentInQueue = Duration.ofMillis(submissionStartedAt - createdAt)
                databaseWork.prepare(
                    paymentId,
                    PaymentCreatedEvent(paymentId, orderId, amount),
                    PaymentSubmittedEvent(paymentId, true, orderId, transactionId, submissionStartedAt, spentInQueue),
                )
                val result = paymentService.submitPaymentRequest(paymentId, amount, transactionId, deadline)
                databaseWork.complete(
                    paymentId,
                    PaymentProcessedEvent(
                        paymentId, result.success, orderId, submissionStartedAt, now(), amount,
                        transactionId, result.reason, spentInQueue,
                    ),
                )
                meterRegistry.counter(
                    "online_shop_payments",
                    "stage", "completed",
                    "account", account.accountName,
                    "outcome", result.outcome,
                ).increment()
            } catch (exception: CancellationException) {
                throw exception
            } catch (exception: Exception) {
                logger.error("Payment $paymentId processing failed", exception)
            } finally {
                paymentsInProgress.decrementAndGet()
            }
        }
        return createdAt
    }

    private fun reservePlaceBefore(deadline: Long): Boolean {
        while (true) {
            val inProgress = paymentsInProgress.get()
            val waiting = maxOf(0, inProgress + 1 - maxConcurrentRequests)
            val waitMillis = ceil(waiting * 1_000.0 / throughputPerSecond).toLong()
            val remainingMillis = deadline - System.currentTimeMillis()

            if (waitMillis + processingMillis > remainingMillis) {
                return false
            }

            if (paymentsInProgress.compareAndSet(inProgress, inProgress + 1)) {
                return true
            }
        }
    }
}
