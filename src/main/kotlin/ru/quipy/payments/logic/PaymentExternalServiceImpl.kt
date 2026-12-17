package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Gauge
import kotlinx.coroutines.delay
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.resume


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
        private const val MAX_ATTEMPTS = 3
        private const val RETRY_DELAY_MILLIS = 100L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val rateMutex = Mutex()
    private val recentAttempts = ArrayDeque<Long>(rateLimitPerSec)
    private val parallelLimiter = Semaphore(parallelRequests)
    private val client = HttpClient.newHttpClient()
    private val processingMillis = requestAverageProcessingTime.toMillis().coerceAtLeast(1L)
    private val httpInFlight = AtomicInteger()

    init {
        Gauge.builder("online_shop_payment_provider_in_flight", httpInFlight) { it.get().toDouble() }
            .tag("account", accountName)
            .description("Provider HTTP futures still awaiting completion")
            .register(meterRegistry)
    }

    private fun remainingWaitMillis(deadline: Long): Long = deadline - now() - processingMillis

    private data class AttemptResult(
        val success: Boolean,
        val retryable: Boolean,
        val reason: String?,
    )

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, transactionId: UUID, deadline: Long): PaymentResult {
        var result: AttemptResult? = null
        var failureReason = "payment deadline exceeded before sending"

        for (attempt in 1..MAX_ATTEMPTS) {
            val waitForParallel = remainingWaitMillis(deadline)
            if (waitForParallel <= 0) break

            var acquired = false
            try {
                val parallelPermit = withTimeoutOrNull(waitForParallel) {
                    parallelLimiter.acquire()
                    acquired = true
                    true
                }
                if (parallelPermit == null) {
                    failureReason = "no parallel request permission received before deadline"
                    break
                }

                val httpResult = startWhenAllowed(deadline) {
                    startPaymentRequest(paymentId, amount, transactionId, deadline)
                }
                if (httpResult == null) {
                    failureReason = "no rate limit permission received before deadline"
                    break
                }
                result = awaitPaymentResponse(httpResult, paymentId)
            } finally {
                if (acquired) parallelLimiter.release()
            }

            if (result.success || !result.retryable || attempt == MAX_ATTEMPTS) break
            if (now() + RETRY_DELAY_MILLIS + processingMillis >= deadline) break

            delay(RETRY_DELAY_MILLIS)
        }

        if (result == null) {
            logger.debug("[$accountName] payment $paymentId was not sent: $failureReason")
            return PaymentResult(false, failureReason, sent = false)
        }

        return PaymentResult(result.success, result.reason)
    }

    private suspend fun <T> startWhenAllowed(deadline: Long, start: () -> T): T? = rateMutex.withLock {
        while (remainingWaitMillis(deadline) > 0) {
            val nowNanos = System.nanoTime()
            val windowNanos = 1_000_000_000L
            while (recentAttempts.isNotEmpty() && nowNanos - recentAttempts.first >= windowNanos) {
                recentAttempts.removeFirst()
            }
            if (recentAttempts.size < rateLimitPerSec) {
                recentAttempts.addLast(nowNanos)
                return@withLock start()
            }
            val waitNanos = windowNanos - (nowNanos - recentAttempts.first)
            delay(minOf(remainingWaitMillis(deadline), (waitNanos + 999_999) / 1_000_000))
        }
        null
    }

    private fun startPaymentRequest(
        paymentId: UUID,
        amount: Int,
        transactionId: UUID,
        deadline: Long,
    ): CompletableFuture<HttpResponse<String>> {
        logger.debug("[$accountName] Submitting payment request for payment $paymentId")

        val request = HttpRequest.newBuilder()
            .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"))
            .timeout(Duration.ofMillis((deadline - now()).coerceAtLeast(1L)))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        meterRegistry.counter(
            "online_shop_payments",
            "stage", "outgoing",
            "account", accountName,
            "outcome", "none"
        ).increment()
        val future = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
        httpInFlight.incrementAndGet()
        future.whenComplete { _, _ ->
            httpInFlight.decrementAndGet()
        }
        return future
    }

    private suspend fun awaitPaymentResponse(
        future: CompletableFuture<HttpResponse<String>>,
        paymentId: UUID,
    ): AttemptResult = suspendCancellableCoroutine { continuation ->
        continuation.invokeOnCancellation { future.cancel(true) }
        future.whenComplete { response, failure ->
            val result = if (failure != null) {
                AttemptResult(false, true, failure.message)
            } else {
                parseResponse(response, paymentId)
            }
            if (continuation.isActive) continuation.resume(result)
        }
    }

    private fun parseResponse(response: HttpResponse<String>, paymentId: UUID): AttemptResult {
        val status = response.statusCode()
        if (status == 408 || status == 429 || status >= 500) {
            return AttemptResult(false, true, "HTTP $status")
        }

        val body = try {
            mapper.readValue(response.body(), ExternalSysResponse::class.java)
        } catch (exception: Exception) {
            logger.error("[$accountName] Invalid response for payment $paymentId: HTTP $status", exception)
            return AttemptResult(false, false, "Invalid provider response")
        }

        val success = status in 200..299 && body.result
        return AttemptResult(success, false, body.message)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
