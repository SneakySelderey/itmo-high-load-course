package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Metrics
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.util.concurrent.CompletableFuture
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        private const val TIMEOUT_RESPONSE_GRACE_MILLIS = 200L

        private val client = HttpClient.newHttpClient()
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), Duration.ofSeconds(1))
    private val parallelRequestsLimiter = Semaphore(parallelRequests, true)

    private val outgoing = Metrics.counter("payment_requests", "stage", "outgoing")
    private val retries = Metrics.counter("payment_retries", "account", accountName)
    private val timeouts = Metrics.counter("payment_attempt_timeouts", "account", accountName)
    private val attemptTimeoutMillis = 2 * requestAverageProcessingTime.toMillis()

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int): CompletableFuture<Boolean> {
        val acquireTimeout = deadline - now() - requestAverageProcessingTime.toMillis()
        val acquired = acquireTimeout > 0 && parallelRequestsLimiter.tryAcquire(acquireTimeout, TimeUnit.MILLISECONDS)

        val transactionId: UUID
        var pending: CompletableFuture<HttpResponse<String>>? = null
        try {
            while (true) {
                if (!acquired || now() + requestAverageProcessingTime.toMillis() >= deadline) {
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), null, reason = "Deadline exceeded")
                    }
                    logger.warn("[$accountName] Deadline exceeded for payment $paymentId")

                    return CompletableFuture.completedFuture(false)
                }

                if (rateLimiter.tick()) break

                Thread.sleep(10L)
            }

            logger.warn("[$accountName] Submitting payment request for payment $paymentId")
            transactionId = UUID.randomUUID()

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

            try {
                val timeoutMillis = minOf(attemptTimeoutMillis, deadline - now() - TIMEOUT_RESPONSE_GRACE_MILLIS)
                if (timeoutMillis <= 0) {
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded")
                    }
                    return CompletableFuture.completedFuture(false)
                }

                val providerTimeout = Duration.ofMillis(timeoutMillis)
                val url = "http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$providerTimeout"
                val request = HttpRequest.newBuilder(URI.create(url))
                    .timeout(providerTimeout.plusMillis(TIMEOUT_RESPONSE_GRACE_MILLIS))
                    .POST(HttpRequest.BodyPublishers.noBody()).build()

                outgoing.increment()
                if (attempt > 1) retries.increment()
                pending = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            } catch (e: Exception) {
                logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = e.message)
                }
                return CompletableFuture.completedFuture(false)
            }
        } finally {
            if (acquired && pending == null) parallelRequestsLimiter.release()
        }

        return checkNotNull(pending).whenComplete { _, _ -> parallelRequestsLimiter.release() }.handleAsync({ response, error ->
            val body = when {
                response?.statusCode() == 408 -> {
                    timeouts.increment()
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "Provider timeout.")
                }

                error != null -> {
                    val cause = error.cause ?: error
                    val reason = if (cause is HttpTimeoutException) {
                        timeouts.increment()
                        logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", cause)
                        "Request timeout."
                    } else {
                        logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", cause)
                        cause.message
                    }
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, reason)
                }

                else -> {
                    val responseBody = response.body()
                    try {
                        mapper.readValue(responseBody, ExternalSysResponse::class.java)
                    } catch (e: Exception) {
                        logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}", e)
                        ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                    }
                }
            }

            paymentESService.update(paymentId) {
                it.logProcessing(body.result, now(), transactionId, reason = body.message)
            }
            body.result
        }, OrderPayer.paymentExecutor)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun properties() = properties

}

public fun now() = System.currentTimeMillis()
