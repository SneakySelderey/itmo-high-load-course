package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Metrics
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrl
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpTimeoutException
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.*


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

        private val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build()
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val latency = PaymentAttemptLatency(accountName)

    private var nextSendNanos = System.nanoTime()

    @Synchronized
    private fun reserveSendDelayMillis(latestSend: Long): Long? {
        val current = System.nanoTime()
        val waitNanos = (nextSendNanos - current).coerceAtLeast(0)
        val waitMillis = (waitNanos + 999_999) / 1_000_000
        if (now() + waitMillis >= latestSend) return null
        nextSendNanos = current + waitNanos + (1_000_000_000L + rateLimitPerSec - 1) / rateLimitPerSec
        return waitMillis
    }

    private val parallelRequestsLimiter = Semaphore(parallelRequests)

    private val outgoing = Metrics.counter("payment_requests", "stage", "outgoing")
    private val retries = Metrics.counter("payment_retries", "account", accountName)
    private val timeouts = Metrics.counter("payment_attempt_timeouts", "account", accountName)
    private val attemptTimeoutMillis = 2 * requestAverageProcessingTime.toMillis()
    
    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int): Boolean {
        val acquireTimeout = deadline - now() - requestAverageProcessingTime.toMillis()
        var acquired = false
        try {
            withTimeoutOrNull(acquireTimeout) {
                parallelRequestsLimiter.acquire()
                acquired = true
            }
            val latestSend = deadline - requestAverageProcessingTime.toMillis()
            val waitMillis = if (acquired) reserveSendDelayMillis(latestSend) else null
            if (waitMillis == null) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), null, reason = "Deadline exceeded")
                }
                return false
            }
            delay(waitMillis)

            logger.trace("[$accountName] Submitting payment request for payment $paymentId")

            val transactionId = UUID.randomUUID()

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.trace("[$accountName] Submit: $paymentId , txId: $transactionId")

            try {
                val timeoutMillis = minOf(attemptTimeoutMillis, deadline - now() - TIMEOUT_RESPONSE_GRACE_MILLIS)
                if (timeoutMillis <= 0) {
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded")
                    }
                    return false
                }
                val providerTimeout = Duration.ofMillis(timeoutMillis)
                val url = "http://$paymentProviderHostPort/external/process".toHttpUrl().newBuilder()
                    .addQueryParameter("serviceName", serviceName).addQueryParameter("token", token)
                    .addQueryParameter("accountName", accountName).addQueryParameter("transactionId", transactionId.toString())
                    .addQueryParameter("paymentId", paymentId.toString()).addQueryParameter("amount", amount.toString())
                    .addQueryParameter("timeout", providerTimeout.toString()).build()
                val request = HttpRequest.newBuilder(url.toUri())
                    .timeout(providerTimeout.plusMillis(TIMEOUT_RESPONSE_GRACE_MILLIS))
                    .POST(HttpRequest.BodyPublishers.noBody()).build()

                outgoing.increment()
                if (attempt > 1) retries.increment()

                latency.send(client, request).let { response ->
                    if (response.statusCode() == 408) {
                        timeouts.increment()
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = "Provider timeout.")
                        }
                        return false
                    }
                    val responseBody = response.body()
                    val body = try {
                        mapper.readValue(responseBody, ExternalSysResponse::class.java)
                    } catch (e: Exception) {
                        logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}", e)
                        ExternalSysResponse(transactionId.toString(), paymentId.toString(),false, e.message)
                    }

                    logger.trace("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

                    // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
                    // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
                    paymentESService.update(paymentId) {
                        it.logProcessing(body.result, now(), transactionId, reason = body.message)
                    }
                    return body.result
                }
            } catch (e: Exception) {
                when (e) {
                    is CancellationException -> throw e
                    is HttpTimeoutException -> {
                        timeouts.increment()
                        logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                        }
                    }

                    else -> {
                        logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                        paymentESService.update(paymentId) {
                            it.logProcessing(false, now(), transactionId, reason = e.message)
                        }
                    }
                }
            }
            return false
        } finally {
            if (acquired) parallelRequestsLimiter.release()
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun properties() = properties

}

public fun now() = System.currentTimeMillis()