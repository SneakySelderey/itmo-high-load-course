package ru.quipy.payments.logic

import io.micrometer.core.instrument.Metrics
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

class TooManyRequestsException(val retryAfter: Long) : RuntimeException()

@Service
class OrderPayer {

    companion object {
        internal val paymentExecutor = Executors.newFixedThreadPool(16, NamedThreadFactory("payment"))
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var accounts: List<PaymentExternalSystemAdapter>

    private val account by lazy { accounts.first().properties() }

    private val worstProcessingMillis by lazy { 2 * account.averageProcessingTime.toMillis() }

    private val throughputPerSec by lazy {
        minOf(account.rateLimitPerSec.toDouble(), account.parallelRequests * 1000.0 / worstProcessingMillis)
    }

    private val inFlight by lazy {
        minOf(account.parallelRequests.toLong(), account.rateLimitPerSec * account.averageProcessingTime.toMillis() / 1000).toInt().coerceAtLeast(1)
    }

    private val retryAfterMillis by lazy {
        ceil(1000.0 / minOf(account.rateLimitPerSec.toDouble(), account.parallelRequests * 1000.0 / account.averageProcessingTime.toMillis())).toLong()
    }

    private val paymentsInProgress = AtomicInteger(0).also { Metrics.gauge("payments_in_progress", it) }

    private val accepted = Metrics.counter("payment_requests", "stage", "accepted")
    private val rejected = Metrics.counter("payment_requests", "stage", "rejected")
    private val finished = Metrics.counter("payment_requests", "stage", "finished")

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        if (!takePlaceIfInTime(deadline)) {
            rejected.increment()
            throw TooManyRequestsException(System.currentTimeMillis() + retryAfterMillis)
        }
        accepted.increment()

        val createdAt = System.currentTimeMillis()
        CompletableFuture.runAsync({
            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
        }, paymentExecutor).thenCompose {
            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }.whenComplete { _, error ->
            if (error != null) logger.error("Payment $paymentId failed", error)
            paymentsInProgress.decrementAndGet()
            finished.increment()
        }
        return createdAt
    }

    private fun takePlaceIfInTime(deadline: Long): Boolean {
        while (true) {
            val inProgress = paymentsInProgress.get()
            val waiting = maxOf(0, inProgress + 1 - inFlight)
            val waitMillis = (waiting * 1000 / throughputPerSec).toLong()
            if (System.currentTimeMillis() + waitMillis + worstProcessingMillis > deadline) return false
            if (paymentsInProgress.compareAndSet(inProgress, inProgress + 1)) return true
        }
    }
}
