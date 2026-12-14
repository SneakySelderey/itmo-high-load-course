package ru.quipy.payments.logic

import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.future.await
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

internal class PaymentAttemptLatency(private val account: String) {
    private enum class Outcome(val tag: String) {
        RESPONSE("response"),
        HTTP_ERROR("http_error"),
        PROVIDER_TIMEOUT("provider_timeout"),
        CLIENT_TIMEOUT("client_timeout"),
        IO_ERROR("io_error"),
    }

    private val timers = ConcurrentHashMap<Outcome, Timer>()

    suspend fun send(client: HttpClient, request: HttpRequest): HttpResponse<String> {
        val sample = Timer.start(Metrics.globalRegistry)
        var outcome = Outcome.IO_ERROR
        try {
            val response = client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
            outcome = when (response.statusCode()) {
                408 -> Outcome.PROVIDER_TIMEOUT
                in 200..299 -> Outcome.RESPONSE
                else -> Outcome.HTTP_ERROR
            }
            return response
        } catch (e: HttpTimeoutException) {
            outcome = Outcome.CLIENT_TIMEOUT
            throw e
        } finally {
            val timer = timers.computeIfAbsent(outcome) {
                Timer.builder("payment_attempt_duration")
                    .description("HTTP duration of one payment attempt")
                    .tags("account", account, "outcome", outcome.tag)
                    .publishPercentiles(0.5, 0.85, 0.90, 0.95, 0.99)
                    .distributionStatisticExpiry(Duration.ofMinutes(5))
                    .register(Metrics.globalRegistry)
            }
            sample.stop(timer)
        }
    }
}
