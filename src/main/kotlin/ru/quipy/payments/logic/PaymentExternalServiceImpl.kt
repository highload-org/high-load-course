package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.MiroRequestQueue
import ru.quipy.common.utils.RequestQueueTimeoutException
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import kotlin.time.toKotlinDuration


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val eventStoreDispatcher: CoroutineDispatcher,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        private val client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build()
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val queue = MiroRequestQueue(parallelRequests, rateLimitPerSec)

    override suspend fun performPaymentAsync(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
        onSubmitted: () -> Unit,
    ) {
        var accepted = false
        var lastSubmission: UUID? = null
        while (true) {
            try {
                val queueTimeout = Duration.ofMillis(deadline)
                    .minusMillis(now())
                    .minus(requestAverageProcessingTime)
                    .minusSeconds(1)
                    .toKotlinDuration()

                val transactionId = UUID.randomUUID()
                val slot = queue.acquire(queueTimeout) {
                    recordSubmission(paymentId, paymentStartedAt, transactionId)
                    lastSubmission = transactionId
                } ?: throw RetryablePaymentException("Payment queue timed out")

                slot.use {
                    if (!accepted) {
                        onSubmitted() // The caller can return its DTO as soon as submission is committed.
                        accepted = true
                    }
                    submitPayment(paymentId, amount, transactionId, deadline, slot::start)
                }
                return
            } catch (e: RetryablePaymentException) {
                if (!accepted) throw e
                // The API has already acknowledged this payment; the tester can no longer retry it for us.
                if (deadline - now() <= requestAverageProcessingTime.toMillis() + 1000) {
                    recordFailure(paymentId, checkNotNull(lastSubmission), e)
                    return
                }
                delay(1000)
            }
        }
    }

    private suspend fun recordSubmission(paymentId: UUID, paymentStartedAt: Long, transactionId: UUID) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        withContext(eventStoreDispatcher) {
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")
    }

    private suspend fun submitPayment(
        paymentId: UUID, amount: Int, transactionId: UUID, deadline: Long,
        startRequest: suspend (() -> Unit) -> Unit,
    ) {
        val remainingMillis = deadline - now()
        if (remainingMillis <= 0) throw RetryablePaymentException("Payment deadline has expired")
        val requestTimeout = Duration.ofMillis((remainingMillis - 100).coerceAtLeast(1))

        val result = try {
            val request = HttpRequest.newBuilder()
                .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$requestTimeout"))
                .timeout(Duration.ofMillis(remainingMillis))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()

            var future: CompletableFuture<HttpResponse<String>>? = null
            val response = try {
                // Also bound body reading: the JDK request timer can stop after receiving headers.
                withTimeoutOrNull(remainingMillis) {
                    startRequest { future = client.sendAsync(request, HttpResponse.BodyHandlers.ofString()) }
                    checkNotNull(future).await()
                } ?: throw HttpTimeoutException("Payment request deadline exceeded")
            } finally { future?.cancel(true) }
            if (response.statusCode() == 408) {
                throw RetryablePaymentException("Payment provider timed out. Try again later!")
            }
            val responseBody = response.body()
            try {
                mapper.readValue(responseBody, ExternalSysResponse::class.java)
            } catch (e: Exception) {
                logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}, reason: $responseBody", e)
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
            }
        } catch (_: RequestQueueTimeoutException) {
            throw RetryablePaymentException("Payment queue timed out")
        } catch (e: CancellationException) {
            throw e
        } catch (e: RetryablePaymentException) {
            throw e
        } catch (e: Exception) {
            recordFailure(paymentId, transactionId, e)
            return
        }

        if (!result.result && result.message == "Temporary error") {
            throw RetryablePaymentException("Temporary error. Try again later!")
        }

        logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.result}, message: ${result.message}")
        withContext(eventStoreDispatcher) {
            paymentESService.update(paymentId) {
                it.logProcessing(result.result, now(), transactionId, reason = result.message)
            }
        }
    }

    private suspend fun recordFailure(paymentId: UUID, transactionId: UUID, e: Exception) {
        val reason = if (e is HttpTimeoutException) {
            logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
            "Request timeout."
        } else {
            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
            e.message
        }
        withContext(eventStoreDispatcher) {
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = reason)
            }
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
