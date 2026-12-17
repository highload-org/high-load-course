package ru.quipy.payments.logic

import org.slf4j.LoggerFactory
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.config.PaymentDispatchers
import java.util.*


@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val dispatchers: PaymentDispatchers,
) : PaymentService {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentSystemImpl::class.java)
    }

    private val backgroundJob = SupervisorJob()
    private val paymentScope = CoroutineScope(backgroundJob + Dispatchers.Default)

    override suspend fun submitPaymentRequest(orderId: UUID, paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val writes = PaymentEventWrites(paymentId, paymentScope, dispatchers.eventStore)
        writes.enqueue {
            paymentESService.create { it.create(paymentId, orderId, amount) }
        }
        val submitted = CompletableDeferred<Unit>()
        val task = paymentScope.launch {
            try {
                paymentAccounts.first().performPaymentAsync(paymentId, amount, paymentStartedAt, deadline, writes) {
                    submitted.complete(Unit)
                }
            } catch (e: CancellationException) {
                submitted.completeExceptionally(e)
                throw e
            } catch (e: Exception) {
                if (!submitted.completeExceptionally(e)) {
                    logger.error("Failed to finish accepted payment $paymentId", e)
                }
            }
        }
        task.invokeOnCompletion { error ->
            if (error != null) submitted.completeExceptionally(error)
        }
        try {
            submitted.await()
        } catch (e: CancellationException) {
            task.cancel()
            throw e
        }
    }

    @PreDestroy
    fun stopPayments() {
        runBlocking {
            if (withTimeoutOrNull(5000) { backgroundJob.cancelAndJoin(); true } == null) {
                logger.warn("Payment tasks did not stop within 5 seconds")
            }
        }
    }
}
