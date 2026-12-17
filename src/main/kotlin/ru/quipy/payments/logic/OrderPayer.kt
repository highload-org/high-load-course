package ru.quipy.payments.logic

import kotlinx.coroutines.withContext
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.config.PaymentDispatchers
import java.util.*

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var dispatchers: PaymentDispatchers

    suspend fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        if (deadline <= createdAt) {
            throw RetryablePaymentException("Payment deadline has expired")
        }

        val createdEvent = withContext(dispatchers.eventStore) {
            paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
        }
        logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
        paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        return createdAt
    }
}
