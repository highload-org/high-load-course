package ru.quipy.payments.logic

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.UUID

/** Ordered writes for one payment, independent of its HTTP exchange. */
class PaymentEventWrites(
    private val paymentId: UUID,
    private val scope: CoroutineScope,
    private val dispatcher: CoroutineDispatcher,
) {
    private var lastWrite: Job? = null

    @Synchronized
    fun enqueue(write: () -> Unit) {
        val previous = lastWrite
        lastWrite = scope.launch {
            previous?.join()
            try {
                withContext(dispatcher) { write() }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Background database write failed for payment $paymentId", e)
            }
        }
    }

    companion object {
        private val logger = LoggerFactory.getLogger(PaymentEventWrites::class.java)
    }
}
