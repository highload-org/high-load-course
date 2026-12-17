package ru.quipy.common.utils

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.TimeSource

class RequestQueueTimeoutException : RuntimeException("Payment queue timed out")

class MiroRequestQueue(
    parallelRequests: Int,
    rateLimitPerSec: Int,
    preparationParallelism: Int = 16,
) {
    init {
        require(rateLimitPerSec > 0)
        require(preparationParallelism > 0)
    }

    private val pending = Mutex()
    private val slots = Semaphore(parallelRequests)
    private val preparations = Semaphore(minOf(preparationParallelism, parallelRequests))
    private val interval = ((1_000_000_000L + rateLimitPerSec - 1) / rateLimitPerSec).nanoseconds
    private var lastSubmission: TimeSource.Monotonic.ValueTimeMark? = null

    inner class Slot internal constructor(private val expiresAt: TimeSource.Monotonic.ValueTimeMark) : AutoCloseable {
        private val closed = AtomicBoolean()
        private val started = AtomicBoolean()
        private val preparationHeld = AtomicBoolean(true)
        private val requestHeld = AtomicBoolean()

        internal fun markRequestAcquired() { requestHeld.set(true) }

        suspend fun start(action: () -> Unit) {
            check(!closed.get()) { "Queue slot is closed" }
            check(started.compareAndSet(false, true)) { "Request already started" }
            var launched = false
            try {
                withTimeoutOrNull(-expiresAt.elapsedNow()) {
                    pending.lock()
                    try {
                        waitForInterval()
                        currentCoroutineContext().ensureActive()
                        action()
                        launched = true
                        lastSubmission = TimeSource.Monotonic.markNow()
                    } finally { pending.unlock() }
                }
                // Once sent, a timeout racing the return must not request a duplicate payment.
                if (!launched) throw RequestQueueTimeoutException()
            } catch (e: Throwable) {
                close()
                throw e
            } finally { releasePreparation() }
        }

        private fun releasePreparation() {
            if (preparationHeld.compareAndSet(true, false)) preparations.release()
        }

        override fun close() {
            if (!closed.compareAndSet(false, true)) return
            releasePreparation()
            if (requestHeld.compareAndSet(true, false)) slots.release()
        }
    }

    suspend fun acquire(timeout: Duration, beforeSend: suspend () -> Unit): Slot? {
        val expiresAt = TimeSource.Monotonic.markNow() + timeout
        var owned: Slot? = null
        var transferred = false
        try {
            val acquired = withTimeoutOrNull(timeout) {
                preparations.acquire()
                val slot = Slot(expiresAt).also { owned = it }
                slots.acquire()
                slot.markRequestAcquired()
                beforeSend()
                slot
            } ?: return null
            transferred = true
            return acquired
        } finally {
            if (!transferred) owned?.close()
        }
    }

    private suspend fun waitForInterval() {
        val previous = lastSubmission ?: return
        while (true) {
            currentCoroutineContext().ensureActive()
            val remaining = interval - previous.elapsedNow()
            if (remaining <= Duration.ZERO) return
            delay(remaining.inWholeMilliseconds)
        }
    }
}
