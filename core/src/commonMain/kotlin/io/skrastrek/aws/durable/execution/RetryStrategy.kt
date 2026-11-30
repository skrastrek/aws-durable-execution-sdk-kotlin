package io.skrastrek.aws.durable.execution

import kotlin.math.pow
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** Decides whether a failed step attempt is retried. Returns the delay before the next attempt, or `null` to fail the step. */
fun interface RetryStrategy {
    fun delayBeforeNextAttempt(
        error: Throwable,
        attempt: Int,
    ): Duration?

    companion object {
        /** 6 attempts, 5s initial delay, 2x backoff, 60s max delay, full jitter. */
        val Default = exponentialBackoff()

        val None = RetryStrategy { _, _ -> null }

        fun exponentialBackoff(
            maxAttempts: Int = 6,
            initialDelay: Duration = 5.seconds,
            maxDelay: Duration = 60.seconds,
            backoffRate: Double = 2.0,
            jitter: Jitter = Jitter.FULL,
            retryIf: (Throwable) -> Boolean = { true },
        ) = RetryStrategy { error, attempt ->
            if (attempt >= maxAttempts || !retryIf(error)) {
                null
            } else {
                val delay = minOf(initialDelay * backoffRate.pow(attempt - 1), maxDelay)
                when (jitter) {
                    Jitter.NONE -> delay
                    Jitter.FULL -> delay * Random.nextDouble()
                }
            }
        }
    }
}

enum class Jitter { NONE, FULL }

/** Decides whether [DurableContext.waitForCondition] checks again. Returns the delay before the next check, or `null` when done. */
fun interface WaitStrategy<S> {
    fun delayBeforeNextCheck(
        state: S,
        attempt: Int,
    ): Duration?
}
