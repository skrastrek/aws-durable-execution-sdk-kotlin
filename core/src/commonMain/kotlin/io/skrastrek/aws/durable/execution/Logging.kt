package io.skrastrek.aws.durable.execution

import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.oshai.kotlinlogging.Level
import kotlin.jvm.JvmOverloads

/** The kotlin-logging logger every [DurableLogger] writes through; configure its output in your logging setup. */
const val DURABLE_LOGGER_NAME = "io.skrastrek.aws.durable.execution.DurableLogger"

/**
 * Logs through [kotlin-logging](https://github.com/oshai/kotlin-logging), so the application's logging setup decides
 * the format. Each event carries `executionArn`, `requestId` and, inside a step, `operationId`, `operationName` and
 * `attempt` as its payload.
 *
 * Drops events while replaying, unless the execution runs with `logDuringReplay`.
 */
class DurableLogger internal constructor(
    private val execution: Execution,
    private val operationId: String?,
    private val operationName: String?,
    private val attempt: Int?,
) {
    fun info(message: String) = log(Level.INFO, message, null)

    @JvmOverloads
    fun warn(
        message: String,
        error: Throwable? = null,
    ) = log(Level.WARN, message, error)

    @JvmOverloads
    fun error(
        message: String,
        error: Throwable? = null,
    ) = log(Level.ERROR, message, error)

    private fun log(
        level: Level,
        message: String,
        error: Throwable?,
    ) {
        if (execution.replaying && !execution.logDuringReplay) return
        // Looked up per event, not held: an application may configure kotlin-logging after this class loads.
        KotlinLogging.logger(DURABLE_LOGGER_NAME).at(level) {
            this.message = message
            cause = error
            payload =
                buildMap {
                    put("executionArn", execution.arn)
                    execution.requestId?.let { put("requestId", it) }
                    operationId?.let { put("operationId", it) }
                    operationName?.let { put("operationName", it) }
                    attempt?.let { put("attempt", it) }
                }
        }
    }
}
