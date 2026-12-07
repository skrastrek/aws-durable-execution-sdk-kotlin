package io.skrastrek.aws.durable.execution

import io.github.oshai.kotlinlogging.KLoggingEventBuilder
import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.oshai.kotlinlogging.Level
import kotlin.jvm.JvmOverloads

/** The kotlin-logging logger every [DurableLogger] writes through unless [DurableLogger.named]. */
const val DURABLE_LOGGER_NAME = "io.skrastrek.aws.durable.execution.DurableLogger"

/**
 * Logs through [kotlin-logging](https://github.com/oshai/kotlin-logging), so the application's logging setup decides
 * the format. Each event carries `executionArn`, `requestId` and, inside a step, `operationId`, `operationName` and
 * `attempt` as its payload, on top of any payload the caller gives [at].
 *
 * Drops events while replaying, unless the execution runs with `logDuringReplay`.
 */
class DurableLogger internal constructor(
    private val execution: Execution,
    private val operationId: String?,
    private val operationName: String?,
    private val attempt: Int?,
    val name: String = DURABLE_LOGGER_NAME,
) {
    /** This logger under another kotlin-logging name, such as the calling class's, to set its level apart. */
    fun named(name: String) = DurableLogger(execution, operationId, operationName, attempt, name)

    fun trace(message: String) = at(Level.TRACE) { this.message = message }

    fun trace(message: () -> String) = at(Level.TRACE) { this.message = message() }

    fun debug(message: String) = at(Level.DEBUG) { this.message = message }

    fun debug(message: () -> String) = at(Level.DEBUG) { this.message = message() }

    fun info(message: String) = at(Level.INFO) { this.message = message }

    fun info(message: () -> String) = at(Level.INFO) { this.message = message() }

    @JvmOverloads
    fun warn(
        message: String,
        error: Throwable? = null,
    ) = at(Level.WARN) {
        this.message = message
        cause = error
    }

    fun warn(
        error: Throwable? = null,
        message: () -> String,
    ) = at(Level.WARN) {
        this.message = message()
        cause = error
    }

    @JvmOverloads
    fun error(
        message: String,
        error: Throwable? = null,
    ) = at(Level.ERROR) {
        this.message = message
        cause = error
    }

    fun error(
        error: Throwable? = null,
        message: () -> String,
    ) = at(Level.ERROR) {
        this.message = message()
        cause = error
    }

    /**
     * Logs the event [block] builds, for fields of your own: `logger.at(Level.INFO) { message = "…"; payload = mapOf("orderId" to id) }`.
     * [block] runs only when [level] is enabled and the execution is not replaying. The execution's fields win over
     * a payload key of the same name.
     */
    fun at(
        level: Level,
        block: KLoggingEventBuilder.() -> Unit,
    ) {
        if (execution.replaying && !execution.logDuringReplay) return
        // Looked up per event, not held: an application may configure kotlin-logging after this class loads.
        KotlinLogging.logger(name).at(level) {
            block()
            payload = payload.orEmpty() + fields()
        }
    }

    private fun fields() =
        buildMap {
            put("executionArn", execution.arn)
            execution.requestId?.let { put("requestId", it) }
            operationId?.let { put("operationId", it) }
            operationName?.let { put("operationName", it) }
            attempt?.let { put("attempt", it) }
        }
}
