package io.skrastrek.aws.durable.execution

import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlin.jvm.JvmOverloads
import kotlin.time.Clock
import kotlin.time.Instant

enum class DurableLogLevel { INFO, WARN, ERROR }

/** One record from a [DurableLogger], with the execution and operation it was logged in. */
data class DurableLogRecord(
    val timestamp: Instant,
    val level: DurableLogLevel,
    val message: String,
    val executionArn: String,
    /** The Lambda request id of the invocation, when the runtime passed one. */
    val requestId: String?,
    /** The step or child context the record was logged in; null at the top of the handler. */
    val operationId: String?,
    val operationName: String?,
    /** The step attempt, 1 for the first; null outside a step. */
    val attempt: Int?,
    /** The exception passed to [DurableLogger.warn] or [DurableLogger.error]. */
    val error: Throwable? = null,
)

/** Where a [DurableLogger] writes. Route records into your own logging by passing one to `runDurableExecution`. */
fun interface DurableLogSink {
    fun log(record: DurableLogRecord)

    companion object {
        /**
         * One JSON object per line on stdout. Lambda's JSON log format reads `level` and `timestamp` from it,
         * so the function's application log level applies; under the text format the line stays readable.
         */
        val Stdout = DurableLogSink { println(it.toJsonLine()) }
    }
}

/** Drops records while replaying, unless the execution runs with `logDuringReplay`. */
class DurableLogger internal constructor(
    private val execution: Execution,
    private val operationId: String?,
    private val operationName: String?,
    private val attempt: Int?,
) {
    fun info(message: String) = log(DurableLogLevel.INFO, message)

    @JvmOverloads
    fun warn(
        message: String,
        error: Throwable? = null,
    ) = log(DurableLogLevel.WARN, message, error)

    @JvmOverloads
    fun error(
        message: String,
        error: Throwable? = null,
    ) = log(DurableLogLevel.ERROR, message, error)

    private fun log(
        level: DurableLogLevel,
        message: String,
        error: Throwable? = null,
    ) {
        if (execution.replaying && !execution.logDuringReplay) return
        val record =
            DurableLogRecord(
                Clock.System.now(),
                level,
                message,
                execution.arn,
                execution.requestId,
                operationId,
                operationName,
                attempt,
                error,
            )
        // A broken sink must not fail the execution, as a plugin's exception does not.
        runCatching { execution.logSink.log(record) }
    }
}

internal fun DurableLogRecord.toJsonLine(): String =
    buildJsonObject {
        put("timestamp", timestamp.toString())
        put("level", level.name)
        put("message", message)
        put("executionArn", executionArn)
        requestId?.let { put("requestId", it) }
        operationId?.let { put("operationId", it) }
        operationName?.let { put("operationName", it) }
        attempt?.let { put("attempt", it) }
        // The shape Lambda reports a function error in.
        error?.let { e ->
            put("errorType", e::class.qualifiedName ?: e::class.simpleName)
            e.message?.let { put("errorMessage", it) }
            putJsonArray("stackTrace") { e.stackTraceToString().lines().filter { it.isNotBlank() }.forEach { add(it) } }
        }
    }.toString()
