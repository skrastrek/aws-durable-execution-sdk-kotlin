package io.skrastrek.aws.durable.execution

import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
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

    fun warn(message: String) = log(DurableLogLevel.WARN, message)

    fun error(message: String) = log(DurableLogLevel.ERROR, message)

    private fun log(
        level: DurableLogLevel,
        message: String,
    ) {
        if (execution.replaying && !execution.logDuringReplay) return
        val record =
            DurableLogRecord(Clock.System.now(), level, message, execution.arn, execution.requestId, operationId, operationName, attempt)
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
    }.toString()
