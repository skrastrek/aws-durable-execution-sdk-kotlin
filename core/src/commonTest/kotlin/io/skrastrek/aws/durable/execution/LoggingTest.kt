package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

class LoggingTest {
    private val string = jsonSerdes<String?>()

    @Test
    fun contextExposesTheRequestId() =
        runTest {
            val output = LocalDurableExecutionService().invoke(string, string) { _, context -> context.requestId }

            assertEquals("\"request\"", output.result)
        }

    @Test
    fun recordsCarryTheExecutionAndTheStepTheyWereLoggedIn() =
        runTest {
            val records = mutableListOf<DurableLogRecord>()

            LocalDurableExecutionService().invoke(string, string, logSink = { records += it }) { _, context ->
                context.logger.info("top")
                context.step("greet") { logger.warn("inside").let { "hi" } }
            }

            val (top, inside) = records
            assertEquals(DurableLogLevel.INFO to "top", top.level to top.message)
            assertEquals("request", top.requestId)
            assertNull(top.operationId)
            assertNull(top.attempt)
            assertEquals(DurableLogLevel.WARN to "inside", inside.level to inside.message)
            assertEquals("greet" to 1, inside.operationName to inside.attempt)
            assertEquals(top.executionArn, inside.executionArn)
        }

    @Test
    fun replayedLinesAreDroppedAndLinesAfterTheLastCheckpointAreNot() =
        runTest {
            val records = mutableListOf<String>()
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.logger.info("before replaying=${context.isReplaying}")
                context.wait(1.seconds, "pause")
                context.logger.info("after replaying=${context.isReplaying}")
                "done"
            }

            service.invoke(string, string, logSink = { records += it.message }, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, logSink = { records += it.message }, handler = handler)

            assertEquals(listOf("before replaying=false", "after replaying=false"), records)
        }

    @Test
    fun aCompletedChildContextReturningItsCheckpointEndsReplay() =
        runTest {
            val records = mutableListOf<String>()
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.runInChildContext("child", string) {
                    step("inner") { "x" }
                    wait(1.seconds, "pause")
                    "child done"
                }
                context.logger.info("after child")
                "done"
            }

            service.invoke(string, string, logSink = { records += it.message }, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, logSink = { records += it.message }, handler = handler)
            service.invoke(string, string, logSink = { records += it.message }, handler = handler)

            // Once when the child completes, once more when the completed child returns its checkpoint.
            assertEquals(listOf("after child", "after child"), records)
        }

    @Test
    fun anErrorRecordCarriesItsException() =
        runTest {
            val records = mutableListOf<DurableLogRecord>()
            val boom = IllegalStateException("boom")

            LocalDurableExecutionService().invoke(string, string, logSink = { records += it }) { _, context ->
                context.logger.error("failed", boom).let { "ok" }
            }

            assertEquals(boom, records.single().error)
        }

    @Test
    fun aFailingSinkDoesNotFailTheExecution() =
        runTest {
            val output =
                LocalDurableExecutionService().invoke(string, string, logSink = { error("sink down") }) { _, context ->
                    context.logger.error("ignored").let { "ok" }
                }

            assertEquals(InvocationStatus.SUCCEEDED, output.status)
        }

    @Test
    fun theDefaultLineIsJsonLambdaReadsALevelFrom() {
        val record =
            DurableLogRecord(Instant.parse("2026-12-01T10:00:00Z"), DurableLogLevel.WARN, "he said \"hi\"", "arn", "req", null, null, null)

        val line = Json.parseToJsonElement(record.toJsonLine()).jsonObject

        assertEquals(setOf("timestamp", "level", "message", "executionArn", "requestId"), line.keys)
        assertEquals("2026-12-01T10:00:00Z", line.getValue("timestamp").jsonPrimitive.content)
        assertEquals("WARN", line.getValue("level").jsonPrimitive.content)
        assertEquals("he said \"hi\"", line.getValue("message").jsonPrimitive.content)
    }

    @Test
    fun theDefaultLineCarriesAnExceptionInLambdasErrorShape() {
        val record =
            DurableLogRecord(
                Instant.parse("2026-12-01T10:00:00Z"),
                DurableLogLevel.ERROR,
                "failed",
                "arn",
                null,
                null,
                null,
                null,
                IllegalStateException("boom"),
            )

        val line = Json.parseToJsonElement(record.toJsonLine()).jsonObject

        assertEquals("boom", line.getValue("errorMessage").jsonPrimitive.content)
        assertEquals(true, line.getValue("errorType").jsonPrimitive.content.endsWith("IllegalStateException"))
        assertEquals(true, line.getValue("stackTrace").jsonArray.isNotEmpty())
    }
}
