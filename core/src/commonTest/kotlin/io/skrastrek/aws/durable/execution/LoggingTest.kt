package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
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
    fun replayedLinesAreDropped() =
        runTest {
            val records = mutableListOf<String>()
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.logger.info("before")
                context.wait(1.seconds, "pause")
                context.step("next") { "done" }.also { context.logger.info("after") }
            }

            service.invoke(string, string, logSink = { records += it.message }, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, logSink = { records += it.message }, handler = handler)

            assertEquals(listOf("before", "after"), records)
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
}
