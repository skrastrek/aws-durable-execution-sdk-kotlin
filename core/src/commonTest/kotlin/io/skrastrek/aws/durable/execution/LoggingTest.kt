package io.skrastrek.aws.durable.execution

import io.github.oshai.kotlinlogging.Appender
import io.github.oshai.kotlinlogging.DirectLoggerFactory
import io.github.oshai.kotlinlogging.KLoggingEvent
import io.github.oshai.kotlinlogging.KotlinLoggingConfiguration
import io.github.oshai.kotlinlogging.Level
import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import io.skrastrek.aws.lambda.kotlin.core.LambdaLogContext
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.time.Duration.Companion.seconds

class LoggingTest {
    private val string = jsonSerdes<String?>()
    private val events = mutableListOf<KLoggingEvent>()
    private val factory = KotlinLoggingConfiguration.loggerFactory
    private val appender = KotlinLoggingConfiguration.direct.appender
    private val level = KotlinLoggingConfiguration.direct.logLevel

    @BeforeTest
    fun capture() {
        KotlinLoggingConfiguration.loggerFactory = DirectLoggerFactory
        KotlinLoggingConfiguration.direct.logLevel = Level.TRACE
        KotlinLoggingConfiguration.direct.appender =
            object : Appender {
                override fun log(loggingEvent: KLoggingEvent) {
                    events += loggingEvent
                }
            }
    }

    @AfterTest
    fun restore() {
        KotlinLoggingConfiguration.loggerFactory = factory
        KotlinLoggingConfiguration.direct.appender = appender
        KotlinLoggingConfiguration.direct.logLevel = level
    }

    private fun messages() = events.map { it.message }

    @Test
    fun contextExposesTheRequestId() =
        runTest {
            val output = LocalDurableExecutionService().invoke(string, string) { _, context -> context.requestId }

            assertEquals("\"request\"", output.result)
        }

    @Test
    fun eventsCarryTheExecutionAndTheStepTheyWereLoggedInAsPayload() =
        runTest {
            LocalDurableExecutionService().invoke(string, string) { _, context ->
                context.logger.info("top")
                context.step("greet") { logger.warn("inside").let { "hi" } }
            }

            val (top, inside) = events
            assertEquals(DURABLE_LOGGER_NAME, top.loggerName)
            assertEquals(Level.INFO to "top", top.level to top.message)
            assertEquals(setOf("executionArn", "requestId"), top.payload?.keys)
            assertEquals("request", top.payload?.get("requestId"))
            assertEquals(Level.WARN to "inside", inside.level to inside.message)
            assertEquals("greet", inside.payload?.get("operationName"))
            assertEquals(1, inside.payload?.get("attempt"))
            assertEquals(top.payload?.get("executionArn"), inside.payload?.get("executionArn"))
        }

    @Test
    fun anErrorEventCarriesItsException() =
        runTest {
            val boom = IllegalStateException("boom")

            LocalDurableExecutionService().invoke(string, string) { _, context ->
                context.logger.error("failed", boom).let { "ok" }
            }

            assertEquals(Level.ERROR to boom, events.single().level to events.single().cause)
        }

    @Test
    fun replayedLinesAreDroppedAndLinesAfterTheLastCheckpointAreNot() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.logger.info("before replaying=${context.isReplaying}")
                context.wait("pause", 1.seconds)
                context.logger.info("after replaying=${context.isReplaying}")
                "done"
            }

            service.invoke(string, string, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, handler = handler)

            assertEquals(listOf("before replaying=false", "after replaying=false"), messages())
        }

    @Test
    fun aCompletedChildContextReturningItsCheckpointEndsReplay() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.runInChildContext("child", string) {
                    step("inner") { "x" }
                    wait("pause", 1.seconds)
                    "child done"
                }
                context.logger.info("after child")
                "done"
            }

            service.invoke(string, string, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, handler = handler)
            service.invoke(string, string, handler = handler)

            // Once when the child completes, once more when the completed child returns its checkpoint.
            assertEquals(listOf("after child", "after child"), messages())
        }

    @Test
    fun aCallersPayloadIsKeptAndCannotOverrideTheExecutionsFields() =
        runTest {
            LocalDurableExecutionService().invoke(string, string) { _, context ->
                context.logger.at(Level.INFO) {
                    message = "order"
                    payload = mapOf("orderId" to "o-1", "executionArn" to "forged")
                }
                "ok"
            }

            val event = events.single()
            assertEquals("o-1", event.payload?.get("orderId"))
            assertNotEquals<Any?>("forged", event.payload?.get("executionArn"))
        }

    @Test
    fun aLazyMessageIsNotBuiltWhileReplaying() =
        runTest {
            val service = LocalDurableExecutionService()
            var built = 0
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.logger.debug { "built ${++built}" }
                context.wait("pause", 1.seconds)
                "done"
            }

            service.invoke(string, string, handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, handler = handler)

            assertEquals(1, built)
            assertEquals(Level.DEBUG to "built 1", events.single().level to events.single().message)
        }

    @Test
    fun aNamedLoggerWritesUnderItsNameWithTheSameFields() =
        runTest {
            LocalDurableExecutionService().invoke(string, string) { _, context ->
                context.step("greet") { logger.named("Greeter").trace { "hi" }.let { "hi" } }
            }

            val event = events.single()
            assertEquals("Greeter" to Level.TRACE, event.loggerName to event.level)
            assertEquals("greet", event.payload?.get("operationName"))
        }

    @Test
    fun anyLoggerSeesTheExecutionAndEachParallelBranchItsOwnStep() =
        runTest {
            val seen = mutableMapOf<String, Map<String, String>>()
            LocalDurableExecutionService().invoke(string, string) { _, context ->
                seen["top"] = LambdaLogContext.current()
                val branches =
                    listOf("a", "b").map { branch ->
                        val run: suspend DurableContext.() -> String? = {
                            step("step-$branch") {
                                yield()
                                seen[branch] = LambdaLogContext.current()
                                branch
                            }
                        }
                        run
                    }
                context.parallel("fan", branches, string)
                "ok"
            }

            val arn = seen.getValue("top")["executionArn"]
            assertEquals(null, seen.getValue("top")["operationId"])
            for (branch in listOf("a", "b")) {
                assertEquals(arn, seen.getValue(branch)["executionArn"])
                assertEquals("step-$branch", seen.getValue(branch)["operationName"])
                assertEquals("1", seen.getValue(branch)["attempt"])
            }
            assertEquals(emptyMap(), LambdaLogContext.current())
        }
}
