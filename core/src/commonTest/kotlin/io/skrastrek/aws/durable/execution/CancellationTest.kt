package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class CancellationTest {
    private val string = jsonSerdes<String?>()

    @Test
    fun aTimeoutInsideAStepIsAFailureTheRetryStrategyHandles() =
        runTest {
            val retry = RetryStrategy.exponentialBackoff(maxAttempts = 2, initialDelay = 1.seconds, jitter = Jitter.NONE)
            val service = LocalDurableExecutionService()

            val output =
                service.invoke(string, string) { _, context ->
                    context.step("fetch", string, retry) { withTimeout(1.milliseconds) { delay(1.seconds) }.let { "late" } }
                }

            assertEquals(InvocationStatus.PENDING, output.status)
            val retried = service.updates.single { it.action == OperationAction.RETRY }
            assertEquals("TimeoutCancellationException", retried.error?.errorType)
        }

    @Test
    fun aHandlerThatSwallowsItsCancellationStartsNoFurtherOperation() =
        runTest {
            var charged = false
            val service = LocalDurableExecutionService()

            val output =
                service.invoke(string, string) { _, context ->
                    try {
                        context.wait("pause", 1.hours)
                    } catch (e: Throwable) {
                    }
                    context.step("charge", string) {
                        charged = true
                        "charged"
                    }
                }

            assertEquals(InvocationStatus.PENDING, output.status)
            assertFalse(charged)
            assertEquals(listOf("pause"), service.updates.map { it.name })
        }

    @Test
    fun aBatchReplayedWithADifferentItemCountIsNonDeterministic() =
        runTest {
            var count = 2
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.parallel("batch", List<suspend DurableContext.() -> String>(count) { { "item" } }, string).all.size.toString()
            }

            assertEquals(InvocationStatus.SUCCEEDED, service.invoke(string, string, handler = handler).status)
            count = 3
            val replayed = service.invoke(string, string, handler = handler)

            assertEquals(InvocationStatus.FAILED, replayed.status)
            assertEquals("NonDeterministicExecutionException", replayed.error?.errorType)
        }
}
