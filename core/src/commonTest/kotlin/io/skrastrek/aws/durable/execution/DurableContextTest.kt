package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.InvocationStatus.FAILED
import io.skrastrek.aws.durable.execution.InvocationStatus.PENDING
import io.skrastrek.aws.durable.execution.InvocationStatus.SUCCEEDED
import io.skrastrek.aws.durable.execution.OperationAction.FAIL
import io.skrastrek.aws.durable.execution.OperationAction.RETRY
import io.skrastrek.aws.durable.execution.OperationAction.START
import io.skrastrek.aws.durable.execution.OperationAction.SUCCEED
import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

class DurableContextTest {
    private val string = jsonSerdes<String?>()

    @Test
    fun stepSucceedsAndReplaysWithoutRunning() =
        runTest {
            val service = LocalDurableExecutionService("\"World\"")
            var runs = 0
            val handler: suspend (String?, DurableContext) -> String? = { input, context ->
                context.step("greet") {
                    runs++
                    "Hello, $input!"
                }
            }

            val first = service.invoke(string, string, handler = handler)
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"Hello, World!\""), first)
            assertEquals(listOf(START, SUCCEED), service.updates.map { it.action })
            assertEquals("Step", service.named("greet").subType)

            assertEquals(first, service.invoke(string, string, handler = handler))
            assertEquals(1, runs)
            assertEquals(2, service.updates.size)
        }

    @Test
    fun waitSuspendsUntilTheServiceCompletesIt() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                val value = context.step("compute") { "computed" }
                context.wait("pause", 1.minutes)
                value
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(60, service.named("pause").let { op -> service.updates.single { it.id == op.id }.waitOptions?.waitSeconds })

            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"computed\""), service.invoke(string, string, handler = handler))
        }

    @Test
    fun failedStepIsRetriedAfterTheDelay() =
        runTest {
            val service = LocalDurableExecutionService()
            val retry = RetryStrategy.exponentialBackoff(maxAttempts = 5, initialDelay = 2.seconds, backoffRate = 3.0, jitter = Jitter.NONE)
            val attempts = mutableListOf<Int>()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.step("flaky", retryStrategy = retry) {
                    attempts += attempt
                    if (attempt < 3) error("attempt $attempt failed") else "ok"
                }
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("flaky").id, OperationStatus.READY)
            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("flaky").id, OperationStatus.READY)
            assertEquals(SUCCEEDED, service.invoke(string, string, handler = handler).status)

            assertEquals(listOf(1, 2, 3), attempts)
            assertEquals(listOf(START, RETRY, START, RETRY, START, SUCCEED), service.updates.map { it.action })
            assertEquals(listOf(2, 6), service.updates.mapNotNull { it.stepOptions?.nextAttemptDelaySeconds })
        }

    @Test
    fun stepFailsWhenRetriesAreExhausted() =
        runTest {
            val service = LocalDurableExecutionService()
            val output =
                service.invoke(string, string) { _, context ->
                    context.step<String>("fail", retryStrategy = RetryStrategy.None) { throw TransientError("boom") }
                }

            assertEquals(FAILED, output.status)
            // The execution fails with the step's own error, stack trace included, not a re-wrapped StepException.
            val stepError = service.updates.last { it.action == FAIL }.error
            assertEquals("TransientError" to "boom", stepError?.errorType to stepError?.errorMessage)
            assertTrue(stepError?.stackTrace.orEmpty().isNotEmpty())
            assertEquals(stepError, output.error)
        }

    @Test
    fun failedStepRethrowsOnReplayWithoutRunning() =
        runTest {
            val service = LocalDurableExecutionService()
            var runs = 0
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                val message =
                    try {
                        context.step<String>("fail", retryStrategy = RetryStrategy.None) {
                            runs++
                            error("no")
                        }
                    } catch (e: StepException) {
                        e.message
                    }
                context.wait("after", 1.seconds)
                message
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("after").id, OperationStatus.SUCCEEDED)
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"no\""), service.invoke(string, string, handler = handler))
            assertEquals(1, runs)
        }

    @Test
    fun interruptedAtMostOnceStepFailsInsteadOfRunningAgain() =
        runTest {
            val service = LocalDurableExecutionService()
            // The first invocation dies after checkpointing START.
            service.invoke(string, string) { _, context -> context.step<String>("once") { error("crash") } }
            val started = service.named("once")
            service.operations[started.id] = started.copy(status = OperationStatus.STARTED, stepDetails = null)
            service.updates.clear()
            var runs = 0

            val output =
                service.invoke(string, string) { _, context ->
                    context.step("once", retryStrategy = RetryStrategy.None, semantics = StepSemantics.AT_MOST_ONCE_PER_RETRY) {
                        runs++
                        "never"
                    }
                }

            assertEquals(FAILED, output.status)
            assertEquals(0, runs)
            assertEquals(FAIL, service.updates.single().action)
            assertEquals("StepInterruptedException", service.updates.single().error?.errorType)
        }

    @Test
    fun interruptedAtLeastOnceStepRunsAgainWithoutASecondStart() =
        runTest {
            val service = LocalDurableExecutionService()
            service.invoke(string, string) { _, context -> context.step<String>("again") { error("crash") } }
            val started = service.named("again")
            service.operations[started.id] = started.copy(status = OperationStatus.STARTED, stepDetails = null)
            service.updates.clear()

            val output = service.invoke(string, string) { _, context -> context.step("again") { "done" } }

            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"done\""), output)
            assertEquals(listOf(SUCCEED), service.updates.map { it.action })
        }

    @Test
    fun childContextOperationsHaveItsIdAsParent() =
        runTest {
            val service = LocalDurableExecutionService()
            val output = service.invoke(string, string) { _, context -> context.runInChildContext("child") { step("inner") { "x" } } }

            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"x\""), output)
            val child = service.named("child")
            assertEquals("RunInChildContext", child.subType)
            assertEquals(child.id, service.named("inner").parentId)
            assertEquals(listOf(START, START, SUCCEED, SUCCEED), service.updates.map { it.action })
        }

    @Test
    fun largeChildResultIsRebuiltOnReplay() =
        runTest {
            val service = LocalDurableExecutionService()
            var bodyRuns = 0
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                val large =
                    context.runInChildContext("large") {
                        bodyRuns++
                        step("small") { "a" }.repeat(300 * 1024)
                    }
                context.wait("after", 1.seconds)
                large.length.toString()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            val update = service.updates.single { it.name == "large" && it.action == SUCCEED }
            assertEquals(true, update.contextOptions?.replayChildren)
            assertNull(update.payload)

            service.complete(service.named("after").id, OperationStatus.SUCCEEDED)
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"307200\""), service.invoke(string, string, handler = handler))
            assertEquals(2, bodyRuns)
        }

    @Test
    fun differentOperationAtACheckpointedPositionFailsTheExecution() =
        runTest {
            val service = LocalDurableExecutionService()
            var stepRan = false
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                if (!context.isReplaying) {
                    context.wait("identity-slot", 1.seconds)
                } else {
                    try {
                        context.step("identity-slot") { stepRan = true }
                    } catch (_: Exception) {
                        // The mismatch cannot be caught.
                    }
                }
                "done"
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("identity-slot").id, OperationStatus.SUCCEEDED)
            val output = service.invoke(string, string, handler = handler)

            assertEquals(FAILED, output.status)
            assertEquals("NonDeterministicExecutionException", output.error?.errorType)
            // The conformance requirement's regex: checkpointed ... WAIT, then current ... STEP.
            val pattern =
                Regex(
                    "(?=.*\\b(?:expected|checkpoint(?:ed)?)\\b(?:(?!\\b(?:actual|got|current|claimed)\\b).)*\\bwait\\b)(?=.*\\b(?:actual|got|current|claimed)\\b(?:(?!\\b(?:expected|checkpoint(?:ed)?)\\b).)*\\bstep\\b).*",
                    RegexOption.IGNORE_CASE,
                )
            assertTrue(pattern.matches(output.error!!.errorMessage!!), output.error.errorMessage)
            assertTrue(!stepRan)
        }

    @Test
    fun callbackResultArrivesInALaterInvocation() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.createCallback<String>("approval", timeout = 5.seconds).await()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            val callback = service.named("approval")
            assertEquals(5, service.updates.single().callbackOptions?.timeoutSeconds)

            service.complete(callback.id, OperationStatus.SUCCEEDED, result = "\"yes\"")
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"yes\""), service.invoke(string, string, handler = handler))
        }

    @Test
    fun waitForCallbackSubmitsTheCallbackIdAndRaisesItsFailure() =
        runTest {
            val service = LocalDurableExecutionService()
            val submitted = mutableListOf<String>()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                try {
                    context.waitForCallback<String>("approval") { submitted += it }
                } catch (e: CallbackException) {
                    "recovered: ${e.error?.errorType}"
                }
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            val context = service.named("approval")
            assertEquals("WaitForCallback", context.subType)
            val callback = service.operations.values.single { it.type == OperationType.CALLBACK }
            assertEquals(context.id, callback.parentId)
            assertEquals("callback", callback.name)
            assertEquals(context.id, service.named("submitter").parentId)
            assertEquals(listOf(callback.callbackDetails!!.callbackId), submitted)

            service.complete(callback.id, OperationStatus.FAILED, error = ErrorObject("RejectedError", "not approved"))
            assertEquals(SUCCEEDED, service.invoke(string, string, handler = handler).status)
            assertEquals(OperationStatus.FAILED, service.named("approval").status)
            // Replaying the failed context raises the same error without running anything.
            assertEquals(
                DurableExecutionInvocationOutput(SUCCEEDED, "\"recovered: RejectedError\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(1, submitted.size)
        }

    @Test
    fun invokeCheckpointsTheInputAndReturnsTheResult() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.invoke<String, String>("call", "echo", "ping", tenantId = "tenant")
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            val start = service.updates.single()
            assertEquals("\"ping\"", start.payload)
            assertEquals(ChainedInvokeOptions("echo", "tenant"), start.chainedInvokeOptions)

            service.complete(service.named("call").id, OperationStatus.FAILED, error = ErrorObject("Boom", "target failed"))
            val output = service.invoke(string, string, handler = handler)
            assertEquals(ErrorObject("Boom", "target failed"), output.error)
        }

    @Test
    fun waitForConditionChecksAgainWithTheLastStateUntilDone() =
        runTest {
            val service = LocalDurableExecutionService()
            val checked = mutableListOf<Pair<Int, Int>>()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                val count =
                    context.waitForCondition(
                        "poll",
                        initialState = 0,
                        serdes = jsonSerdes<Int>(),
                        waitStrategy = { state, attempt -> if (state < 3) (attempt * 10).seconds else null },
                    ) { state ->
                        checked += attempt to state
                        state + 1
                    }
                count.toString()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("poll").id, OperationStatus.READY)
            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            service.complete(service.named("poll").id, OperationStatus.READY)
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"3\""), service.invoke(string, string, handler = handler))

            assertEquals(listOf(1 to 0, 2 to 1, 3 to 2), checked)
            assertEquals("WaitForCondition", service.named("poll").subType)
            assertEquals(listOf(START, RETRY, START, RETRY, START, SUCCEED), service.updates.map { it.action })
            assertEquals(listOf(10, 20), service.updates.mapNotNull { it.stepOptions?.nextAttemptDelaySeconds })

            // Replays without checking again.
            assertEquals(DurableExecutionInvocationOutput(SUCCEEDED, "\"3\""), service.invoke(string, string, handler = handler))
            assertEquals(3, checked.size)
        }

    @Test
    fun defaultRetryDelaysFollowExponentialBackoffWithFullJitter() {
        val delays = (1..6).map { RetryStrategy.Default.delayBeforeNextAttempt(Exception(), it) }
        assertTrue(delays[0]!! <= 5.seconds)
        assertTrue(delays[1]!! <= 10.seconds)
        assertTrue(delays[4]!! <= 60.seconds)
        assertNull(delays[5])
    }

    @Test
    fun operationNameAtTheServiceLimitIsCheckpointed() =
        runTest {
            val service = LocalDurableExecutionService()
            val name = "a".repeat(256)
            val handler: suspend (String?, DurableContext) -> String? = { _, context -> context.step(name) { "ok" } }

            assertEquals(SUCCEEDED, service.invoke(string, string, handler = handler).status)
            assertEquals(name, service.updates.first().name)
        }

    @Test
    fun operationNameBeyondTheServiceLimitFailsBeforeAnyCheckpoint() =
        runTest {
            for (name in listOf("", "a".repeat(257))) assertRefusedName(name)
        }

    @Test
    fun operationNameWithACharacterOutsidePrintableAsciiFailsBeforeAnyCheckpoint() =
        runTest {
            assertRefusedName("café")
        }

    private suspend fun assertRefusedName(name: String) {
        val service = LocalDurableExecutionService()
        val handler: suspend (String?, DurableContext) -> String? = { _, context -> context.step(name) { "ok" } }

        val output = service.invoke(string, string, handler = handler)

        assertEquals(FAILED, output.status)
        assertEquals("IllegalArgumentException", output.error?.errorType)
        assertTrue(service.updates.none { it.name == name })
    }

    class TransientError(
        message: String,
    ) : Exception(message)
}
