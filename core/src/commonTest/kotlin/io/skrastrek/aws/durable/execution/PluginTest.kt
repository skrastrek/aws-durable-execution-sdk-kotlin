package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

/** Records each hook as a line, operations by name. */
private class Recorder : DurableExecutionPlugin {
    val lines = mutableListOf<String>()

    override fun onInvocationStart(info: InvocationInfo) {
        lines += "invocation-start first=${info.isFirstInvocation} updated=${info.updatedOperations.values.map { it.name }}"
    }

    override fun onInvocationEnd(info: InvocationEndInfo) {
        lines += "invocation-end first=${info.isFirstInvocation} ${info.status}"
    }

    override fun onOperationStart(info: OperationInfo) {
        lines += "operation-start ${info.name} replay=${info.isReplay}"
    }

    override fun onOperationEnd(info: OperationInfo) {
        lines += "operation-end ${info.name} ${info.status} parent=${info.parentId != null}"
    }

    override fun onUserFunctionStart(info: UserFunctionStartInfo) {
        lines += "fn-start ${info.operation.name} attempt=${info.attempt} replayingChildren=${info.isReplayingChildren}"
    }

    override fun onUserFunctionEnd(info: UserFunctionEndInfo) {
        lines += "fn-end ${info.operation.name} ${info.outcome}"
    }
}

private class Faulty : DurableExecutionPlugin {
    override fun onInvocationStart(info: InvocationInfo) = error("faulty")

    override fun onInvocationEnd(info: InvocationEndInfo) = error("faulty")

    override fun onOperationStart(info: OperationInfo) = error("faulty")

    override fun onOperationEnd(info: OperationInfo) = error("faulty")

    override fun onOperationChange(info: OperationChangeInfo) = error("faulty")

    override fun onUserFunctionStart(info: UserFunctionStartInfo) = error("faulty")

    override fun onUserFunctionEnd(info: UserFunctionEndInfo) = error("faulty")
}

class PluginTest {
    @Test
    fun readsIsoTimestampsFromTheEventAndEpochSecondsFromTheApi() {
        val event = """{"Id":"a","Type":"WAIT","Status":"STARTED","StartTimestamp":"2026-11-30T10:00:00.5Z"}"""
        val api = """{"Id":"a","Type":"WAIT","Status":"STARTED","StartTimestamp":1796032800.5}"""
        val expected = kotlin.time.Instant.parse("2026-11-30T10:00:00.5Z")

        assertEquals(expected, kotlinx.serialization.json.Json.decodeFromString(Operation.serializer(), event).startTimestamp)
        assertEquals(expected, wireJson.decodeFromString(Operation.serializer(), api).startTimestamp)
    }

    private val string = jsonSerdes<String?>()

    @Test
    fun stepFiresInvocationOperationAndUserFunctionHooks() =
        runTest {
            val recorder = Recorder()
            val service = LocalDurableExecutionService()

            val output =
                service.invoke(string, string, plugins = listOf(Faulty(), recorder)) { _, context ->
                    context.step("greet") { "hi" }
                }

            assertEquals(InvocationStatus.SUCCEEDED, output.status)
            assertEquals(
                listOf(
                    "invocation-start first=true updated=[]",
                    "operation-start greet replay=false",
                    "fn-start greet attempt=1 replayingChildren=false",
                    "fn-end greet SUCCEEDED",
                    "operation-end greet SUCCEEDED parent=false",
                    "invocation-end first=true SUCCEEDED",
                ),
                recorder.lines,
            )
        }

    @Test
    fun waitCompletedBetweenInvocationsEndsOnceInTheNextInvocation() =
        runTest {
            val recorder = Recorder()
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context -> context.wait(2.seconds, "pause").let { "done" } }

            service.invoke(string, string, plugins = listOf(recorder), handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            service.invoke(string, string, plugins = listOf(recorder), handler = handler)
            service.invoke(string, string, plugins = listOf(recorder), handler = handler)

            assertEquals(
                listOf(
                    "invocation-start first=true updated=[]",
                    "operation-start pause replay=false",
                    "invocation-end first=true PENDING",
                    "invocation-start first=false updated=[pause]",
                    "operation-end pause SUCCEEDED parent=false",
                    "invocation-end first=false SUCCEEDED",
                    "invocation-start first=false updated=[]",
                    "invocation-end first=false SUCCEEDED",
                ),
                recorder.lines,
            )
        }

    @Test
    fun retriedStepReplaysItsStartAndEndsOnlyWhenTerminal() =
        runTest {
            val recorder = Recorder()
            val service = LocalDurableExecutionService()
            val retry = RetryStrategy.exponentialBackoff(maxAttempts = 2, initialDelay = 1.seconds, jitter = Jitter.NONE)
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.step("a") { "a" }
                context.step("b", retryStrategy = retry) { if (attempt == 1) error("boom") else "b" }
            }

            service.invoke(string, string, plugins = listOf(recorder), handler = handler)
            service.complete(service.named("b").id, OperationStatus.READY)
            service.invoke(string, string, plugins = listOf(recorder), handler = handler)

            assertEquals(
                listOf(
                    "invocation-start first=true updated=[]",
                    "operation-start a replay=false",
                    "fn-start a attempt=1 replayingChildren=false",
                    "fn-end a SUCCEEDED",
                    "operation-end a SUCCEEDED parent=false",
                    "operation-start b replay=false",
                    "fn-start b attempt=1 replayingChildren=false",
                    "fn-end b FAILED",
                    "invocation-end first=true PENDING",
                    "invocation-start first=false updated=[b]",
                    "operation-start b replay=true",
                    "fn-start b attempt=2 replayingChildren=false",
                    "fn-end b SUCCEEDED",
                    "operation-end b SUCCEEDED parent=false",
                    "invocation-end first=false SUCCEEDED",
                ),
                recorder.lines,
            )
        }

    @Test
    fun childContextIsAUserFunctionThatStopsIncompleteWhenItWaits() =
        runTest {
            val recorder = Recorder()
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context.runInChildContext("child") {
                    step("inner") { "x" }
                    wait(1.seconds, "pause")
                    "done"
                }
            }

            service.invoke(string, string, plugins = listOf(recorder), handler = handler)
            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            assertEquals("fn-end child INCOMPLETE", recorder.lines.single { it.startsWith("fn-end child") })
            recorder.lines.clear()
            service.invoke(string, string, plugins = listOf(recorder), handler = handler)

            assertEquals(
                listOf(
                    "invocation-start first=false updated=[pause]",
                    "operation-start child replay=true",
                    "operation-end pause SUCCEEDED parent=true",
                    "fn-start child attempt=null replayingChildren=true",
                    "fn-end child SUCCEEDED",
                    "operation-end child SUCCEEDED parent=false",
                    "invocation-end first=false SUCCEEDED",
                ),
                recorder.lines,
            )
        }

    @Test
    fun invocationEndSeesTheErrorOfAFailureTooLargeForTheResponse() =
        runTest {
            var ended: InvocationEndInfo? = null
            val plugin =
                object : DurableExecutionPlugin {
                    override fun onInvocationEnd(info: InvocationEndInfo) {
                        ended = info
                    }
                }
            val message = "x".repeat(6 * 1024 * 1024)

            val output =
                LocalDurableExecutionService().invoke<String?, String?>(string, string, plugins = listOf(plugin)) { _, _ ->
                    error(message)
                }

            assertEquals(DurableExecutionInvocationOutput(InvocationStatus.FAILED), output)
            assertEquals(InvocationEndStatus.FAILED, ended?.status)
            assertEquals(message, ended?.executionError?.errorMessage)
        }

    @Test
    fun failedCheckpointEndsTheInvocationAsRetrying() =
        runTest {
            val recorder = Recorder()
            val client =
                object : DurableExecutionClient by LocalDurableExecutionService() {
                    override suspend fun checkpoint(
                        durableExecutionArn: String,
                        checkpointToken: String,
                        updates: List<OperationUpdate>,
                    ): CheckpointDurableExecutionResponse = throw DurableExecutionClientException(500, "unavailable")
                }

            val failure =
                runCatching {
                    runDurableExecution(LocalDurableExecutionService().input(), client, string, string, plugins = listOf(recorder)) {
                        _,
                        context,
                        ->
                        context.step("greet") { "hi" }
                    }
                }.exceptionOrNull()

            assertEquals(DurableExecutionClientException::class, failure!!::class)
            assertEquals(listOf("invocation-start first=true updated=[]", "invocation-end first=true RETRYING"), recorder.lines)
        }
}
