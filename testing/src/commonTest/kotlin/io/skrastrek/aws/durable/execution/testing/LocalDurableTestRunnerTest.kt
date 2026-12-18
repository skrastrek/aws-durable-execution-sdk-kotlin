@file:OptIn(ExperimentalCoroutinesApi::class)

package io.skrastrek.aws.durable.execution.testing

import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.InvocationStatus
import io.skrastrek.aws.durable.execution.OperationStatus
import io.skrastrek.aws.durable.execution.OperationType
import io.skrastrek.aws.durable.execution.WaitStrategy
import io.skrastrek.aws.durable.execution.jsonSerdes
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class LocalDurableTestRunnerTest {
    private val string = jsonSerdes<String>()
    private val int = jsonSerdes<Int>()

    @Test
    fun runsUntilCompleteThroughWaitsRetriesAndInvokes() =
        runTest {
            val runner =
                LocalDurableTestRunner(string, string) { name, context ->
                    val attempts =
                        context.step("flaky", int, { _, _ -> 5.seconds }) { if (attempt < 3) error("attempt $attempt") else attempt }
                    context.wait("sleep", 1.hours)
                    val polls =
                        context.waitForCondition("poll", 0, int, { n, _ -> if (n < 2) 1.seconds else null }) { it + 1 }
                    val greeting = context.invoke("greet", "greeter", name, string, string)
                    "$greeting $attempts $polls"
                }
            runner.stubInvoke("greeter", string, string) { "Hello, $it" }

            val result = runner.runUntilComplete("World")

            assertEquals(InvocationStatus.SUCCEEDED, result.status)
            assertEquals("Hello, World 3 2", result.result)
            // 2 retries, 1 wait, 1 condition delay, 1 invoke.
            assertEquals(6, result.invocations)
            // Virtual time: 2 retries of 5s, the 1h wait, 1 condition delay of 1s.
            assertEquals(1.hours + 11.seconds, currentTime.milliseconds)
            assertEquals(OperationStatus.SUCCEEDED, result.operation("sleep").status)
            assertEquals("3", result.operation("flaky").result)
            assertEquals(OperationType.STEP, result.operation("flaky").type)
            assertEquals("\"Hello, World\"", result.operations.single { it.type == OperationType.CHAINED_INVOKE }.result)
        }

    @Test
    fun waitsCompleteInTheOrderTheyAreDue() =
        runTest {
            val finished = mutableListOf<String>()
            val runner =
                LocalDurableTestRunner(string, string) { _, context ->
                    val branches =
                        listOf<suspend DurableContext.() -> String>(
                            {
                                wait("long", 1.hours)
                                step("long", string) { "long".also { finished += "long at ${currentTime.milliseconds}" } }
                            },
                            {
                                wait("short", 1.seconds)
                                step("short", string) { "short".also { finished += "short at ${currentTime.milliseconds}" } }
                            },
                        )
                    context.parallel("branches", branches, string).results().joinToString()
                }

            val result = runner.runUntilComplete("")

            assertEquals("long, short", result.result)
            assertEquals(listOf("short at 1s", "long at 1h"), finished)
        }

    @Test
    fun failedInvokeStubFailsTheInvoke() =
        runTest {
            val runner = LocalDurableTestRunner(string, string) { _, context -> context.invoke("call", "f", "x", string, string) }
            runner.stubInvoke<String, String>("f", string, string) { throw IllegalStateException("boom") }

            val result = runner.runUntilComplete("")

            assertEquals(InvocationStatus.FAILED, result.status)
            assertEquals("IllegalStateException", result.error?.errorType)
        }

    @Test
    fun missingInvokeStubThrows() =
        runTest {
            val runner = LocalDurableTestRunner(string, string) { _, context -> context.invoke("call", "f", "x", string, string) }

            assertFailsWith<IllegalStateException> { runner.runUntilComplete("") }
        }

    @Test
    fun stopsAtAnOpenCallbackUntilTheTestCompletesIt() =
        runTest {
            var callbackId = ""
            val runner =
                LocalDurableTestRunner(string, string) { _, context ->
                    context.waitForCallback("approval", string) { callbackId = it }
                }

            assertEquals(InvocationStatus.PENDING, runner.runUntilComplete("").status)

            runner.service.completeCallback(callbackId, OperationStatus.SUCCEEDED, "\"approved\"")
            val result = runner.resume()

            assertEquals(InvocationStatus.SUCCEEDED, result.status)
            assertEquals("approved", result.result)
        }

    @Test
    fun readsALargeResultFromTheExecution() =
        runTest {
            val large = "x".repeat(6 * 1024 * 1024)
            val runner = LocalDurableTestRunner(string, string) { _, _ -> large }

            assertEquals(large, runner.runUntilComplete("").result)
        }

    @Test
    fun aCompletedParallelReplaysWhenALaterCallbackWakesTheExecution() =
        runTest {
            val callbackIds = mutableMapOf<String, String>()
            val runner =
                LocalDurableTestRunner(string, string) { _, context ->
                    val branches =
                        context.parallel(
                            "branches",
                            listOf("first", "second").map { key ->
                                val branch: suspend DurableContext.() -> String = {
                                    waitForCallback("callback", string) { callbackIds[key] = it }
                                }
                                branch
                            },
                            string,
                        )
                    val last = context.waitForCallback("after", string) { callbackIds["after"] = it }
                    branches.all.joinToString { it.result.orEmpty() } + " / " + last
                }

            var result = runner.runUntilComplete("")
            for (key in listOf("first", "second", "after")) {
                assertEquals(InvocationStatus.PENDING, result.status)
                runner.service.completeCallback(callbackIds.getValue(key), OperationStatus.SUCCEEDED, "\"$key\"")
                result = runner.resume()
            }

            assertEquals("first, second / after", result.result)
        }
}
